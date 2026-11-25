package repository

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	taskmodel "gorelay/internal/task"
	"gorm.io/gorm"
)

// AutoMigrate serializes GORM schema migrations per MySQL schema using a
// session-pinned advisory lock so concurrent processes do not race DDL.
func AutoMigrate(db *gorm.DB, models ...any) error {
	return WithMigrationLock(db, func(tx *gorm.DB) error {
		return tx.AutoMigrate(models...)
	})
}

// MigrateTasks upgrades task delivery in place while preserving old outbox rows.
func MigrateTasks(db *gorm.DB) error {
	return WithMigrationLock(db, func(tx *gorm.DB) error {
		outbox := &taskmodel.TaskOutbox{}
		const legacyIndex = "idx_task_outboxes_task_id"
		legacy := tx.Migrator().HasTable(outbox) && tx.Migrator().HasIndex(outbox, legacyIndex)
		if err := tx.AutoMigrate(&taskmodel.CrawlTask{}, outbox, &taskmodel.TaskEvent{}); err != nil {
			return err
		}
		if err := tx.Model(outbox).Where("status = ? AND published_at IS NOT NULL", taskmodel.OutboxPending).
			UpdateColumn("status", taskmodel.OutboxPublished).Error; err != nil {
			return err
		}
		if legacy {
			if err := tx.Model(outbox).Where("status = ?", taskmodel.OutboxPending).
				UpdateColumn("available_at", gorm.Expr("COALESCE(created_at, available_at)")).Error; err != nil {
				return err
			}
			if tx.Migrator().HasIndex(outbox, legacyIndex) {
				return tx.Migrator().DropIndex(outbox, legacyIndex)
			}
		}
		return nil
	})
}

// WithMigrationLock runs custom schema changes on the same locked connection as AutoMigrate.
func WithMigrationLock(db *gorm.DB, migrate func(*gorm.DB) error) error {
	if db == nil {
		return fmt.Errorf("migration database unavailable")
	}
	if db.Dialector == nil || db.Dialector.Name() != "mysql" {
		return migrate(db)
	}
	if db.Statement != nil {
		if _, isTx := db.Statement.ConnPool.(gorm.TxCommitter); isTx {
			return migrate(db)
		}
	}
	return db.Connection(func(bound *gorm.DB) (result error) {
		conn := bound.Statement.ConnPool.(*sql.Conn)
		ctx := bound.Statement.Context
		var dbName string
		if err := conn.QueryRowContext(ctx, "SELECT COALESCE(DATABASE(), '')").Scan(&dbName); err != nil {
			return fmt.Errorf("identify migration schema: %w", err)
		}
		sum := sha256.Sum256([]byte(dbName))
		lockName := "gorelay_migrate_" + hex.EncodeToString(sum[:16])
		wait, stop := context.WithTimeout(ctx, time.Minute)
		defer stop()
		for {
			var acquired int
			if err := conn.QueryRowContext(wait, "SELECT COALESCE(GET_LOCK(?, 0), 0)", lockName).Scan(&acquired); err != nil {
				return fmt.Errorf("acquire migration lock on schema %q: %w", dbName, err)
			}
			if acquired == 1 {
				break
			}
			select {
			case <-wait.Done():
				return fmt.Errorf("acquire migration lock on schema %q: %w", dbName, wait.Err())
			case <-time.After(150 * time.Millisecond):
			}
		}
		defer func() {
			release, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
			defer cancel()
			var released sql.NullInt64
			err := conn.QueryRowContext(release, "SELECT RELEASE_LOCK(?)", lockName).Scan(&released)
			if err != nil || released.Int64 != 1 {
				// A connection with an uncertain lock state cannot return to the pool.
				_ = conn.Raw(func(any) error { return driver.ErrBadConn })
				result = errors.Join(result, fmt.Errorf("release migration lock on schema %q (released %d): %v", dbName, released.Int64, err))
			}
		}()
		// GORM's default update transaction resets the statement's connection
		// to the shared pool on commit. Keep this migration on the pinned connection.
		return migrate(bound.Session(&gorm.Session{NewDB: true, SkipDefaultTransaction: true}))
	})
}
