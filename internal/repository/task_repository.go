package repository

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	taskmodel "gorelay/internal/task"
	"gorm.io/gorm"
	"strings"
	"time"
)

var (
	ErrInvalidTaskTransition  = errors.New("invalid task transition")
	ErrTaskTransitionConflict = errors.New("task transition conflict")
)

func TransitionCrawlTask(
	ctx context.Context,
	id uint64,
	from taskmodel.Status,
	to taskmodel.Status,
	extraUpdates map[string]any,
) error {

	if !taskmodel.CanTransition(from, to) {
		return fmt.Errorf("%w: %s -> %s", ErrInvalidTaskTransition, from, to)
	}
	updates := map[string]any{
		"status": to,
	}
	for key, value := range extraUpdates {
		updates[key] = value
	}
	result := DB.WithContext(ctx).Model(&taskmodel.CrawlTask{}).Where("id=? AND status=?", id, from).Updates(updates)
	if result.Error != nil {
		return fmt.Errorf("transition crawl task: %w", result.Error)
	}
	if result.RowsAffected == 0 {
		return ErrTaskTransitionConflict
	}
	return nil
}

func CreateCrawlTask(ctx context.Context, crawlTask *taskmodel.CrawlTask) error {
	if err := DB.WithContext(ctx).Create(crawlTask).Error; err != nil {
		return fmt.Errorf("create crawl task: %w", err)
	}
	return nil
}

// CreateQueuedCrawlTaskWithOutbox atomically creates a queued task and its
// unpublished Outbox record using the global repository DB.
func CreateQueuedCrawlTaskWithOutbox(
	ctx context.Context,
	crawlTask *taskmodel.CrawlTask,
) error {
	return CreateQueuedCrawlTaskWithOutboxOn(ctx, DB, crawlTask)
}

// CreateQueuedCrawlTaskWithOutboxOn atomically creates a queued task and Outbox row on db.
func CreateQueuedCrawlTaskWithOutboxOn(
	ctx context.Context,
	db *gorm.DB,
	crawlTask *taskmodel.CrawlTask,
) error {
	if db == nil {
		return fmt.Errorf("repository DB is required")
	}
	if crawlTask == nil {
		return fmt.Errorf("crawl task is required")
	}
	queuedAt := time.Now().UTC()
	crawlTask.Status = taskmodel.StatusQueued
	crawlTask.QueuedAt = &queuedAt
	writeFn := func(tx *gorm.DB) error {
		if err := tx.Create(crawlTask).Error; err != nil {
			return fmt.Errorf("create queued crawl task: %w", err)
		}
		outbox := taskmodel.TaskOutbox{TaskID: crawlTask.ID, DispatchAttempt: crawlTask.DispatchAttempt}
		if err := tx.Create(&outbox).Error; err != nil {
			return fmt.Errorf("create task outbox: %w", err)
		}
		return nil
	}
	if crawlTask.InflightDedupKey != nil && strings.TrimSpace(*crawlTask.InflightDedupKey) != "" && db.Dialector.Name() == "mysql" {
		if db.Statement != nil {
			if _, isTx := db.Statement.ConnPool.(gorm.TxCommitter); isTx {
				return db.WithContext(ctx).Transaction(writeFn)
			}
		}
		sum := sha256.Sum256([]byte(*crawlTask.InflightDedupKey))
		lockName := fmt.Sprintf("gorelay:dk:%x", sum[:16])
		return db.WithContext(ctx).Connection(func(connDB *gorm.DB) error {
			var got sql.NullInt64
			if err := connDB.Session(&gorm.Session{NewDB: true}).Raw("SELECT GET_LOCK(?, 5)", lockName).Row().Scan(&got); err != nil {
				return fmt.Errorf("acquire dedup lock: %w", err)
			}
			if !got.Valid || got.Int64 != 1 {
				return fmt.Errorf("acquire dedup lock timed out")
			}
			defer func() {
				relCtx, relCancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
				defer relCancel()
				var released sql.NullInt64
				relErr := connDB.Session(&gorm.Session{NewDB: true}).WithContext(relCtx).Raw("SELECT RELEASE_LOCK(?)", lockName).Row().Scan(&released)
				if relErr != nil || !released.Valid || released.Int64 != 1 {
					if rawConn, ok := connDB.Statement.ConnPool.(*sql.Conn); ok && rawConn != nil {
						_ = rawConn.Raw(func(any) error { return driver.ErrBadConn })
					}
				}
			}()
			return connDB.Session(&gorm.Session{NewDB: true}).Transaction(writeFn)
		})
	}
	return db.WithContext(ctx).Transaction(writeFn)
}

func GetCrawlTask(ctx context.Context, id uint64) (taskmodel.CrawlTask, error) {
	var crawlTask taskmodel.CrawlTask
	if err := DB.WithContext(ctx).First(&crawlTask, id).Error; err != nil {
		return taskmodel.CrawlTask{}, fmt.Errorf("get crawl task: %w", err)
	}
	return crawlTask, nil
}

func GetCrawlTaskByRequestKey(ctx context.Context, requestKey string) (taskmodel.CrawlTask, error) {
	var crawlTask taskmodel.CrawlTask
	if err := DB.WithContext(ctx).Where("request_key = ?", requestKey).First(&crawlTask).Error; err != nil {
		return taskmodel.CrawlTask{}, fmt.Errorf("get crawl task by request key: %w", err)
	}
	return crawlTask, nil
}

func IsCrawlTaskNotFound(err error) bool {
	return errors.Is(err, gorm.ErrRecordNotFound)
}
