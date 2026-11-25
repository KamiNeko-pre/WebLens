package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/redis/go-redis/v9"
	"gorelay/internal/config"
	"gorelay/internal/pipeline"
	"gorelay/internal/queue"
	"gorelay/internal/repository"
	taskmodel "gorelay/internal/task"
	"gorelay/internal/worker"
	gormmysql "gorm.io/driver/mysql"
	"gorm.io/gorm"
)

func TestPublisherInvalidBatchLimit(t *testing.T) {
	for _, limit := range []int{0, -1} {
		count, err := PublishPendingTaskOutboxes(context.Background(), limit)
		if count != 0 || !errors.Is(err, repository.ErrInvalidOutboxBatchSize) {
			t.Fatalf("limit=%d: count=%d error=%v", limit, count, err)
		}
	}
}

// Run only against a dedicated test database: the publisher scans all Outbox rows.
func TestOutboxPublisherIntegration(t *testing.T) {
	dsn, addr := os.Getenv("OUTBOX_TEST_MYSQL_DSN"), os.Getenv("OUTBOX_TEST_REDIS_ADDR")
	if dsn == "" || addr == "" {
		t.Skip("dedicated OUTBOX_TEST_MYSQL_DSN and OUTBOX_TEST_REDIS_ADDR are required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	parsed, err := mysql.ParseDSN(dsn)
	if err != nil {
		t.Fatal(err)
	}
	parsed.ParseTime = true
	parsed.Loc = time.UTC
	db, err := gorm.Open(gormmysql.Open(parsed.FormatDSN()), &gorm.Config{TranslateError: true})
	if err != nil {
		t.Fatal(err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sqlDB.Close() })
	legacy := !db.Migrator().HasTable(&taskmodel.TaskOutbox{})
	if legacy {
		if err := db.Exec(`CREATE TABLE task_outboxes (
			id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
			task_id BIGINT UNSIGNED NOT NULL,
			message_id VARCHAR(128),
			published_at DATETIME(3), created_at DATETIME(3), updated_at DATETIME(3),
			UNIQUE KEY idx_task_outboxes_task_id (task_id)
		)`).Error; err != nil {
			t.Fatal(err)
		}
	}
	if legacy {
		if err := db.Exec("INSERT INTO task_outboxes (task_id, message_id, published_at, created_at) VALUES (9000000, '1-0', UTC_TIMESTAMP(3), UTC_TIMESTAMP(3))").Error; err != nil {
			t.Fatal(err)
		}
	}
	if err := repository.MigrateTasks(db); err != nil {
		t.Fatal(err)
	}
	if db.Migrator().HasIndex(&taskmodel.TaskOutbox{}, "idx_task_outboxes_task_id") {
		t.Fatal("legacy single-attempt unique key remains")
	}
	if legacy {
		var migrated taskmodel.TaskOutbox
		if err := db.Where("task_id = ?", 9000000).Take(&migrated).Error; err != nil ||
			migrated.Status != taskmodel.OutboxPublished || migrated.DispatchAttempt != 1 || migrated.MessageID != "1-0" {
			t.Fatalf("legacy published receipt was not preserved: %+v err=%v", migrated, err)
		}
		if err := db.Delete(&migrated).Error; err != nil {
			t.Fatal(err)
		}
	}
	var initialCount int64
	if err := db.Model(&taskmodel.TaskOutbox{}).Count(&initialCount).Error; err != nil {
		t.Fatal(err)
	}
	if initialCount != 0 {
		t.Fatal("use an empty, dedicated test database")
	}
	previousDB, previousClient := repository.DB, queue.Client
	repository.DB = db
	t.Cleanup(func() { repository.DB, queue.Client = previousDB, previousClient })
	client := redis.NewClient(&redis.Options{Addr: addr})
	if err := client.Ping(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	queue.Client = client
	stream := fmt.Sprintf("outbox-test:%d", time.Now().UnixNano())
	configDir := t.TempDir()
	if err := os.Mkdir(filepath.Join(configDir, "configs"), 0700); err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(map[string]any{"redis": map[string]any{"addr": addr, "stream": stream}})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(configDir, "configs", "config.yaml"), data, 0600); err != nil {
		t.Fatal(err)
	}
	t.Chdir(configDir)
	config.InitConfig()
	t.Cleanup(func() { _ = client.Del(context.Background(), stream).Err() })
	var taskIDs []uint64
	t.Cleanup(func() {
		if len(taskIDs) == 0 {
			return
		}
		if err := db.Where("task_id IN ?", taskIDs).Delete(&taskmodel.TaskEvent{}).Error; err != nil {
			t.Error(err)
		}
		if err := db.Where("task_id IN ?", taskIDs).Delete(&taskmodel.TaskOutbox{}).Error; err != nil {
			t.Error(err)
		}
		if err := db.Where("id IN ?", taskIDs).Delete(&taskmodel.CrawlTask{}).Error; err != nil {
			t.Error(err)
		}
	})
	create := func() uint64 {
		t.Helper()
		task := taskmodel.CrawlTask{RequestKey: fmt.Sprintf("%s:%d", stream, len(taskIDs)), SourceID: "test", URL: "https://example.com"}
		if err := repository.CreateQueuedCrawlTaskWithOutbox(ctx, &task); err != nil {
			t.Fatal(err)
		}
		taskIDs = append(taskIDs, task.ID)
		return task.ID
	}
	loadOutbox := func(taskID uint64) taskmodel.TaskOutbox {
		t.Helper()
		var row taskmodel.TaskOutbox
		if err := db.Where("task_id = ?", taskID).First(&row).Error; err != nil {
			t.Fatal(err)
		}
		return row
	}
	for i := 0; i < 3; i++ {
		create()
	}
	for _, want := range []int{2, 1, 0} {
		count, err := PublishPendingTaskOutboxes(ctx, 2)
		if err != nil || count != want {
			t.Fatalf("count=%d error=%v, want %d", count, err, want)
		}
	}
	entries, err := client.XRange(ctx, stream, "-", "+").Result()
	if err != nil || len(entries) != 3 {
		t.Fatalf("entries=%d error=%v", len(entries), err)
	}
	for i, entry := range entries {
		row := loadOutbox(taskIDs[i])
		if len(entry.Values) != 2 || fmt.Sprint(entry.Values["task_id"]) != fmt.Sprint(taskIDs[i]) ||
			fmt.Sprint(entry.Values["dispatch_attempt"]) != "1" || row.MessageID != entry.ID ||
			row.PublishedAt == nil || row.Status != taskmodel.OutboxPublished {
			t.Fatalf("mismatched message/outbox: %+v %+v", entry, row)
		}
	}
	t.Log("batch counts 2/1/0; message IDs and generations match MySQL")

	missingRedisTask := create()
	queue.Client = nil
	count, err := PublishPendingTaskOutboxes(ctx, 2)
	queue.Client = client
	if err == nil || count != 0 || loadOutbox(missingRedisTask).PublishedAt != nil {
		t.Fatalf("failed publication was marked: count=%d err=%v", count, err)
	}
	if count, err := PublishPendingTaskOutboxes(ctx, 2); err != nil || count != 1 {
		t.Fatalf("retry: count=%d err=%v", count, err)
	}
	t.Log("unavailable Redis client leaves Outbox unpublished; retry completes")

	writebackTask := create()
	injected := errors.New("injected Outbox update failure")
	callback := "test:outbox_writeback_failure"
	if err := db.Callback().Update().Before("gorm:update").Register(callback, func(tx *gorm.DB) {
		if tx.Statement.Table == "task_outboxes" {
			tx.AddError(injected)
		}
	}); err != nil {
		t.Fatal(err)
	}
	count, err = PublishPendingTaskOutboxes(ctx, 2)
	if removeErr := db.Callback().Update().Remove(callback); removeErr != nil {
		t.Fatal(removeErr)
	}
	if count != 0 || !errors.Is(err, injected) || loadOutbox(writebackTask).PublishedAt != nil {
		t.Fatalf("writeback failure: count=%d err=%v", count, err)
	}
	if count, err := PublishPendingTaskOutboxes(ctx, 2); err != nil || count != 1 {
		t.Fatalf("writeback retry: count=%d err=%v", count, err)
	}
	entries, err = client.XRange(ctx, stream, "-", "+").Result()
	if err != nil {
		t.Fatal(err)
	}
	duplicates := 0
	for _, entry := range entries {
		if fmt.Sprint(entry.Values["task_id"]) == fmt.Sprint(writebackTask) {
			duplicates++
		}
	}
	if duplicates != 2 {
		t.Fatalf("want two deliveries after writeback failure, got %d", duplicates)
	}
	t.Log("XADD success + MySQL writeback failure returns count 0; retry produces two deliveries of the same task_id")

	t.Run("lost wake-up and expired lease recover before single commit", func(t *testing.T) {
		if err := pipeline.Migrate(db); err != nil {
			t.Fatal(err)
		}
		id := create()
		t.Cleanup(func() { db.Where("job_id = ?", id).Delete(&pipeline.JobRecordHit{}) })

		publish := func(attempt uint32) taskmodel.TaskOutbox {
			t.Helper()
			if n, err := PublishPendingTaskOutboxes(ctx, 2); err != nil || n != 1 {
				t.Fatalf("publish %d: count=%d, err=%v", attempt, n, err)
			}
			var ob taskmodel.TaskOutbox
			if err := db.Where("task_id = ? AND dispatch_attempt = ?", id, attempt).Take(&ob).Error; err != nil {
				t.Fatal(err)
			}
			if ob.Status != taskmodel.OutboxPublished || ob.MessageID == "" {
				t.Fatalf("missing Redis receipt for %d: %+v", attempt, ob)
			}
			return ob
		}
		recoverOne := func(next uint32) taskmodel.CrawlTask {
			t.Helper()
			if n, err := repository.RecoverTaskDispatches(ctx, 20, 30*time.Second); err != nil || n != 1 {
				t.Fatalf("recover: count=%d, err=%v", n, err)
			}
			row, err := repository.GetCrawlTask(ctx, id)
			if err != nil || row.Status != taskmodel.StatusQueued || row.DispatchAttempt != next || row.RunToken != "" {
				t.Fatalf("unexpected recovered task: %+v err=%v", row, err)
			}
			return row
		}

		first := publish(1)
		if n, err := client.XDel(ctx, stream, first.MessageID).Result(); err != nil || n != 1 {
			t.Fatalf("remove published wake-up: count=%d, err=%v", n, err)
		}
		aged := time.Now().UTC().Add(-time.Minute)
		if err := db.Model(&first).UpdateColumn("published_at", aged).Error; err != nil {
			t.Fatal(err)
		}
		if err := db.Model(&taskmodel.CrawlTask{}).Where("id = ?", id).UpdateColumn("queued_at", aged).Error; err != nil {
			t.Fatal(err)
		}
		queued := recoverOne(2)
		const group = "durable"
		if err := client.XGroupCreateMkStream(ctx, stream, group, "$").Err(); err != nil {
			t.Fatal(err)
		}
		second := publish(2)
		read := func(want string) redis.XMessage {
			t.Helper()
			entries, err := client.XReadGroup(ctx, &redis.XReadGroupArgs{
				Group: group, Consumer: "worker", Streams: []string{stream, ">"}, Block: time.Second, Count: 1,
			}).Result()
			if err != nil || len(entries) != 1 || len(entries[0].Messages) != 1 || entries[0].Messages[0].ID != want {
				t.Fatalf("read %s: entries=%v err=%v", want, entries, err)
			}
			return entries[0].Messages[0]
		}
		read(second.MessageID)
		old, err := repository.ClaimCrawlTask(ctx, queued, time.Minute, false)
		if err != nil {
			t.Fatal(err)
		}
		const checkpoint = `{"page":2}`
		if err := repository.UpdateCrawlTaskCheckpointCAS(ctx, db, id, old, checkpoint, 0); err != nil {
			t.Fatal(err)
		}
		if err := client.XAck(ctx, stream, group, second.MessageID).Err(); err != nil {
			t.Fatal(err)
		}
		if err := db.Model(&queued).UpdateColumn("lease_until", aged).Error; err != nil {
			t.Fatal(err)
		}
		if next := recoverOne(3); next.CheckpointJSON != checkpoint {
			t.Fatalf("lost committed checkpoint: %+v", next)
		}
		if err := repository.UpdateCrawlTaskCheckpointCAS(ctx, db, id, old, "", 1); !errors.Is(err, repository.ErrTaskTransitionConflict) {
			t.Fatalf("old token still permitted before the replacement claim: %v", err)
		}

		third := publish(3)
		cfg := worker.DefaultConfig(stream, group, "worker")
		cfg.DurableDispatch = true
		executions := 0
		process, err := worker.NewProcessor(client, cfg, func(ctx context.Context, row taskmodel.CrawlTask) (repository.PersistTaskResult, error) {
			executions++
			pending, err := client.XPending(ctx, stream, group).Result()
			if err != nil || pending.Count != 0 || row.CheckpointJSON != checkpoint {
				return nil, fmt.Errorf("retry did not use committed ownership: pending=%+v, row=%+v err=%v", pending, row, err)
			}
			return func(tx *gorm.DB) error {
				return tx.Create(&pipeline.JobRecordHit{JobID: row.ID, RecordID: 1, Seq: 1}).Error
			}, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		msg := read(third.MessageID)
		for _, delivery := range []redis.XMessage{
			{ID: second.MessageID, Values: map[string]any{"task_id": fmt.Sprint(id), "dispatch_attempt": "2"}},
			msg, msg,
		} {
			if err := process.ProcessNewMessage(ctx, delivery); err != nil {
				t.Fatal(err)
			}
		}
		row, err := repository.GetCrawlTask(ctx, id)
		var hits int64
		if countErr := db.Model(&pipeline.JobRecordHit{}).Where("job_id = ?", id).Count(&hits).Error; countErr != nil {
			t.Fatal(countErr)
		}
		if err != nil || row.Status != taskmodel.StatusSucceeded || hits != 1 || executions != 1 {
			t.Fatalf("expected one final result: %+v hits=%d calls=%d err=%v", row, hits, executions, err)
		}
	})
}
