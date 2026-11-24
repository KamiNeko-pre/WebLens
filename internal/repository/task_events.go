package repository

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	taskmodel "gorelay/internal/task"
	"gorm.io/gorm"
)

var (
	taskEventMu       sync.Mutex
	taskEventPending  []taskmodel.TaskEvent
	taskEventDB       *gorm.DB
	taskEventFlushing bool
	taskEventWG       sync.WaitGroup
)

// FlushTaskEvents waits for any buffered asynchronous diagnostic TaskEvents to flush.
func FlushTaskEvents() {
	taskEventWG.Wait()
}

// RecordTaskEvent writes one diagnostic milestone without changing task state.
func RecordTaskEvent(ctx context.Context, event *taskmodel.TaskEvent) error {
	if DB == nil {
		return fmt.Errorf("record task event: database is not initialized")
	}
	if event == nil {
		return fmt.Errorf("record task event: event is required")
	}
	if event.TaskID == 0 {
		return fmt.Errorf("record task event: task ID must be positive")
	}
	if strings.TrimSpace(event.Stage) == "" {
		return fmt.Errorf("record task event: stage is required")
	}
	if strings.TrimSpace(event.Level) == "" {
		return fmt.Errorf("record task event: level is required")
	}
	if event.CreatedAt.IsZero() {
		event.CreatedAt = time.Now()
	}
	if err := DB.WithContext(ctx).Create(event).Error; err != nil {
		return fmt.Errorf("record task event %d/%s: %w", event.TaskID, event.Stage, err)
	}
	return nil
}

// RecordTaskEventBestEffort keeps diagnostics outside the task success path.
// Events are coalesced asynchronously in batches so non-critical audit writes
// never stall worker throughput or fail completed tasks on shutdown.
func RecordTaskEventBestEffort(_ context.Context, event taskmodel.TaskEvent) {
	db := DB
	if db == nil || event.TaskID == 0 || strings.TrimSpace(event.Stage) == "" || strings.TrimSpace(event.Level) == "" {
		return
	}
	if event.CreatedAt.IsZero() {
		event.CreatedAt = time.Now()
	}
	taskEventMu.Lock()
	if taskEventDB != nil && taskEventDB != db {
		taskEventPending = nil
	}
	taskEventDB = db
	if len(taskEventPending) < 2048 {
		taskEventPending = append(taskEventPending, event)
	}
	if taskEventFlushing {
		taskEventMu.Unlock()
		return
	}
	taskEventFlushing = true
	taskEventWG.Add(1)
	taskEventMu.Unlock()

	go func() {
		defer taskEventWG.Done()
		for {
			time.Sleep(40 * time.Millisecond)
			taskEventMu.Lock()
			batch := taskEventPending
			targetDB := taskEventDB
			if len(batch) == 0 || targetDB == nil {
				taskEventFlushing = false
				taskEventMu.Unlock()
				return
			}
			taskEventPending = nil
			taskEventMu.Unlock()

			eventCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			_ = targetDB.WithContext(eventCtx).CreateInBatches(&batch, 100).Error
			cancel()
		}
	}()
}

// ListTaskEvents returns a stable chronological trace for one task.
func ListTaskEvents(ctx context.Context, taskID uint64) ([]taskmodel.TaskEvent, error) {
	if DB == nil {
		return nil, fmt.Errorf("list task events: database is not initialized")
	}
	if taskID == 0 {
		return nil, fmt.Errorf("list task events: task ID must be positive")
	}
	var events []taskmodel.TaskEvent
	if err := DB.WithContext(ctx).
		Where("task_id = ?", taskID).
		Order("created_at ASC").
		Order("id ASC").
		Find(&events).Error; err != nil {
		return nil, fmt.Errorf("list task events %d: %w", taskID, err)
	}
	return events, nil
}
