package luaprocess

import (
	"context"
	"errors"
	"fmt"

	"gorelay/internal/engine"
	"gorelay/internal/fetchgov"
	"gorelay/internal/programrunner"
)

// NewExecutor runs Lua in a child of the service executable, using the
// service's SafeClient and checkpoint hooks in the host process.
func NewExecutor(client *fetchgov.SafeClient) (programrunner.Executor, error) {
	if client == nil {
		return nil, fmt.Errorf("embedded Lua runner requires a host SafeClient")
	}
	limits, err := programrunner.ConfiguredLimits()
	if err != nil {
		return nil, err
	}
	if _, err := childMemoryBudget(); err != nil {
		return nil, err
	}
	slots := make(chan struct{}, configuredRunnerConcurrency(2))
	return func(ctx context.Context, in programrunner.Request, checkpoint *engine.CheckpointHooks) (engine.ProgramResult, error) {
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
		case <-ctx.Done():
			return engine.ProgramResult{}, ctx.Err()
		}
		in.Limits = capLimits(in.Limits, limits)
		in.HasCheckpoint = checkpoint != nil
		in.SnapshotReferences = in.Program.SavedResponse != nil || len(in.Snapshots) > 0
		out, err := executeChildWithHooks(ctx, in, client, checkpoint)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return engine.ProgramResult{}, err
			}
			return engine.ProgramResult{}, classifyError(err)
		}
		if err := out.RestoreSnapshotBodies(in); err != nil {
			return engine.ProgramResult{}, err
		}
		var result engine.ProgramResult
		if out.Result != nil {
			result = *out.Result
		}
		if out.Error != nil {
			return result, out.Error
		}
		if out.Result == nil {
			return result, fmt.Errorf("embedded Lua runner returned neither a result nor an error")
		}
		return result, nil
	}, nil
}
