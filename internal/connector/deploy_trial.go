package connector

import (
	"strings"
	"time"

	"gorelay/internal/acquisition"
	"gorelay/internal/contract"
	"gorelay/internal/pipeline"
)

const deployTrialTTL = 5 * time.Minute

type deployTrial struct {
	outcome   trialOutcome
	version   int
	expiresAt time.Time
}

func (s *Service) loadDeployTrial(key string) (deployTrial, bool) {
	s.trialMu.Lock()
	defer s.trialMu.Unlock()
	res, ok := s.trials[key]
	return res, ok && time.Now().Before(res.expiresAt)
}

func (s *Service) storeDeployTrial(key string, version int, trial trialOutcome) {
	s.trialMu.Lock()
	defer s.trialMu.Unlock()
	now := time.Now()
	if s.trials == nil {
		s.trials = make(map[string]deployTrial)
	}
	for k, v := range s.trials {
		if !now.Before(v.expiresAt) {
			delete(s.trials, k)
		}
	}
	if len(s.trials) >= 8 {
		oldest := key
		oldestTime := now.Add(deployTrialTTL)
		for k, v := range s.trials {
			if v.expiresAt.Before(oldestTime) {
				oldest, oldestTime = k, v.expiresAt
			}
		}
		delete(s.trials, oldest)
	}
	s.trials[key] = deployTrial{outcome: trial, version: version, expiresAt: now.Add(deployTrialTTL)}
}

func (t trialOutcome) preview(sourceID, executor string, schema contract.OutputSchema) ExecutionResponse {
	sample := make([]map[string]any, 0, min(len(t.Rows), 5))
	for _, row := range t.Rows[:min(len(t.Rows), 5)] {
		sample = append(sample, pipeline.SanitizeAndProject(row, schema).Payload)
	}
	return ExecutionResponse{
		SourceID: sourceID, Executor: executor, Status: "validated", Terminal: true,
		DryRun: true, OK: true, SampleRows: (pipeline.JobView{Rows: sample}).Preview(0, len(sample), 0),
		RowsCount: len(t.Rows), LatencyMS: t.LatencyMS,
	}
}

func trialHTMLExcerpt(evidence []acquisition.Response) string {
	for _, ev := range evidence {
		if strings.Contains(strings.ToLower(ev.Receipt.Headers["content-type"]), "html") {
			runes := []rune(strings.TrimSpace(ev.Body))
			return string(runes[:min(len(runes), 512)])
		}
	}
	return ""
}
