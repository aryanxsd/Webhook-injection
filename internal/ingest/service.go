// Package ingest accepts call-completion webhooks and processes them.
package ingest

import (
	"context"
	"encoding/json"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/convin/webhook-ingest/internal/stats"
	"github.com/convin/webhook-ingest/internal/store"
)

// recordingWork stands in for downloading and transcoding a recording.
const recordingWork = 50 * time.Millisecond

const (
	recordingPollInterval = 100 * time.Millisecond
	recordingLease        = 30 * time.Second
)

// Service ingests webhook deliveries.
type Service struct {
	store *store.Store
	cache *stats.Cache
	rdb   *redis.Client
	log   *slog.Logger

	startOnce sync.Once
	stopOnce  sync.Once
	started   atomic.Bool
	statsMu   sync.Mutex
	stopWork  context.CancelFunc
	workDone  chan struct{}
	wakeWork  chan struct{}
}

// New builds a Service.
func New(s *store.Store, c *stats.Cache, rdb *redis.Client, log *slog.Logger) *Service {
	return &Service{
		store: s, cache: c, rdb: rdb, log: log,
		workDone: make(chan struct{}), wakeWork: make(chan struct{}, 1),
	}
}

// Stats returns cached totals, warming an empty cache from Postgres after a
// service restart so totals do not reset until a new webhook arrives.
func (s *Service) Stats(ctx context.Context, accountID string) (stats.AccountStats, error) {
	s.statsMu.Lock()
	defer s.statsMu.Unlock()

	if cached, ok := s.cache.Lookup(accountID); ok {
		return cached, nil
	}
	durable, err := s.store.AccountStats(ctx, accountID)
	if err != nil {
		return stats.AccountStats{}, err
	}
	loaded := stats.AccountStats{CallCount: durable.CallCount, TotalDurationSec: durable.TotalDurationSec}
	s.cache.Set(accountID, loaded)
	return loaded, nil
}

// Ingest stores a delivery and kicks off processing. Processing runs
// asynchronously so the provider gets a fast acknowledgement.
func (s *Service) Ingest(ctx context.Context, evt Event) error {
	payload, err := json.Marshal(evt)
	if err != nil {
		return err
	}

	rec := store.Event{
		EventID:      evt.EventID,
		CallID:       evt.CallID,
		AccountID:    evt.AccountID,
		Status:       evt.Status,
		DurationSec:  evt.DurationSec,
		RecordingURL: evt.RecordingURL,
		OccurredAt:   evt.OccurredAt,
		Payload:      payload,
	}
	accepted, err := s.store.PersistEvent(ctx, rec)
	if err != nil {
		return err
	}
	if !accepted {
		s.log.Info("duplicate delivery ignored", "event_id", evt.EventID)
		return nil
	}
	// Serialise cache warming and mutation: otherwise a stats request that is
	// warming a cold cache could overwrite a concurrently recorded delivery.
	s.statsMu.Lock()
	s.cache.Record(rec.AccountID, rec.DurationSec)
	s.statsMu.Unlock()
	if rec.RecordingURL != "" {
		s.signalWorker()
	}

	return nil
}

// StartRecordingWorker begins the durable recording worker. Jobs live in
// Postgres, so a deployment can safely restart the worker without losing them.
func (s *Service) StartRecordingWorker(parent context.Context) {
	s.startOnce.Do(func() {
		ctx, cancel := context.WithCancel(parent)
		s.stopWork = cancel
		s.started.Store(true)
		go s.recordingWorker(ctx)
	})
}

// StopRecordingWorker stops claiming new jobs and waits for the current job to
// finish or for the caller's shutdown deadline to expire.
func (s *Service) StopRecordingWorker(ctx context.Context) error {
	if !s.started.Load() {
		return nil
	}
	s.stopOnce.Do(func() {
		if s.stopWork != nil {
			s.stopWork()
		}
	})
	select {
	case <-s.workDone:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Service) signalWorker() {
	select {
	case s.wakeWork <- struct{}{}:
	default:
	}
}

func (s *Service) recordingWorker(ctx context.Context) {
	defer close(s.workDone)
	ticker := time.NewTicker(recordingPollInterval)
	defer ticker.Stop()

	for {
		if err := s.processNextRecording(ctx); err != nil && ctx.Err() == nil {
			s.log.Error("recording processing failed", "err", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-s.wakeWork:
		case <-ticker.C:
		}
	}
}

func (s *Service) processNextRecording(ctx context.Context) error {
	rec, found, err := s.store.ClaimRecordingJob(ctx, recordingLease)
	if err != nil || !found {
		return err
	}
	if err := s.processRecording(ctx, rec); err != nil {
		return err
	}
	return s.store.CompleteRecordingJob(ctx, rec.CallID)
}

// processRecording downloads and transcodes the call recording, then marks
// the call as done.
func (s *Service) processRecording(ctx context.Context, rec store.Event) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(recordingWork):
		return nil
	}
}
