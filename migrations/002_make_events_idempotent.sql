-- event_id is the provider's delivery key. This constraint is the final,
-- concurrency-safe authority for webhook de-duplication.
CREATE UNIQUE INDEX IF NOT EXISTS uq_events_event_id ON events (event_id);

-- Recording work must survive an application restart. Jobs are written in the
-- same transaction as the event and are claimed with a lease by workers.
CREATE TABLE IF NOT EXISTS recording_jobs (
    call_id       TEXT PRIMARY KEY REFERENCES calls (call_id) ON DELETE CASCADE,
    locked_until  TIMESTAMPTZ,
    available_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_recording_jobs_available
    ON recording_jobs (available_at)
    WHERE locked_until IS NULL;
