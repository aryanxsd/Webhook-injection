# Solution

The duplicate-count bug came from treating `EventExists` followed by
`InsertEvent` as an idempotency check. Two concurrent deliveries could both
observe that the event was absent, insert it, and increment the account total.
There was no database uniqueness constraint to make that race impossible. I
added a unique index on `events.event_id` and replaced the sequence with one
transaction: insert the event using `ON CONFLICT DO NOTHING`, then (only when
that insert won) upsert the call, increment durable statistics, and enqueue any
recording job. This makes the database the single authority for an accepted
event and ensures the synchronous effects commit or roll back together.

The in-memory stats cache also wrote to its map without a write lock, which can
race or panic under concurrent webhooks. It now synchronizes writes and warms
from the durable aggregate after a restart, rather than serving zero until the
next event. The service serializes cache warming with cache mutation so a cold
read cannot overwrite a newly recorded delivery.

Recording work was started in an untracked goroutine with the HTTP request
context. The handler returns immediately, so that context is commonly canceled
before processing runs; errors were discarded as well. I persist a
`recording_jobs` row in the same transaction as the accepted event. A managed
worker claims jobs with a Postgres lease, logs failures, and removes a job only
after marking its call processed. If a process exits, the leased job becomes
eligible for another worker, so work is not lost across deployment.

I chose a Postgres uniqueness constraint over Redis `SETNX` because the event,
call, statistics, and job can share one durable transaction. A Redis-only key
needs TTL policy and still leaves failure windows between deduplication and the
database writes. An application-level mutex would not work across processes.

At 10,000 webhooks/second I would partition work by account/call, use a durable
stream or queue with multiple consumers, batch database writes, and replace the
single cache-warming lock with sharded counters. I would also add an outbox
publisher, metrics/alerts for lease age and retries, load tests, and database
partitioning or sharding after measuring the actual bottleneck.
