# Scaling to 5, 10 and 15 million devices

## What breaks first
1. **SQLite** is a single-writer, single-node store. Move to Postgres (or a sharded store keyed by device id).
2. **One scheduler** scanning rows. Devices must be partitioned across workers.
3. **Nudge throughput.** At 10M devices over a 24h rollout that is ~115 nudges/s average, but retries, backoff and
   diurnal peaks push it to thousands/s. It needs rate limiting and queueing.
4. **Inbound callbacks.** Each device produces several informs; ~10M x 3-4 calls is ~40M requests, bursty.

## Multiple controller instances
- Stateless API/ingest tier behind a load balancer; all state in Postgres.
- Partition the work by `hash(device_id) % N` and give each scheduler worker a set of partitions, or let workers claim
  batches with `SELECT ... FOR UPDATE SKIP LOCKED` plus a lease timestamp. A crashed worker's lease expires and
  another takes over, which is the same idea as the deadline-based recovery already in this design.
- Keep per-device transitions as conditional updates (`UPDATE ... WHERE state = :expected`), so concurrent
  informs/duplicates stay idempotent without locks.
- `maxConcurrent` becomes a global budget: a counter with leased slots per worker, or per-partition budgets
  (`maxConcurrent / N`) which is simpler and approximately right.
- Failure-rate halting reads aggregated counts (periodic rollup, not a per-event scan). It can tolerate a few
  seconds of lag.

## Nudge vs other mechanisms
- Nudge only the devices that need it, spread over time (jitter, per-region/ISP rate limits, per-device backoff).
- Cheaper for the bulk: **let periodic informs carry the command.** Any inform from a targeted device receives the
  Download, no connection request is needed. Use nudges only for devices that have been silent too long, or to speed
  up the first wave. Most devices check in every few minutes.
- For always-connected fleets, a persistent channel (MQTT/WebSocket/long-poll) removes the nudge but adds connection
  state; usually reserved for premium or low-latency cases.
- Always stage the rollout: a canary of ~0.1-1%, then widen with the halt threshold watching, rather than 15M at once.
  Also protect the image CDN with a waves/bandwidth cap.

## Tracking and reporting
- Per-device state in Postgres (hot, partitioned by campaign). Every transition is appended to an event stream
  (Kafka/Kinesis) and landed in a warehouse for reports and audits, instead of scanning the live table.
- Metrics via Prometheus/OpenTelemetry (counters per transition/outcome, queue lag, nudge rate, p99 inform latency),
  with exemplar-level detail kept off the metrics path to avoid per-device cardinality.
- Campaign dashboards read rollups (counts per state/reason/region/model/firmware), refreshed every few seconds.
- Alerting: failure-rate trend, nudge backlog, stuck-in-state age, callback error rate.
