# Firmware Upgrade Campaign Controller

A controller that rolls a firmware version out to simulated home gateways in a controlled, observable way.
FastAPI + SQLite, one process, no external dependencies.

Devices are reachable only through a *connection request* (a nudge). The device then calls back with an
`inform`, and the Download command is delivered in that inform response. The controller drives each device
through a state machine, caps concurrency, halts on a high failure rate, survives restarts and exports Prometheus metrics.

## Run

### Docker Compose
```
docker compose up --build
python scripts/run_campaign.py --max-concurrent 300 --failure-threshold 25
```
> Note: the Compose files were written but **not executed** in the authoring environment (Docker was not installed).
> The same services were run locally with uvicorn, see below.

### Local
```
pip install -r requirements-dev.txt
# terminal 1 - simulator (1000 devices)
DEVICE_COUNT=1000 CONTROLLER_URL=http://127.0.0.1:8080 uvicorn simulator.fw_simulator:app --port 9000
# terminal 2 - controller
SIMULATOR_URL=http://127.0.0.1:9000 uvicorn controller.main:app --port 8080
# terminal 3 - run and follow a campaign
python scripts/run_campaign.py
pytest
```
PowerShell: set variables with `$env:NAME="value"` before each command.

## API

| Endpoint | Purpose |
|---|---|
| `POST /devices/{id}/inform` | Device check-in; response carries Download commands |
| `POST /devices/{id}/command-response` | Device ACCEPTED / REJECTED for a Download |
| `POST /campaigns` | `{targetVersion, imageUrl, deviceFilter:{currentVersion}, maxConcurrent, failureThresholdPercent}` |
| `GET /campaigns`, `GET /campaigns/{id}` | Status, counts per state, failure rate, outcome reasons, success evidence |
| `GET /campaigns/{id}/devices?state=&limit=` | Per-device drill-down |
| `POST /campaigns/{id}/pause` / `resume` | Idempotent. Resuming a HALTED campaign needs `?force=true` |
| `GET /metrics`, `GET /healthz` | Prometheus text, liveness |

The simulator's device list API is called once, at campaign creation. After that, progress is driven only by
callbacks and nudges.

## Architecture

```
operator -> api.py -> service.py (state machine + scheduler tick) -> db.py (SQLite)
device   -> api.py -> service.py                                  \-> simulator_client.py -> simulator
```

- `controller/api.py` routes, metrics middleware, background scheduler loop
- `controller/service.py` all decisions: inform handling, timeouts, dispatch, threshold, recovery
- `controller/states.py` states and the allowed transitions
- `controller/db.py` schema (`campaigns`, `campaign_devices`, `device_events` audit log)
- `controller/simulator_client.py` outbound calls, instrumented
- `controller/metrics.py` Prometheus metrics

## Device state machine

```mermaid
stateDiagram-v2
    [*] --> PENDING
    PENDING --> NOTIFIED: nudge sent (counts against maxConcurrent)
    NOTIFIED --> DOWNLOAD_SENT: inform -> Download delivered with commandKey
    NOTIFIED --> NOTIFIED: no callback, re-nudge with backoff
    NOTIFIED --> TIMED_OUT: no callback after max attempts
    DOWNLOAD_SENT --> ACCEPTED: command-response ACCEPTED (or BUSY)
    DOWNLOAD_SENT --> FAILED: REJECTED (other reasons)
    DOWNLOAD_SENT --> NOTIFIED: no ack, re-deliver same key
    DOWNLOAD_SENT --> TIMED_OUT: no ack after max deliveries
    ACCEPTED --> SUCCEEDED: TransferComplete fault 0 on target version
    ACCEPTED --> FAILED: fault code / BOOT on old version
    ACCEPTED --> VERIFYING: inform on target version, no TransferComplete yet
    ACCEPTED --> TIMED_OUT: nothing reported (verification nudges only)
    VERIFYING --> SUCCEEDED: TransferComplete, or grace period over (version evidence)
    TIMED_OUT --> SUCCEEDED: late evidence
    TIMED_OUT --> FAILED: late fault
    SUCCEEDED --> [*]
    FAILED --> [*]
```
Campaign status: `RUNNING`, `PAUSED`, `HALTED`, `COMPLETED`. `PENDING`/`NOTIFIED` devices without a command key go back to
`PENDING` on pause or halt, so they are never silently stranded.

## Design decisions and trade-offs

**Correlation and idempotency.** A command key is assigned on the first delivery and reused on re-delivery. A
TransferComplete is matched by key; duplicates against terminal rows and unknown keys are ignored (and counted).

**Device returns without a TransferComplete.** The reported firmware version is evidence. An inform on the target
version moves the device to VERIFYING; if no TransferComplete arrives within `tc_grace_sec` it is SUCCEEDED with
`confirmation=VERSION` and reason `VERSION_CONFIRMED_NO_TRANSFER_COMPLETE`. A late TransferComplete upgrades the
confirmation to `TRANSFER_COMPLETE`. A BOOT on the *old* version after accepting is a failure (`BOOT_ON_OLD_VERSION`),
but a late fault-code TransferComplete can refine its reason. `TIMED_OUT` is not final: late evidence is accepted.
Trade-off: a version match is weaker proof than a TransferComplete, so reports show the evidence split.

**What is safe to retry.**
- Nudges: yes, harmless. Exponential backoff with jitter, bounded attempts.
- Download re-delivery: yes, same command key, so the device deduplicates. A device that answers `BUSY` to a re-delivery is treated as already running (the original ACK was lost).
- After ACCEPTED: **never** re-send the Download. A second one could restart a transfer or flash twice. Only verification nudges are sent to read the version.

**Concurrency.** `NOTIFIED`, `DOWNLOAD_SENT`, `ACCEPTED`, `VERIFYING` all count as in-flight and are capped by
`maxConcurrent`. Outbound nudges are additionally limited by `sim_max_inflight_requests`.

**Failure threshold.** `(FAILED + TIMED_OUT) / finished`, checked only after `min_sample_size` devices finished.
Early on, failures resolve faster than successes (a reject is instant, a good upgrade takes a download plus a
reboot), so small samples are biased: a first run with a sample of 50 halted at 29% while the true failure rate was
about 14%. The default is 200 for this reason. HALT stops new dispatch and lets in-flight devices resolve.

**Persistence and restart.** All state is in SQLite (WAL) with absolute-epoch deadlines. On startup `recover()`
extends in-flight deadlines so downtime does not consume retry budgets, and re-nudges devices that were awaiting a
callback. TransferCompletes lost during downtime are recovered from the version in the next periodic inform or a
verification nudge. Trade-off: SQLite is a single-writer, single-node store, fine here, see `docs/SCALING.md`.

**Metrics** (`/metrics`): `fw_http_requests_total{direction,endpoint,method,status}`, `fw_http_request_duration_seconds`,
`fw_device_transitions_total`, `fw_device_outcomes_total{state,reason}`, `fw_events_total`, `fw_retries_total`,
`fw_campaign_halts_total`, gauges `fw_campaign_devices{campaign_id,state}` and `fw_campaign_failure_rate_percent`.
Inbound endpoints use the route template (low cardinality); outbound ones are `connection_request` / `list_devices`,
with status `error` for transport failures. Counters are in memory and reset on restart; the database holds the
durable truth.

## Configuration

`config.yaml` documents every tuning parameter (timeouts, retry counts, backoff, grace period, sample size). Use
`CONFIG_FILE`, `SIMULATOR_URL` and `DB_PATH` to override. Unknown keys are rejected at startup.

## Known limitations
- Defaults (timeouts, grace period, sample size) are reasoned but tuned on one simulator seed.
- The image URL is passed through; the controller does not host or verify images.
- No authentication on any endpoint.
- Single controller instance.

## Docs
- [`docs/RUN_REPORT.md`](docs/RUN_REPORT.md) results of a 1000-device run
- [`docs/SCALING.md`](docs/SCALING.md) 5/10/15M devices
