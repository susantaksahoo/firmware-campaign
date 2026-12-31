import asyncio
import logging
import random
import time
import uuid
from typing import Callable

import httpx

from . import states as S
from .config import Settings
from .db import Database
from .metrics import Metrics
from .models import CampaignCreate, CommandResponse, InformRequest, TransferComplete
from .simulator_client import SimulatorClient

log = logging.getLogger("controller")

# Reasons recorded on devices
R_REVERTED = "BOOT_ON_OLD_VERSION"
R_VERSION_NO_TC = "VERSION_CONFIRMED_NO_TRANSFER_COMPLETE"


class CampaignError(Exception):
    def __init__(self, status: int, message: str):
        super().__init__(message)
        self.status = status
        self.message = message


class CampaignService:
    """Campaign + device state machine and the scheduler tick.

    Inbound handlers are synchronous and never await between reading and writing a device row,
    so on the single event loop they are atomic with respect to each other and to the scheduler.
    """

    def __init__(self, db: Database, settings: Settings, sim: SimulatorClient, metrics: Metrics,
                 clock: Callable[[], float] = time.time):
        self.db = db
        self.cfg = settings
        self.sim = sim
        self.metrics = metrics
        self.clock = clock
        self._nudge_slots = asyncio.Semaphore(settings.sim_max_inflight_requests)
        self._tasks: set[asyncio.Task] = set()

    # ------------------------------------------------------------------ lifecycle

    def recover(self) -> None:
        """Called on startup. All state is in SQLite; just make sure downtime does not burn retry budgets."""
        now = self.clock()
        grace = now + self.cfg.notify_timeout_sec
        self.db.execute(
            f"UPDATE campaign_devices SET deadline = MAX(deadline, ?) WHERE state IN ({_q(S.IN_FLIGHT)})",
            (grace, *S.IN_FLIGHT))
        # A nudge is idempotent, so re-send it for everything still waiting on a callback.
        rows = self.db.query(
            "SELECT d.device_id FROM campaign_devices d JOIN campaigns c ON c.id = d.campaign_id "
            "WHERE d.state = ? AND c.status = ?", (S.NOTIFIED, S.RUNNING))
        for r in rows:
            self._nudge(r["device_id"])
        log.info("Recovered; re-nudged %d devices", len(rows))

    async def shutdown(self) -> None:
        for t in list(self._tasks):
            t.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)

    # ------------------------------------------------------------------ operator API

    async def create_campaign(self, req: CampaignCreate) -> dict:
        try:
            fleet = await self.sim.list_devices(req.deviceFilter.currentVersion)
        except httpx.HTTPError as e:
            raise CampaignError(502, f"Unable to list devices from the simulator: {e}") from e

        busy = {r["device_id"] for r in self.db.query(
            f"SELECT DISTINCT device_id FROM campaign_devices WHERE state IN ({_q(S.IN_FLIGHT)}) OR "
            f"(state = ? AND EXISTS (SELECT 1 FROM campaigns c WHERE c.id = campaign_id AND c.status != ?))",
            (*S.IN_FLIGHT, S.PENDING, S.COMPLETED))}
        now = self.clock()
        cid = uuid.uuid4().hex[:12]
        device_ids = sorted({d["deviceId"] for d in fleet} - busy)
        with self.db.tx():
            self.db.execute(
                "INSERT INTO campaigns (id, target_version, image_url, current_version, max_concurrent, "
                "failure_threshold_percent, status, created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?)",
                (cid, req.targetVersion, req.imageUrl, req.deviceFilter.currentVersion, req.maxConcurrent,
                 req.failureThresholdPercent, S.RUNNING, now, now))
            for did in device_ids:
                self.db.execute(
                    "INSERT INTO campaign_devices (campaign_id, device_id, state, updated_at) VALUES (?,?,?,?)",
                    (cid, did, S.PENDING, now))
        log.info("Campaign %s created: %d eligible devices (%d skipped: already in another campaign)",
                 cid, len(device_ids), len(fleet) - len(device_ids))
        view = self.campaign_view(cid)
        view["skippedDevices"] = len(fleet) - len(device_ids)
        return view

    def pause(self, cid: str) -> dict:
        c = self._campaign(cid)
        if c["status"] == S.PAUSED:
            return self.campaign_view(cid)
        if c["status"] != S.RUNNING:
            raise CampaignError(409, f"Cannot pause a {c['status']} campaign")
        self._set_status(cid, S.PAUSED)
        self._release_unsent(cid)
        return self.campaign_view(cid)

    def resume(self, cid: str, force: bool = False) -> dict:
        c = self._campaign(cid)
        if c["status"] == S.RUNNING:
            return self.campaign_view(cid)
        if c["status"] == S.COMPLETED:
            raise CampaignError(409, "Campaign already completed")
        if c["status"] == S.HALTED:
            if not force:
                raise CampaignError(409, "Campaign was halted by the failure threshold; "
                                         "resume with ?force=true to restart the failure-rate sample")
            finished, failed = self._finished_failed(cid, with_baseline=False)
            self.db.execute("UPDATE campaigns SET baseline_finished=?, baseline_failed=? WHERE id=?",
                            (finished, failed, cid))
        self._set_status(cid, S.RUNNING, halt_reason=None)
        return self.campaign_view(cid)

    def campaign_view(self, cid: str) -> dict:
        c = self._campaign(cid)
        counts = {s: 0 for s in S.ALL_STATES}
        for r in self.db.query("SELECT state, COUNT(*) n FROM campaign_devices WHERE campaign_id=? GROUP BY state",
                               (cid,)):
            counts[r["state"]] = r["n"]
        reasons = {}
        for r in self.db.query(
                "SELECT state, COALESCE(reason, '') reason, COUNT(*) n FROM campaign_devices "
                "WHERE campaign_id=? AND state IN (?,?,?) GROUP BY state, reason", (cid, *S.TERMINAL)):
            reasons.setdefault(r["state"], {})[r["reason"] or "-"] = r["n"]
        confirmations = {r["confirmation"]: r["n"] for r in self.db.query(
            "SELECT confirmation, COUNT(*) n FROM campaign_devices WHERE campaign_id=? AND state=? "
            "GROUP BY confirmation", (cid, S.SUCCEEDED))}
        finished = sum(counts[s] for s in S.TERMINAL)
        failed = sum(counts[s] for s in S.FAILURES)
        return {
            "id": cid,
            "status": c["status"],
            "haltReason": c["halt_reason"],
            "targetVersion": c["target_version"],
            "imageUrl": c["image_url"],
            "deviceFilter": {"currentVersion": c["current_version"]},
            "maxConcurrent": c["max_concurrent"],
            "failureThresholdPercent": c["failure_threshold_percent"],
            "totalDevices": sum(counts.values()),
            "counts": counts,
            "inFlight": sum(counts[s] for s in S.IN_FLIGHT),
            "finished": finished,
            "failureRatePercent": round(100 * failed / finished, 2) if finished else 0.0,
            "outcomeReasons": reasons,
            "successEvidence": confirmations,
            "createdAt": c["created_at"],
            "updatedAt": c["updated_at"],
        }

    def list_campaigns(self) -> list[dict]:
        return [self.campaign_view(r["id"]) for r in
                self.db.query("SELECT id FROM campaigns ORDER BY created_at")]

    def devices(self, cid: str, state: str | None, limit: int) -> list[dict]:
        self._campaign(cid)
        sql = ("SELECT device_id, state, reason, confirmation, fault_code, command_key, nudges, deliveries, "
               "updated_at FROM campaign_devices WHERE campaign_id=?")
        params: list = [cid]
        if state:
            sql += " AND state=?"
            params.append(state)
        return [dict(r) for r in self.db.query(sql + " ORDER BY device_id LIMIT ?", (*params, limit))]

    # ------------------------------------------------------------------ device API

    def handle_inform(self, device_id: str, inf: InformRequest) -> dict:
        if inf.transferComplete is not None:
            self._on_transfer_complete(device_id, inf.firmwareVersion, inf.transferComplete)
            return {"commands": []}

        row = self._active_row(device_id)
        if row is None:
            self.metrics.events.labels("inform_no_campaign").inc()
            return {"commands": []}
        c = self._campaign(row["campaign_id"])
        row = self._observe_version(row, c, inf)
        if row["state"] in (S.NOTIFIED, S.DOWNLOAD_SENT) and c["status"] == S.RUNNING:
            cmd = self._issue_download(row, c)
            return {"commands": [cmd] if cmd else []}
        return {"commands": []}

    def handle_command_response(self, device_id: str, resp: CommandResponse) -> dict:
        row = self._by_key(device_id, resp.commandKey)
        if row is None:
            self.metrics.events.labels("unknown_command_key").inc()
            return {"ok": True, "ignored": True}
        if row["state"] not in (S.NOTIFIED, S.DOWNLOAD_SENT):
            # Duplicate or late ack: the device has already progressed past this step
            self.metrics.events.labels("duplicate_command_response").inc()
            return {"ok": True, "ignored": True}

        if resp.status == "ACCEPTED":
            self._move(row, S.ACCEPTED, "ACCEPTED", nudges=0,
                       deadline=self.clock() + self.cfg.accepted_timeout_sec)
        elif resp.reason == "BUSY" and row["state"] == S.DOWNLOAD_SENT:
            # Our re-delivery bounced off a device that is already running this very command,
            # i.e. the original ACCEPTED was lost. Treat as accepted instead of failing a live upgrade.
            self._move(row, S.ACCEPTED, "BUSY_ASSUMED_RUNNING", nudges=0,
                       deadline=self.clock() + self.cfg.accepted_timeout_sec)
        else:
            # A rejection is deterministic (bad image, malformed command); retrying would just repeat it.
            self._move(row, S.FAILED, f"REJECTED_{resp.reason or 'UNKNOWN'}")
        return {"ok": True}

    # ------------------------------------------------------------------ evidence handling

    def _on_transfer_complete(self, device_id: str, version: str, tc: TransferComplete) -> None:
        row = self._by_key(device_id, tc.commandKey)
        if row is None:
            self.metrics.events.labels("unknown_command_key").inc()
            return
        c = self._campaign(row["campaign_id"])
        ok = tc.faultCode == 0
        state = row["state"]

        if state in (S.SUCCEEDED, S.FAILED):
            self.metrics.events.labels("duplicate_or_late_transfer_complete").inc()
            if state == S.SUCCEEDED and ok and row["confirmation"] == "VERSION":
                self.db.execute("UPDATE campaign_devices SET confirmation=? WHERE campaign_id=? AND device_id=?",
                                ("TRANSFER_COMPLETE", row["campaign_id"], row["device_id"]))
            elif state == S.FAILED and not ok and row["reason"] == R_REVERTED:
                # The BOOT-on-old-version guess is now explained by a real fault code
                self.db.execute("UPDATE campaign_devices SET reason=?, fault_code=? WHERE campaign_id=? "
                                "AND device_id=?", (f"FAULT_{tc.faultCode}", tc.faultCode,
                                                    row["campaign_id"], row["device_id"]))
            return
        if state == S.TIMED_OUT:
            self.metrics.events.labels("late_transfer_complete").inc()
        if state == S.PENDING:
            return

        if not ok:
            self._move(row, S.FAILED, f"FAULT_{tc.faultCode}", fault_code=tc.faultCode)
        elif version != c["target_version"]:
            self._move(row, S.FAILED, "VERSION_MISMATCH_AFTER_TRANSFER_COMPLETE", fault_code=0)
        else:
            self._move(row, S.SUCCEEDED, "TRANSFER_COMPLETE", confirmation="TRANSFER_COMPLETE", fault_code=0)

    def _observe_version(self, row, campaign, inf: InformRequest):
        """Use the firmwareVersion in a non-TC inform as evidence about an upgrade in progress."""
        state, target = row["state"], campaign["target_version"]
        on_target = inf.firmwareVersion == target

        if state in (S.ACCEPTED, S.DOWNLOAD_SENT, S.NOTIFIED) and on_target and row["command_key"]:
            # Back on the new image. TransferComplete may still be on its way (late) or never come.
            self._move(row, S.VERIFYING, f"VERSION_SEEN_ON_{inf.event}",
                       deadline=self.clock() + self.cfg.tc_grace_sec)
        elif state == S.ACCEPTED and inf.event == "BOOT":
            # Rebooted but still on the old image and no TransferComplete: the upgrade did not take.
            self._move(row, S.FAILED, R_REVERTED)
        elif state == S.TIMED_OUT and on_target:
            self.metrics.events.labels("late_version_evidence").inc()
            self._move(row, S.SUCCEEDED, "LATE_VERSION_EVIDENCE", confirmation="VERSION")
        else:
            return row
        return self.db.one("SELECT * FROM campaign_devices WHERE campaign_id=? AND device_id=?",
                           (row["campaign_id"], row["device_id"]))

    def _issue_download(self, row, campaign) -> dict | None:
        if row["deliveries"] >= self.cfg.max_deliveries:
            return None
        key = row["command_key"] or uuid.uuid4().hex
        deadline = self.clock() + self.cfg.ack_timeout_sec
        if row["state"] == S.NOTIFIED:
            self._move(row, S.DOWNLOAD_SENT, "DOWNLOAD_ISSUED", command_key=key, nudges=0,
                       deliveries=row["deliveries"] + 1, deadline=deadline)
        else:
            self.metrics.retries.labels("redeliver").inc()
            self.db.execute("UPDATE campaign_devices SET deliveries=deliveries+1, deadline=? "
                            "WHERE campaign_id=? AND device_id=?", (deadline, row["campaign_id"], row["device_id"]))
        return {"type": "DOWNLOAD", "commandKey": key, "url": campaign["image_url"],
                "targetVersion": campaign["target_version"]}

    # ------------------------------------------------------------------ scheduler

    async def tick(self) -> None:
        now = self.clock()
        self._process_timeouts(now)
        for c in self.db.query("SELECT * FROM campaigns WHERE status = ?", (S.RUNNING,)):
            self._dispatch(c, now)
            self._maybe_complete(c["id"])

    def _dispatch(self, c, now: float) -> None:
        """Start PENDING devices up to maxConcurrent in-flight."""
        in_flight = self.db.one(
            f"SELECT COUNT(*) n FROM campaign_devices WHERE campaign_id=? AND state IN ({_q(S.IN_FLIGHT)})",
            (c["id"], *S.IN_FLIGHT))["n"]
        slots = c["max_concurrent"] - in_flight
        if slots <= 0:
            return
        rows = self.db.query("SELECT * FROM campaign_devices WHERE campaign_id=? AND state=? "
                             "ORDER BY rowid LIMIT ?", (c["id"], S.PENDING, slots))
        for row in rows:
            self._move(row, S.NOTIFIED, "NUDGE_SENT", nudges=1, deadline=now + self.cfg.notify_timeout_sec)
            self._nudge(row["device_id"])

    def _process_timeouts(self, now: float) -> None:
        rows = self.db.query(
            f"SELECT * FROM campaign_devices WHERE state IN ({_q(S.IN_FLIGHT)}) AND deadline <= ? "
            "ORDER BY deadline LIMIT 2000", (*S.IN_FLIGHT, now))
        for row in rows:
            state, cfg = row["state"], self.cfg
            if state == S.NOTIFIED:
                # Safe to repeat: a connection request has no side effect on the device
                if row["nudges"] < cfg.max_notify_attempts:
                    self.metrics.retries.labels("nudge").inc()
                    self._backoff_nudge(row, cfg.notify_timeout_sec)
                else:
                    self._move(row, S.TIMED_OUT, "NO_CALLBACK")
            elif state == S.DOWNLOAD_SENT:
                # No ack. Re-delivery reuses the commandKey; if the device is actually running it,
                # it answers BUSY and we adopt that as ACCEPTED instead of starting a second download.
                if row["deliveries"] < cfg.max_deliveries:
                    self.metrics.retries.labels("renudge_for_redelivery").inc()
                    self._move(row, S.NOTIFIED, "ACK_TIMEOUT_RETRY", nudges=1,
                               deadline=now + cfg.notify_timeout_sec)
                    self._nudge(row["device_id"])
                else:
                    self._move(row, S.TIMED_OUT, "NO_ACK")
            elif state == S.ACCEPTED:
                # Not safe to resend Download (the device may be mid-flash). Only ask it to check in
                # so we can read its firmwareVersion.
                if row["nudges"] < cfg.max_verify_nudges:
                    self.metrics.retries.labels("verify_nudge").inc()
                    self.db.execute("UPDATE campaign_devices SET nudges=nudges+1, deadline=? "
                                    "WHERE campaign_id=? AND device_id=?",
                                    (now + cfg.verify_timeout_sec, row["campaign_id"], row["device_id"]))
                    self._nudge(row["device_id"])
                else:
                    self._move(row, S.TIMED_OUT, "NO_REPORT_AFTER_ACCEPT")
            elif state == S.VERIFYING:
                # Grace over: the device is running the target image, which is what the campaign wants.
                self._move(row, S.SUCCEEDED, R_VERSION_NO_TC, confirmation="VERSION")

    def _backoff_nudge(self, row, base: float) -> None:
        delay = base * self.cfg.backoff_factor ** row["nudges"] * random.uniform(0.9, 1.1)
        self.db.execute("UPDATE campaign_devices SET nudges=nudges+1, deadline=? WHERE campaign_id=? AND device_id=?",
                        (self.clock() + delay, row["campaign_id"], row["device_id"]))
        self._nudge(row["device_id"])

    def _maybe_complete(self, cid: str) -> None:
        open_rows = self.db.one(
            f"SELECT COUNT(*) n FROM campaign_devices WHERE campaign_id=? AND state IN "
            f"({_q((S.PENDING,) + S.IN_FLIGHT)})", (cid, S.PENDING, *S.IN_FLIGHT))["n"]
        if open_rows == 0:
            self._set_status(cid, S.COMPLETED)
            log.info("Campaign %s completed", cid)

    def _check_threshold(self, cid: str) -> None:
        c = self._campaign(cid)
        finished, failed = self._finished_failed(cid)
        if c["status"] != S.RUNNING or finished < self.cfg.min_sample_size:
            return
        rate = 100 * failed / finished
        if rate > c["failure_threshold_percent"]:
            reason = (f"failure rate {rate:.1f}% > {c['failure_threshold_percent']}% "
                      f"after {finished} finished devices")
            self._set_status(cid, S.HALTED, halt_reason=reason)
            self._release_unsent(cid)
            self.metrics.halts.inc()
            log.warning("Campaign %s HALTED: %s", cid, reason)

    def _finished_failed(self, cid: str, with_baseline: bool = True) -> tuple[int, int]:
        r = self.db.one(
            "SELECT SUM(state IN (?,?,?)) fin, SUM(state IN (?,?)) bad FROM campaign_devices WHERE campaign_id=?",
            (*S.TERMINAL, *S.FAILURES, cid))
        finished, failed = r["fin"] or 0, r["bad"] or 0
        if with_baseline:
            c = self._campaign(cid)
            finished = max(0, finished - c["baseline_finished"])
            failed = max(0, failed - c["baseline_failed"])
        return finished, failed

    def _release_unsent(self, cid: str) -> None:
        """Pause/halt: devices that were nudged but never given a Download go back to PENDING (nothing to undo)."""
        rows = self.db.query("SELECT * FROM campaign_devices WHERE campaign_id=? AND state=? AND command_key IS NULL",
                             (cid, S.NOTIFIED))
        for row in rows:
            self._move(row, S.PENDING, "CAMPAIGN_NOT_RUNNING", nudges=0, deadline=None)

    # ------------------------------------------------------------------ helpers

    def _move(self, row, to: str, reason: str | None = None, **fields) -> None:
        frm = row["state"]
        if to not in S.TRANSITIONS[frm]:
            raise RuntimeError(f"Illegal transition {frm} -> {to} for {row['device_id']}")
        now = self.clock()
        if to in S.TERMINAL:
            fields.setdefault("deadline", None)
        cols = {"state": to, "reason": reason, "updated_at": now, **fields}
        with self.db.tx():
            self.db.execute(
                f"UPDATE campaign_devices SET {', '.join(f'{k}=?' for k in cols)} "
                "WHERE campaign_id=? AND device_id=?", (*cols.values(), row["campaign_id"], row["device_id"]))
            self.db.execute("INSERT INTO device_events (ts, campaign_id, device_id, from_state, to_state, reason) "
                            "VALUES (?,?,?,?,?,?)", (now, row["campaign_id"], row["device_id"], frm, to, reason))
        self.metrics.transitions.labels(frm, to).inc()
        if to in S.TERMINAL:
            self.metrics.terminal.labels(to, reason or "-").inc()
        if to in S.FAILURES:
            self._check_threshold(row["campaign_id"])

    def _set_status(self, cid: str, status: str, **fields) -> None:
        cols = {"status": status, "updated_at": self.clock(), **fields}
        self.db.execute(f"UPDATE campaigns SET {', '.join(f'{k}=?' for k in cols)} WHERE id=?", (*cols.values(), cid))

    def _campaign(self, cid: str):
        c = self.db.one("SELECT * FROM campaigns WHERE id=?", (cid,))
        if c is None:
            raise CampaignError(404, f"Campaign {cid} not found")
        return c

    def _active_row(self, device_id: str):
        """The device's row in the newest campaign where it is in flight, or timed out (late evidence)."""
        return self.db.one(
            "SELECT d.* FROM campaign_devices d JOIN campaigns c ON c.id = d.campaign_id "
            f"WHERE d.device_id=? AND d.state IN ({_q(S.IN_FLIGHT + (S.TIMED_OUT,))}) "
            "ORDER BY c.created_at DESC LIMIT 1", (device_id, *S.IN_FLIGHT, S.TIMED_OUT))

    def _by_key(self, device_id: str, key: str):
        return self.db.one("SELECT * FROM campaign_devices WHERE command_key=? AND device_id=?", (key, device_id))

    def _nudge(self, device_id: str) -> None:
        task = asyncio.get_running_loop().create_task(self._send_nudge(device_id))
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def _send_nudge(self, device_id: str) -> None:
        async with self._nudge_slots:
            try:
                status = await self.sim.connection_request(device_id)
                if status != 202:
                    log.warning("connection-request %s -> HTTP %s; timeout will retry", device_id, status)
            except httpx.HTTPError as e:
                log.warning("connection-request %s failed: %r; timeout will retry", device_id, e)

    def refresh_gauges(self) -> None:
        self.metrics.campaign_devices.clear()
        for r in self.db.query("SELECT campaign_id, state, COUNT(*) n FROM campaign_devices GROUP BY 1, 2"):
            self.metrics.campaign_devices.labels(r["campaign_id"], r["state"]).set(r["n"])
        for r in self.db.query("SELECT id FROM campaigns"):
            self.metrics.failure_rate.labels(r["id"]).set(self.campaign_view(r["id"])["failureRatePercent"])


def _q(items) -> str:
    return ",".join("?" * len(items))
