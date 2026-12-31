import asyncio

import pytest

from controller.config import Settings
from controller.db import Database
from controller.metrics import Metrics
from controller.models import CampaignCreate, CommandResponse, InformRequest, TransferComplete
from controller.service import CampaignService

TARGET, OLD = "2.0.0", "1.0.0"


class FakeSim:
    def __init__(self, n=5):
        self.ids = [f"GW-{i:03d}" for i in range(n)]
        self.nudges: list[str] = []

    async def list_devices(self, version):
        return [{"deviceId": i, "firmwareVersion": version} for i in self.ids]

    async def connection_request(self, device_id):
        self.nudges.append(device_id)
        return 202

    async def aclose(self):
        pass


class Clock:
    def __init__(self):
        self.t = 1_000_000.0

    def __call__(self):
        return self.t

    def advance(self, sec):
        self.t += sec


class Harness:
    def __init__(self, tmp_path, n=5, **cfg):
        self.settings = Settings(db_path=str(tmp_path / "c.db"), min_sample_size=cfg.pop("min_sample_size", 1000),
                                 **cfg)
        self.sim, self.clock = FakeSim(n), Clock()
        self.open()

    def open(self):
        self.db = Database(self.settings.db_path)
        self.svc = CampaignService(self.db, self.settings, self.sim, Metrics(), self.clock)

    async def campaign(self, max_concurrent=10, threshold=50.0):
        v = await self.svc.create_campaign(CampaignCreate(
            targetVersion=TARGET, imageUrl="http://img/fw.bin", deviceFilter={"currentVersion": OLD},
            maxConcurrent=max_concurrent, failureThresholdPercent=threshold))
        self.cid = v["id"]
        return v

    async def tick(self):
        await self.svc.tick()
        await asyncio.sleep(0)  # let nudge tasks run

    def counts(self):
        return self.svc.campaign_view(self.cid)["counts"]

    def state(self, dev):
        return self.db.one("SELECT * FROM campaign_devices WHERE device_id=?", (dev,))

    def inform(self, dev, event="CONNECTION_REQUEST", version=OLD, tc=None):
        return self.svc.handle_inform(dev, InformRequest(
            deviceId=dev, firmwareVersion=version, event=event,
            transferComplete=TransferComplete(**tc) if tc else None))

    def respond(self, dev, key, status="ACCEPTED", reason=None):
        return self.svc.handle_command_response(dev, CommandResponse(commandKey=key, status=status, reason=reason))

    def to_accepted(self, dev):
        key = self.inform(dev)["commands"][0]["commandKey"]
        self.respond(dev, key)
        return key


@pytest.fixture
def h(tmp_path):
    return Harness(tmp_path)


async def test_happy_path_and_duplicate_transfer_complete(h):
    await h.campaign()
    await h.tick()
    dev = h.sim.nudges[0]
    assert h.state(dev)["state"] == "NOTIFIED"

    cmd = h.inform(dev)["commands"][0]
    assert cmd["type"] == "DOWNLOAD" and cmd["targetVersion"] == TARGET and cmd["url"] == "http://img/fw.bin"
    assert h.state(dev)["state"] == "DOWNLOAD_SENT"
    h.respond(dev, cmd["commandKey"])
    assert h.state(dev)["state"] == "ACCEPTED"

    tc = {"commandKey": cmd["commandKey"], "faultCode": 0}
    h.inform(dev, "TRANSFER_COMPLETE", TARGET, tc)
    assert h.state(dev)["state"] == "SUCCEEDED" and h.state(dev)["confirmation"] == "TRANSFER_COMPLETE"

    events_before = h.db.query("SELECT COUNT(*) n FROM device_events")[0]["n"]
    h.inform(dev, "TRANSFER_COMPLETE", TARGET, tc)       # duplicate
    h.respond(dev, cmd["commandKey"])                     # duplicate ack
    assert h.state(dev)["state"] == "SUCCEEDED"
    assert h.db.query("SELECT COUNT(*) n FROM device_events")[0]["n"] == events_before


async def test_max_concurrent_enforced(tmp_path):
    h = Harness(tmp_path, n=6)
    await h.campaign(max_concurrent=2)
    for _ in range(3):
        await h.tick()
        assert h.svc.campaign_view(h.cid)["inFlight"] == 2
    dev = h.sim.nudges[0]
    h.to_accepted(dev)
    key = h.state(dev)["command_key"]
    h.inform(dev, "TRANSFER_COMPLETE", TARGET, {"commandKey": key, "faultCode": 0})
    await h.tick()
    view = h.svc.campaign_view(h.cid)
    assert view["inFlight"] == 2 and view["counts"]["SUCCEEDED"] == 1 and view["counts"]["PENDING"] == 3


async def test_boot_on_target_version_without_transfer_complete_is_success_after_grace(h):
    await h.campaign()
    await h.tick()
    dev = h.sim.nudges[0]
    key = h.to_accepted(dev)

    h.inform(dev, "BOOT", TARGET)
    assert h.state(dev)["state"] == "VERIFYING"
    h.clock.advance(h.settings.tc_grace_sec + 1)
    await h.tick()
    row = h.state(dev)
    assert row["state"] == "SUCCEEDED" and row["confirmation"] == "VERSION"

    # A late TransferComplete only upgrades the evidence
    h.inform(dev, "TRANSFER_COMPLETE", TARGET, {"commandKey": key, "faultCode": 0})
    assert h.state(dev)["confirmation"] == "TRANSFER_COMPLETE"


async def test_boot_on_old_version_fails_and_late_fault_code_explains_it(h):
    await h.campaign()
    await h.tick()
    dev = h.sim.nudges[0]
    key = h.to_accepted(dev)
    h.inform(dev, "BOOT", OLD)
    assert h.state(dev)["state"] == "FAILED" and h.state(dev)["reason"] == "BOOT_ON_OLD_VERSION"
    h.inform(dev, "TRANSFER_COMPLETE", OLD, {"commandKey": key, "faultCode": 9010})
    assert h.state(dev)["reason"] == "FAULT_9010"


async def test_fault_and_version_mismatch_and_rejection(h):
    await h.campaign()
    await h.tick()
    d0, d1, d2 = h.sim.nudges[:3]
    k0 = h.to_accepted(d0)
    h.inform(d0, "TRANSFER_COMPLETE", OLD, {"commandKey": k0, "faultCode": 9010})
    assert h.state(d0)["reason"] == "FAULT_9010"

    k1 = h.to_accepted(d1)
    h.inform(d1, "TRANSFER_COMPLETE", OLD, {"commandKey": k1, "faultCode": 0})
    assert h.state(d1)["reason"] == "VERSION_MISMATCH_AFTER_TRANSFER_COMPLETE"

    k2 = h.inform(d2)["commands"][0]["commandKey"]
    h.respond(d2, k2, "REJECTED", "UNSUPPORTED_IMAGE")
    assert h.state(d2)["state"] == "FAILED" and h.state(d2)["reason"] == "REJECTED_UNSUPPORTED_IMAGE"


async def test_unknown_command_key_is_ignored(h):
    await h.campaign()
    await h.tick()
    dev = h.sim.nudges[0]
    h.inform(dev, "TRANSFER_COMPLETE", TARGET, {"commandKey": "nope", "faultCode": 0})
    assert h.state(dev)["state"] == "NOTIFIED"


async def test_unreachable_device_is_retried_with_backoff_then_times_out(h):
    await h.campaign(max_concurrent=1)
    await h.tick()
    dev = h.sim.nudges[0]
    for expected_nudges in (2, 3):
        h.clock.advance(1000)
        await h.tick()
        assert h.state(dev)["nudges"] == expected_nudges
    h.clock.advance(1000)
    await h.tick()
    assert h.state(dev)["state"] == "TIMED_OUT" and h.state(dev)["reason"] == "NO_CALLBACK"
    assert len([n for n in h.sim.nudges if n == dev]) == 3

    # Late proof still promotes it
    h.inform(dev, "PERIODIC", TARGET)
    assert h.state(dev)["state"] == "SUCCEEDED"


async def test_accepted_timeout_never_resends_download(h):
    await h.campaign(max_concurrent=1)
    await h.tick()
    dev = h.sim.nudges[0]
    h.to_accepted(dev)
    assert h.inform(dev, "PERIODIC", OLD)["commands"] == []      # still downloading: no second Download

    for _ in range(2):
        h.clock.advance(h.settings.accepted_timeout_sec + 1)
        await h.tick()
        assert h.state(dev)["state"] == "ACCEPTED"
    assert h.state(dev)["deliveries"] == 1
    h.clock.advance(h.settings.verify_timeout_sec + 1)
    await h.tick()
    assert h.state(dev)["state"] == "TIMED_OUT" and h.state(dev)["reason"] == "NO_REPORT_AFTER_ACCEPT"


async def test_lost_ack_redelivers_same_key_and_busy_means_running(h):
    await h.campaign(max_concurrent=1)
    await h.tick()
    dev = h.sim.nudges[0]
    key = h.inform(dev)["commands"][0]["commandKey"]
    h.clock.advance(h.settings.ack_timeout_sec + 1)
    await h.tick()
    assert h.state(dev)["state"] == "NOTIFIED"
    again = h.inform(dev)["commands"][0]
    assert again["commandKey"] == key and h.state(dev)["deliveries"] == 2
    h.respond(dev, key, "REJECTED", "BUSY")
    assert h.state(dev)["state"] == "ACCEPTED"


async def test_failure_threshold_halts_and_resume_requires_force(tmp_path):
    h = Harness(tmp_path, n=10, min_sample_size=3)
    await h.campaign(max_concurrent=10, threshold=50)
    await h.tick()
    for dev in h.sim.nudges[:3]:
        k = h.inform(dev)["commands"][0]["commandKey"]
        h.respond(dev, k, "REJECTED", "UNSUPPORTED_IMAGE")
    view = h.svc.campaign_view(h.cid)
    assert view["status"] == "HALTED" and "failure rate" in view["haltReason"]
    # Devices nudged but not yet given a Download are released
    assert view["counts"]["NOTIFIED"] == 0 and view["counts"]["PENDING"] == 7

    await h.tick()
    assert h.svc.campaign_view(h.cid)["inFlight"] == 0
    with pytest.raises(Exception) as e:
        h.svc.resume(h.cid)
    assert e.value.status == 409
    assert h.svc.resume(h.cid, force=True)["status"] == "RUNNING"


async def test_pause_resume(tmp_path):
    h = Harness(tmp_path, n=4)
    await h.campaign(max_concurrent=2)
    await h.tick()
    assert h.svc.pause(h.cid)["status"] == "PAUSED"
    assert h.counts()["PENDING"] == 4
    assert h.inform(h.sim.nudges[0])["commands"] == []
    await h.tick()
    assert h.svc.campaign_view(h.cid)["inFlight"] == 0
    assert h.svc.pause(h.cid)["status"] == "PAUSED"      # idempotent
    assert h.svc.resume(h.cid)["status"] == "RUNNING"
    await h.tick()
    assert h.svc.campaign_view(h.cid)["inFlight"] == 2


async def test_campaign_completes(tmp_path):
    h = Harness(tmp_path, n=1)
    await h.campaign()
    await h.tick()
    dev = h.sim.nudges[0]
    key = h.to_accepted(dev)
    h.inform(dev, "TRANSFER_COMPLETE", TARGET, {"commandKey": key, "faultCode": 0})
    await h.tick()
    assert h.svc.campaign_view(h.cid)["status"] == "COMPLETED"


async def test_state_survives_restart(tmp_path):
    h = Harness(tmp_path, n=3)
    await h.campaign(max_concurrent=3)
    await h.tick()
    dev = h.sim.nudges[0]
    key = h.to_accepted(dev)
    before = h.svc.campaign_view(h.cid)

    h.db.close()
    h.clock.advance(5000)       # a long outage must not burn the retry budget
    h.open()
    h.svc.recover()
    await asyncio.sleep(0)
    after = h.svc.campaign_view(h.cid)
    assert after["counts"] == before["counts"]
    assert h.state(dev)["nudges"] == 0 and h.state(dev)["deadline"] > h.clock.t

    h.inform(dev, "TRANSFER_COMPLETE", TARGET, {"commandKey": key, "faultCode": 0})
    assert h.state(dev)["state"] == "SUCCEEDED"
    assert h.sim.nudges.count(h.sim.nudges[1]) >= 2      # NOTIFIED devices were re-nudged on recovery


async def test_device_in_active_campaign_is_not_enrolled_twice(h):
    first = await h.campaign()
    second = await h.campaign()
    assert first["totalDevices"] == 5 and second["totalDevices"] == 0 and second["skippedDevices"] == 5
