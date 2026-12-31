import time

from fastapi.testclient import TestClient

from controller.api import create_app
from controller.config import Settings

from .test_service import FakeSim

BODY = {"targetVersion": "2.0.0", "imageUrl": "http://img/fw.bin", "deviceFilter": {"currentVersion": "1.0.0"},
        "maxConcurrent": 2, "failureThresholdPercent": 20}


def test_api_flow_and_metrics(tmp_path):
    settings = Settings(db_path=str(tmp_path / "api.db"), tick_interval_sec=0.05)
    with TestClient(create_app(settings, sim_client=FakeSim(3))) as c:
        created = c.post("/campaigns", json=BODY)
        assert created.status_code == 201
        cid = created.json()["id"]
        dev = "GW-000"

        for _ in range(100):           # wait for the scheduler to notify the device
            if c.get(f"/campaigns/{cid}").json()["counts"]["NOTIFIED"]:
                break
            time.sleep(0.05)

        inform = {"deviceId": dev, "firmwareVersion": "1.0.0", "event": "CONNECTION_REQUEST"}
        cmd = c.post(f"/devices/{dev}/inform", json=inform).json()["commands"][0]
        assert c.post(f"/devices/{dev}/command-response",
                      json={"commandKey": cmd["commandKey"], "status": "ACCEPTED"}).status_code == 200
        done = {"deviceId": dev, "firmwareVersion": "2.0.0", "event": "TRANSFER_COMPLETE",
                "transferComplete": {"commandKey": cmd["commandKey"], "faultCode": 0,
                                     "startTime": 1.0, "completeTime": 2.0}}
        assert c.post(f"/devices/{dev}/inform", json=done).status_code == 200
        assert c.post(f"/devices/{dev}/inform", json=done).status_code == 200   # duplicate is harmless

        view = c.get(f"/campaigns/{cid}").json()
        assert view["counts"]["SUCCEEDED"] == 1 and view["successEvidence"] == {"TRANSFER_COMPLETE": 1}

        text = c.get("/metrics").text
        assert 'fw_http_requests_total{direction="inbound",endpoint="/devices/{device_id}/inform"' in text
        assert 'fw_http_requests_total{direction="outbound",endpoint="connection_request"' not in text  # fake sim
        assert 'fw_device_outcomes_total{reason="TRANSFER_COMPLETE",state="SUCCEEDED"} 1.0' in text
        assert 'fw_events_total{type="duplicate_or_late_transfer_complete"} 1.0' in text


def test_validation_and_errors(tmp_path):
    settings = Settings(db_path=str(tmp_path / "api.db"))
    with TestClient(create_app(settings, sim_client=FakeSim(1), run_scheduler=False)) as c:
        assert c.post("/campaigns", json={**BODY, "maxConcurrent": 0}).status_code == 422
        assert c.get("/campaigns/missing").status_code == 404
        bad = {"deviceId": "other", "firmwareVersion": "1", "event": "PERIODIC"}
        assert c.post("/devices/GW-1/inform", json=bad).status_code == 400
        assert c.post("/devices/GW-1/inform", json={**bad, "deviceId": "GW-1", "event": "NOPE"}).status_code == 422
        # Unknown device / no campaign: harmless empty response
        ok = c.post("/devices/GW-1/inform", json={**bad, "deviceId": "GW-1"})
        assert ok.json() == {"commands": []}
