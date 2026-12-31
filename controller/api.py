import asyncio
import logging
import time
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Query, Request, Response
from fastapi.responses import JSONResponse

from .config import Settings, load_settings
from .db import Database
from .metrics import Metrics
from .models import CampaignCreate, CommandResponse, InformRequest
from .service import CampaignError, CampaignService
from .simulator_client import SimulatorClient

log = logging.getLogger("controller")


async def scheduler_loop(service: CampaignService, interval: float) -> None:
    while True:
        try:
            await service.tick()
        except Exception:
            log.exception("Scheduler tick failed")
        await asyncio.sleep(interval)


def create_app(settings: Settings | None = None, sim_client=None, run_scheduler: bool = True) -> FastAPI:
    settings = settings or load_settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        db = Database(settings.db_path)
        metrics = Metrics()
        sim = sim_client or SimulatorClient(settings.simulator_url, settings.sim_http_timeout_sec, metrics)
        service = CampaignService(db, settings, sim, metrics)
        app.state.service, app.state.metrics = service, metrics
        service.recover()
        task = asyncio.create_task(scheduler_loop(service, settings.tick_interval_sec)) if run_scheduler else None
        try:
            yield
        finally:
            if task:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
            await service.shutdown()
            await sim.aclose()
            db.close()

    app = FastAPI(title="Firmware Campaign Controller", lifespan=lifespan)

    @app.middleware("http")
    async def count_requests(request: Request, call_next):
        start = time.perf_counter()
        status = "500"
        try:
            response = await call_next(request)
            status = str(response.status_code)
            return response
        finally:
            route = request.scope.get("route")
            endpoint = route.path if route else "unmatched"
            m: Metrics = request.app.state.metrics
            m.http_requests.labels("inbound", endpoint, request.method, status).inc()
            m.http_duration.labels("inbound", endpoint).observe(time.perf_counter() - start)

    @app.exception_handler(CampaignError)
    async def campaign_error(_request: Request, exc: CampaignError):
        return JSONResponse({"error": exc.message}, status_code=exc.status)

    def svc(request: Request) -> CampaignService:
        return request.app.state.service

    # ---- Device -> controller
    @app.post("/devices/{device_id}/inform")
    async def inform(device_id: str, body: InformRequest, request: Request):
        if body.deviceId != device_id:
            raise HTTPException(400, "deviceId in body does not match the path")
        return svc(request).handle_inform(device_id, body)

    @app.post("/devices/{device_id}/command-response")
    async def command_response(device_id: str, body: CommandResponse, request: Request):
        return svc(request).handle_command_response(device_id, body)

    # ---- Operator
    @app.post("/campaigns", status_code=201)
    async def create_campaign(body: CampaignCreate, request: Request):
        return await svc(request).create_campaign(body)

    @app.get("/campaigns")
    async def list_campaigns(request: Request):
        return svc(request).list_campaigns()

    @app.get("/campaigns/{campaign_id}")
    async def get_campaign(campaign_id: str, request: Request):
        return svc(request).campaign_view(campaign_id)

    @app.post("/campaigns/{campaign_id}/pause")
    async def pause(campaign_id: str, request: Request):
        return svc(request).pause(campaign_id)

    @app.post("/campaigns/{campaign_id}/resume")
    async def resume(campaign_id: str, request: Request, force: bool = False):
        return svc(request).resume(campaign_id, force)

    @app.get("/campaigns/{campaign_id}/devices")
    async def campaign_devices(campaign_id: str, request: Request, state: str | None = None,
                               limit: int = Query(100, ge=1, le=5000)):
        return svc(request).devices(campaign_id, state, limit)

    # ---- Ops
    @app.get("/metrics")
    async def metrics_endpoint(request: Request):
        svc(request).refresh_gauges()
        return Response(request.app.state.metrics.render(), media_type="text/plain; version=0.0.4")

    @app.get("/healthz")
    async def healthz():
        return {"status": "ok"}

    return app
