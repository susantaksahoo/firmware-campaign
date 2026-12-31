import time

import httpx

from .metrics import Metrics


class SimulatorClient:
    """Controller -> device calls. Every call is counted by endpoint type and status code."""

    def __init__(self, base_url: str, timeout: float, metrics: Metrics):
        self._http = httpx.AsyncClient(base_url=base_url, timeout=timeout)
        self._metrics = metrics

    async def _call(self, endpoint: str, method: str, path: str, **kwargs) -> httpx.Response:
        start = time.perf_counter()
        status = "error"
        try:
            resp = await self._http.request(method, path, **kwargs)
            status = str(resp.status_code)
            return resp
        finally:
            self._metrics.http_requests.labels("outbound", endpoint, method, status).inc()
            self._metrics.http_duration.labels("outbound", endpoint).observe(time.perf_counter() - start)

    async def connection_request(self, device_id: str) -> int:
        """Returns the HTTP status (202 = nudge delivered). Raises httpx.HTTPError on transport failure."""
        resp = await self._call("connection_request", "POST", f"/devices/{device_id}/connection-request")
        return resp.status_code

    async def list_devices(self, version: str) -> list[dict]:
        resp = await self._call("list_devices", "GET", "/devices", params={"version": version})
        resp.raise_for_status()
        return resp.json()

    async def aclose(self) -> None:
        await self._http.aclose()
