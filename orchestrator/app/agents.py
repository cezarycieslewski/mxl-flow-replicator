"""HTTP client for the MXL Flow Replicator Agent API (/agent/v1). Every call is logged."""
from __future__ import annotations

import time
from typing import Any

import httpx

from .activity import Activity
from .config import Config


class StepError(Exception):
    """A workflow step got an unexpected answer from an agent."""

    def __init__(self, step: str, host: str, status: int | None, body: Any, error: str | None = None):
        self.step, self.host, self.status, self.body = step, host, status, body
        if status is None:
            why = f"agent {host} unreachable ({error})"
        elif isinstance(body, dict) and body.get("type"):
            why = f"{status} {body.get('type')}: {body.get('detail', '')}".strip()
        else:
            why = f"HTTP {status}"
        super().__init__(f"{step}: {why}")


class AgentPool:
    def __init__(self, cfg: Config, activity: Activity) -> None:
        self.agents = {a.name: a for a in cfg.agents}
        self.activity = activity
        self.timeout = cfg.request_timeout
        self.client = httpx.AsyncClient(timeout=cfg.request_timeout)

    async def close(self) -> None:
        await self.client.aclose()

    async def call(self, host: str, method: str, path: str, *, json: Any = None, step: str | None = None,
                   rid: str | None = None, poll: bool = False, timeout: float | None = None
                   ) -> tuple[int | None, Any]:
        """Returns (status, body). status is None when the agent could not be reached."""
        agent = self.agents[host]
        headers = {"Authorization": f"Bearer {agent.token}"} if agent.token else {}
        started = time.monotonic()
        status: int | None = None
        body: Any = None
        error: str | None = None
        try:
            r = await self.client.request(method, agent.url + path, json=json, headers=headers,
                                          timeout=timeout or self.timeout)
            status = r.status_code
            if r.content:
                ctype = r.headers.get("content-type", "")
                body = r.json() if "json" in ctype else r.text
            if status >= 400 and isinstance(body, dict):
                error = body.get("type")
        except httpx.TimeoutException:
            error = "timeout"
        except httpx.HTTPError as e:
            error = type(e).__name__
        ms = int((time.monotonic() - started) * 1000)
        if status is None:
            body = {"error": error}
        self.activity.call(host=host, method=method, path=path, status=status, ms=ms, poll=poll,
                           step=step, rid=rid, error=error)
        return status, body

    async def expect(self, host: str, method: str, path: str, ok: tuple[int, ...], *, step: str,
                     rid: str | None = None, json: Any = None, timeout: float | None = None) -> tuple[int, Any]:
        status, body = await self.call(host, method, path, json=json, step=step, rid=rid, timeout=timeout)
        if status not in ok:
            raise StepError(step, host, status, body, None if status else "no answer")
        return status, body
