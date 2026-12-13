"""Configuration from environment variables (and an optional agents file)."""
from __future__ import annotations

import json
import os
from dataclasses import dataclass


@dataclass(frozen=True)
class AgentConf:
    name: str
    url: str
    token: str | None = None


@dataclass(frozen=True)
class Config:
    agents: list[AgentConf]
    provider: str
    state_file: str
    poll_interval: float
    delivery_timeout: float
    request_timeout: float
    history_ns: int
    ui_user: str | None
    ui_password: str | None


def _float(name: str, default: float) -> float:
    return float(os.environ.get(name, default))


def load() -> Config:
    default_token = os.environ.get("AGENT_API_TOKEN") or None
    agents: list[AgentConf] = []

    # AGENTS_FILE: [{"name": "node-a", "url": "http://10.0.1.185:8080", "token": "..."}]
    path = os.environ.get("AGENTS_FILE")
    if path:
        with open(path, encoding="utf-8") as f:
            for a in json.load(f):
                agents.append(AgentConf(a["name"], a["url"].rstrip("/"), a.get("token") or default_token))

    # AGENTS: node-a=http://10.0.1.185:8080,node-b=http://10.0.11.82:8080
    for part in (p.strip() for p in os.environ.get("AGENTS", "").split(",")):
        if not part:
            continue
        name, sep, url = part.partition("=")
        if not sep or not name.strip() or not url.strip():
            raise SystemExit(f"AGENTS entry '{part}' must look like name=http://host:8080")
        agents.append(AgentConf(name.strip(), url.strip().rstrip("/"), default_token))

    if not agents:
        raise SystemExit("No agents configured: set AGENTS=name=url,... or AGENTS_FILE")
    names = [a.name for a in agents]
    if len(set(names)) != len(names):
        raise SystemExit(f"Agent names must be unique: {names}")

    return Config(
        agents=agents,
        provider=os.environ.get("FABRICS_PROVIDER", "efa"),
        state_file=os.environ.get("STATE_FILE", "/data/replications.json"),
        poll_interval=_float("POLL_INTERVAL_S", 2.0),
        delivery_timeout=_float("DELIVERY_TIMEOUT_S", 15.0),
        request_timeout=_float("AGENT_TIMEOUT_S", 5.0),
        history_ns=int(os.environ.get("REPLICA_HISTORY_NS", 200_000_000)),
        ui_user=os.environ.get("UI_USER") or None,
        ui_password=os.environ.get("UI_PASSWORD") or None,
    )
