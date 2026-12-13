"""Activity log: every Agent API call the orchestrator makes, plus workflow messages."""
from __future__ import annotations

from collections import deque
from datetime import datetime, timezone
from typing import Any


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


class Activity:
    def __init__(self, size: int = 1000) -> None:
        self._entries: deque[dict[str, Any]] = deque(maxlen=size)
        self._seq = 0

    def _add(self, entry: dict[str, Any]) -> None:
        self._seq += 1
        entry["seq"] = self._seq
        entry["ts"] = now_iso()
        self._entries.append(entry)

    def call(self, *, host: str, method: str, path: str, status: int | None, ms: int,
             poll: bool, step: str | None, rid: str | None, error: str | None) -> None:
        self._add({"kind": "poll" if poll else "call", "host": host, "method": method, "path": path,
                   "status": status, "ms": ms, "step": step, "replicationId": rid, "error": error})

    def info(self, message: str, rid: str | None = None, level: str = "info") -> None:
        self._add({"kind": "message", "level": level, "message": message, "replicationId": rid})

    def since(self, seq: int, polling: bool) -> list[dict[str, Any]]:
        return [e for e in self._entries if e["seq"] > seq and (polling or e["kind"] != "poll")]
