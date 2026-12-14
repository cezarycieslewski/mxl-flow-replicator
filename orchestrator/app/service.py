"""Replication orchestration over the Agent API, as described in docs/integration-spec.md.

A replication copies one flow from a source host/domain to a destination host/domain:

  connect:    read flow definition (source) -> create target (destination) -> create or reuse
              initiator (source) -> attach targetInfo (source) -> poll target until grains arrive
  disconnect: detach (source) -> delete initiator if no destination is left (source)
              -> delete target (destination)

A background loop compares every replication with what the agents report and repairs it:
a lost target is re-created and re-attached, a lost initiator is re-created and every
destination of that flow is re-attached.
"""
from __future__ import annotations

import asyncio
import json
import os
import time
import uuid
from collections import defaultdict
from typing import Any

from .activity import Activity, now_iso
from .agents import AgentPool, StepError
from .config import Config

CONNECTING = "CONNECTING"      # creating target, initiator, attachment
VERIFYING = "VERIFYING"        # attached, waiting for the first grains on the destination
ACTIVE = "ACTIVE"              # destination target committing grains
NO_DATA = "NO_DATA"            # attached, but nothing has arrived
DEGRADED = "DEGRADED"          # data stopped, or a repair failed (retried every poll)
RECOVERING = "RECOVERING"      # re-creating a lost target or initiator
UNKNOWN = "UNKNOWN"            # an agent does not answer
FAILED = "FAILED"              # connect failed; resources were removed
DISCONNECTING = "DISCONNECTING"

BUSY = {CONNECTING, VERIFYING, RECOVERING, DISCONNECTING}
PRIVATE = {"targetInfo", "flowDef"}  # never sent to the browser


class UserError(Exception):
    def __init__(self, status: int, message: str):
        self.status = status
        super().__init__(message)


class Orchestrator:
    def __init__(self, cfg: Config, pool: AgentPool, activity: Activity) -> None:
        self.cfg, self.pool, self.log = cfg, pool, activity
        self.reps: dict[str, dict[str, Any]] = {}
        self.locks: dict[tuple, asyncio.Lock] = defaultdict(asyncio.Lock)
        self._tasks: set[asyncio.Task] = set()
        self._load()

    # ------------------------------------------------------------------ persistence
    def _load(self) -> None:
        try:
            with open(self.cfg.state_file, encoding="utf-8") as f:
                data = json.load(f)
        except FileNotFoundError:
            return
        except (OSError, ValueError) as e:
            self.log.info(f"Could not read {self.cfg.state_file}: {e}", level="error")
            return
        for r in data.get("replications", []):
            if r.get("state") == DISCONNECTING:
                self.reps[r["id"]] = r
                continue
            # Anything else is checked and repaired by the reconcile loop.
            r["state"], r["detail"] = UNKNOWN, "orchestrator restarted: checking the agents"
            self.reps[r["id"]] = r
        if self.reps:
            self.log.info(f"Loaded {len(self.reps)} replication(s) from {self.cfg.state_file}")

    def resume(self) -> None:
        """Finish disconnects that were interrupted by a restart (call once the loop runs)."""
        for r in list(self.reps.values()):
            if r.get("state") == DISCONNECTING:
                self._spawn(self._disconnect(r))

    def _save(self) -> None:
        path = self.cfg.state_file
        try:
            os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
            tmp = path + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump({"replications": [{k: v for k, v in r.items() if not k.startswith("_")}
                                            for r in self.reps.values()]}, f, indent=2)
            os.replace(tmp, path)
        except OSError as e:
            self.log.info(f"Could not write {path}: {e}", level="error")

    # ------------------------------------------------------------------ helpers
    @staticmethod
    def public(r: dict[str, Any]) -> dict[str, Any]:
        return {k: v for k, v in r.items() if k not in PRIVATE and not k.startswith("_")}

    def list(self) -> list[dict[str, Any]]:
        return [self.public(r) for r in sorted(self.reps.values(), key=lambda r: r["createdAt"])]

    @staticmethod
    def _key(r: dict[str, Any]) -> tuple:
        """One initiator per (source host, source domain, flow, provider)."""
        return (r["source"]["host"], r["source"]["domainId"], r["flowId"], r["provider"])

    def _spawn(self, coro) -> None:
        t = asyncio.create_task(coro)
        self._tasks.add(t)
        t.add_done_callback(self._tasks.discard)

    @staticmethod
    def _set(r: dict[str, Any], state: str, detail: str | None = None) -> None:
        r["state"], r["detail"], r["updatedAt"] = state, detail, now_iso()

    def _name(self, r: dict[str, Any]) -> str:
        s, d = r["source"], r["destination"]
        return (f"{r.get('flowLabel') or r['flowId']} ({s['host']}/{s.get('domainLabel') or s['domainId'][:8]}"
                f" → {d['host']}/{d.get('domainLabel') or d['domainId'][:8]})")

    def _stats(self, r: dict[str, Any], t: dict[str, Any]) -> None:
        s = t.get("stats") or {}
        units, now = s.get("units", 0), time.monotonic()
        rate = r.get("stats", {}).get("rate")
        if r.get("_units") is not None and now > r["_t"] and units >= r["_units"]:
            rate = round((units - r["_units"]) / (now - r["_t"]), 1)
        r["_units"], r["_t"] = units, now
        r["stats"] = {"units": units, "latency": s.get("latency"), "rate": rate, "idleMs": s.get("idleMs"),
                      "skipped": s.get("skipped"), "targetState": t.get("state"), "lastError": t.get("lastError")}

    # ------------------------------------------------------------------ inventory
    async def inventory(self) -> dict[str, Any]:
        hosts = await asyncio.gather(*(self._host(n) for n in self.pool.agents))
        return {"provider": self.cfg.provider, "hosts": hosts}

    async def _host(self, name: str) -> dict[str, Any]:
        agent = self.pool.agents[name]
        out: dict[str, Any] = {"name": name, "url": agent.url, "reachable": False, "domains": []}
        st, info = await self.pool.call(name, "GET", "/agent/v1/info", poll=True)
        if st != 200:
            out["error"] = "unreachable" if st is None else f"HTTP {st}"
            return out
        out.update(reachable=True, nodeId=info.get("nodeId"), agentVersion=info.get("agentVersion"),
                   defaultProvider=info.get("defaultProvider"))
        st, ifs = await self.pool.call(name, "GET", f"/agent/v1/interfaces?provider={self.cfg.provider}", poll=True)
        out["providerReady"] = st == 200 and any(i.get("remoteWrite") for i in ifs.get("interfaces", []))
        st, doms = await self.pool.call(name, "GET", "/agent/v1/domains", poll=True)
        if st != 200:
            out["error"] = f"domains: HTTP {st}"
            return out

        async def domain(d: dict[str, Any]) -> dict[str, Any]:
            st, body = await self.pool.call(name, "GET", f"/agent/v1/domains/{d['id']}/flows", poll=True)
            flows = body.get("flows", []) if st == 200 else []
            for f in flows:
                f["replicaOf"] = next((r["id"] for r in self.reps.values() if r["flowId"] == f["id"]
                                       and r["destination"]["host"] == name
                                       and r["destination"]["domainId"] == d["id"]), None)
                f["replications"] = sum(1 for r in self.reps.values() if r["flowId"] == f["id"]
                                        and r["source"]["host"] == name and r["source"]["domainId"] == d["id"])
            return {"id": d["id"], "label": d.get("label"), "path": d.get("path"), "source": d.get("source"),
                    "flowCount": d.get("flowCount", len(flows)), "flows": flows}

        out["domains"] = list(await asyncio.gather(*(domain(d) for d in doms.get("domains", []))))
        return out

    # ------------------------------------------------------------------ connect
    async def connect(self, req: dict[str, Any]) -> dict[str, Any]:
        src, sdom, flow_id = req["sourceHost"], req["sourceDomainId"], req["flowId"]
        dst, ddom = req["destHost"], req["destDomainId"]
        provider = req.get("provider") or self.cfg.provider
        for h in (src, dst):
            if h not in self.pool.agents:
                raise UserError(404, f"Unknown host '{h}'")
        if src == dst and sdom == ddom:
            raise UserError(400, "The destination domain is the source domain: pick another domain or host")
        for r in self.reps.values():
            if r["flowId"] == flow_id and r["destination"]["host"] == dst and r["destination"]["domainId"] == ddom:
                raise UserError(409, f"This flow is already replicated to that domain ({r['state']})")

        st, flow = await self.pool.call(src, "GET", f"/agent/v1/domains/{sdom}/flows/{flow_id}", step="check source flow")
        if st is None:
            raise UserError(502, f"Source agent {src} is unreachable")
        if st == 404:
            raise UserError(404, "Source flow or domain not found")
        if st != 200:
            raise UserError(502, f"Source agent {src} answered HTTP {st}")
        if not flow.get("replicable"):
            raise UserError(422, "This flow's format cannot be replicated (only video, audio and data)")
        if not flow.get("active"):
            raise UserError(409, "The source flow has no writer: start the media function on the source first")

        labels = {}
        for host, dom, what in ((src, sdom, "source"), (dst, ddom, "destination")):
            st, d = await self.pool.call(host, "GET", f"/agent/v1/domains/{dom}", step=f"check {what} domain")
            if st is None:
                raise UserError(502, f"{what.capitalize()} agent {host} is unreachable")
            if st != 200:
                raise UserError(404, f"{what.capitalize()} domain not found on {host}")
            labels[what] = d.get("label")

        now = now_iso()
        r: dict[str, Any] = {
            "id": str(uuid.uuid4()), "flowId": flow_id, "flowLabel": flow.get("label"),
            "mediaType": flow.get("mediaType"), "format": flow.get("format"), "provider": provider,
            "source": {"host": src, "domainId": sdom, "domainLabel": labels["source"]},
            "destination": {"host": dst, "domainId": ddom, "domainLabel": labels["destination"]},
            "desired": "CONNECTED", "state": CONNECTING, "detail": "creating target on the destination",
            "targetId": None, "initiatorId": None, "createdAt": now, "updatedAt": now, "connectedAt": None,
            "stats": {"units": 0, "latency": None, "rate": None},
        }
        self.reps[r["id"]] = r
        self._save()
        self.log.info(f"Connect {self._name(r)} over {provider}", r["id"])
        self._spawn(self._connect(r))
        return self.public(r)

    async def _create_target(self, r: dict[str, Any]) -> None:
        s, d, rid = r["source"], r["destination"], r["id"]
        if not r.get("flowDef"):
            _, r["flowDef"] = await self.pool.expect(
                s["host"], "GET", f"/agent/v1/domains/{s['domainId']}/flows/{r['flowId']}/definition", (200,),
                step="1 read source flow definition", rid=rid)
        body = {"domainId": d["domainId"], "flowDef": r["flowDef"],
                "flowOptions": {"urn:x-mxl:option:history_duration/v1.0": self.cfg.history_ns},
                "interface": {"provider": r["provider"]}, "label": f"replication {rid}"}
        _, t = await self.pool.expect(d["host"], "POST", "/agent/v1/targets", (201,), json=body,
                                      step="2 create target on destination", rid=rid)
        r["targetId"], r["targetInfo"] = t["id"], t["targetInfo"]
        d["interface"] = t.get("interface")

    async def _ensure_initiator(self, r: dict[str, Any]) -> str:
        s = r["source"]
        _, i = await self.pool.expect(
            s["host"], "POST", "/agent/v1/initiators", (200, 201), step="3 create or reuse initiator on source",
            rid=r["id"], json={"domainId": s["domainId"], "flowId": r["flowId"], "interface": {"provider": r["provider"]}})
        r["initiatorId"] = i["id"]
        return i["id"]

    async def _attach(self, r: dict[str, Any]) -> None:
        d = r["destination"]
        status, body = await self.pool.expect(
            r["source"]["host"], "POST", f"/agent/v1/initiators/{r['initiatorId']}/targets", (202, 409),
            step="4 attach destination to initiator", rid=r["id"],
            json={"targetInfo": r["targetInfo"], "targetRef": r["targetId"],
                  "label": f"{d['host']}/{d.get('domainLabel') or d['domainId'][:8]}"})
        if status == 409 and (body or {}).get("type") != "target-already-attached":
            raise StepError("4 attach destination to initiator", r["source"]["host"], status, body)

    async def _connect(self, r: dict[str, Any]) -> None:
        try:
            async with self.locks[self._key(r)]:
                if r["state"] == DISCONNECTING:
                    return
                await self._create_target(r)
                self._set(r, CONNECTING, "creating or reusing the initiator on the source")
                await self._ensure_initiator(r)
                await self._attach(r)
                self._save()
        except StepError as e:
            self._set(r, FAILED, str(e))
            self.log.info(f"Connect failed for {self._name(r)}: {e}", r["id"], level="error")
            async with self.locks[self._key(r)]:
                await self._teardown(r)
            r["targetId"] = r["initiatorId"] = None
            self._save()
            return
        await self._verify(r)

    async def _verify(self, r: dict[str, Any]) -> None:
        """Delivery is confirmed only on the destination: target ACTIVE with units rising."""
        self._set(r, VERIFYING, "attached; waiting for grains on the destination")
        d, deadline = r["destination"], time.monotonic() + self.cfg.delivery_timeout
        while time.monotonic() < deadline:
            if r["state"] != VERIFYING:
                return
            st, t = await self.pool.call(d["host"], "GET", f"/agent/v1/targets/{r['targetId']}",
                                         step="5 delivery check", rid=r["id"])
            if st == 200:
                self._stats(r, t)
                if t.get("state") == "ACTIVE" and r["stats"]["units"] > 0:
                    r["connectedAt"] = now_iso()
                    self._set(r, ACTIVE, "grains arriving on the destination")
                    self.log.info(f"Connected {self._name(r)}", r["id"])
                    self._save()
                    return
            await asyncio.sleep(1)
        if r["state"] == VERIFYING:
            self._set(r, NO_DATA, f"attached, but no grains arrived within {self.cfg.delivery_timeout:g} s: check the "
                                  "fabric path (same provider on both hosts; for EFA the security group's self rules)")
            self.log.info(f"No data for {self._name(r)}", r["id"], level="warning")
            self._save()

    async def retry(self, rid: str) -> dict[str, Any]:
        r = self.reps.get(rid)
        if not r:
            raise UserError(404, "No such replication")
        if r["state"] in BUSY:
            raise UserError(409, f"Replication is {r['state']}")
        self._set(r, CONNECTING, "retrying: removing the old objects")
        self.log.info(f"Retry {self._name(r)}", rid)

        async def run() -> None:
            async with self.locks[self._key(r)]:
                await self._teardown(r)
                r["targetId"] = r["initiatorId"] = r["flowDef"] = None
            await self._connect(r)

        self._spawn(run())
        return self.public(r)

    # ------------------------------------------------------------------ disconnect
    async def disconnect(self, rid: str) -> dict[str, Any]:
        r = self.reps.get(rid)
        if not r:
            raise UserError(404, "No such replication")
        if r["state"] != DISCONNECTING:
            r["desired"] = "DISCONNECTED"
            self._set(r, DISCONNECTING, "detaching and removing the target")
            self._save()
            self.log.info(f"Disconnect {self._name(r)}", rid)
            self._spawn(self._disconnect(r))
        return self.public(r)

    async def _disconnect(self, r: dict[str, Any]) -> None:
        async with self.locks[self._key(r)]:
            await self._teardown(r)
        self.reps.pop(r["id"], None)
        self._save()
        self.log.info(f"Disconnected {self._name(r)}", r["id"])

    async def _teardown(self, r: dict[str, Any]) -> None:
        """Source first, then the destination. Caller holds the flow's lock."""
        s, d, rid = r["source"], r["destination"], r["id"]
        iid, tid = r.get("initiatorId"), r.get("targetId")
        if iid and tid:
            st, body = await self.pool.call(s["host"], "DELETE", f"/agent/v1/initiators/{iid}/targets/{tid}",
                                            step="detach destination", rid=rid, timeout=8)
            if st is None and (body or {}).get("error") == "timeout":
                # Known agent limitation: detach can hang while a destination is unreachable.
                # Deleting the initiator always works; the loop re-creates it for the others.
                self.log.info("Detach did not answer: force-deleting the initiator; other destinations of this "
                              "flow will be re-attached", rid, level="warning")
                await self.pool.call(s["host"], "DELETE", f"/agent/v1/initiators/{iid}?force=true",
                                     step="force-delete initiator", rid=rid)
                for o in self.reps.values():
                    if o is not r and self._key(o) == self._key(r):
                        o["initiatorId"] = None
                iid = None
        if iid:
            st, i = await self.pool.call(s["host"], "GET", f"/agent/v1/initiators/{iid}",
                                         step="check initiator for other destinations", rid=rid)
            if st == 200 and not i.get("targets"):
                await self.pool.call(s["host"], "DELETE", f"/agent/v1/initiators/{iid}",
                                     step="delete initiator (no destination left)", rid=rid)
        if tid:
            st, _ = await self.pool.call(d["host"], "DELETE", f"/agent/v1/targets/{tid}",
                                         step="delete target on destination", rid=rid)
            if st not in (204, 404):
                self.log.info(f"Target {tid} on {d['host']} could not be deleted (agent unreachable?): "
                              "it disappears when that agent restarts", rid, level="warning")

    # ------------------------------------------------------------------ reconcile loop
    async def run(self) -> None:
        self.resume()
        while True:
            try:
                await self.reconcile_once()
            except Exception as e:  # keep the loop alive whatever happens
                self.log.info(f"Reconcile error: {e!r}", level="error")
            await asyncio.sleep(self.cfg.poll_interval)

    async def reconcile_once(self) -> None:
        live = [r for r in self.reps.values() if r.get("desired") == "CONNECTED" and r["state"] not in BUSY | {FAILED}]
        before = {r["id"]: r["state"] for r in live}
        await asyncio.gather(*(self._check_target(r) for r in live))
        groups: dict[tuple, list[dict[str, Any]]] = defaultdict(list)
        for r in live:
            groups[self._key(r)].append(r)
        await asyncio.gather(*(self._check_source(k, g) for k, g in groups.items()))
        for r in live:
            if r["state"] != before.get(r["id"]) and r["id"] in self.reps:
                level = "info" if r["state"] == ACTIVE else "warning"
                self.log.info(f"{self._name(r)}: {before.get(r['id'])} → {r['state']} ({r.get('detail')})",
                              r["id"], level=level)

    async def _check_target(self, r: dict[str, Any]) -> None:
        if self.locks[self._key(r)].locked():
            return
        d = r["destination"]
        if not r.get("targetId"):
            await self._recover_target(r, "no target recorded")
            return
        st, t = await self.pool.call(d["host"], "GET", f"/agent/v1/targets/{r['targetId']}", poll=True, rid=r["id"])
        if st is None:
            self._set(r, UNKNOWN, f"destination agent {d['host']} unreachable")
            return
        if st == 404:
            await self._recover_target(r, "target gone on the destination (agent restarted?)")
            return
        if st != 200:
            return
        self._stats(r, t)
        state = t.get("state")
        if state == "FAILED":
            await self._recover_target(r, f"target failed: {t.get('lastError')}")
        elif state == "ACTIVE":
            r["connectedAt"] = r.get("connectedAt") or now_iso()
            self._set(r, ACTIVE, "grains arriving on the destination")
        elif state == "DEGRADED":
            self._set(r, DEGRADED, "no grains for more than 2 s: source stopped writing or the path broke")
        elif state == "READY":
            self._set(r, NO_DATA, "target ready, no grains received yet")

    async def _check_source(self, key: tuple, group: list[dict[str, Any]]) -> None:
        if self.locks[key].locked():
            return
        src = key[0]
        iid = next((r["initiatorId"] for r in group if r.get("initiatorId")), None)
        if iid is None:
            await self._recover_initiator(key, group, "no initiator recorded")
            return
        st, i = await self.pool.call(src, "GET", f"/agent/v1/initiators/{iid}", poll=True)
        if st is None:
            for r in group:
                self._set(r, UNKNOWN, f"source agent {src} unreachable")
            return
        if st == 404:
            await self._recover_initiator(key, group, "initiator gone on the source (agent restarted?)")
            return
        if st != 200:
            return
        attached = {a["targetRef"]: a for a in i.get("targets", [])}
        for r in group:
            r["initiatorId"] = iid
            a = attached.get(r.get("targetId"))
            r["attachState"] = a["state"] if a else None
            if r.get("targetId") and (a is None or a["state"] == "FAILED"):
                await self._reattach(r, a)

    async def _recover_target(self, r: dict[str, Any], why: str) -> None:
        async with self.locks[self._key(r)]:
            self._set(r, RECOVERING, why)
            self.log.info(f"Repair {self._name(r)}: {why}", r["id"], level="warning")
            s, d, old = r["source"], r["destination"], r.get("targetId")
            try:
                if old:
                    if r.get("initiatorId"):
                        await self.pool.call(s["host"], "DELETE", f"/agent/v1/initiators/{r['initiatorId']}/targets/{old}",
                                             step="detach lost target", rid=r["id"], timeout=8)
                    await self.pool.call(d["host"], "DELETE", f"/agent/v1/targets/{old}", step="remove old target", rid=r["id"])
                await self._create_target(r)
                if not r.get("initiatorId"):
                    await self._ensure_initiator(r)
                await self._attach(r)
                self._set(r, NO_DATA, "re-attached; waiting for grains")
            except StepError as e:
                self._set(r, DEGRADED, f"repair failed, retrying: {e}")
            self._save()

    async def _recover_initiator(self, key: tuple, group: list[dict[str, Any]], why: str) -> None:
        async with self.locks[key]:
            self.log.info(f"Repair initiator for {self._name(group[0])}: {why}", group[0]["id"], level="warning")
            try:
                iid = await self._ensure_initiator(group[0])
                for r in group:
                    r["initiatorId"] = iid
                    if r.get("targetId") and r.get("targetInfo"):
                        await self._attach(r)
                        self._set(r, NO_DATA, "re-attached to a new initiator; waiting for grains")
            except StepError as e:
                for r in group:
                    self._set(r, DEGRADED, f"repair failed, retrying: {e}")
            self._save()

    async def _reattach(self, r: dict[str, Any], attachment: dict[str, Any] | None) -> None:
        async with self.locks[self._key(r)]:
            why = "attachment failed" if attachment else "destination not attached on the source"
            self.log.info(f"Repair {self._name(r)}: {why}", r["id"], level="warning")
            try:
                if attachment:
                    await self.pool.call(r["source"]["host"], "DELETE",
                                         f"/agent/v1/initiators/{r['initiatorId']}/targets/{r['targetId']}",
                                         step="detach failed attachment", rid=r["id"], timeout=8)
                await self._attach(r)
                self._set(r, NO_DATA, "re-attached; waiting for grains")
            except StepError as e:
                self._set(r, DEGRADED, f"repair failed, retrying: {e}")
