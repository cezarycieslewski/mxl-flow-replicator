#!/usr/bin/env python3
"""Generates the Postman collection and environments for the MXL Flow Replicator Agent API.

    python3 postman/generate.py

Writes postman/mxl-flow-replicator.postman_collection.json and two environments
(AWS/efa, on-premises/verbs), each with three agents: A is the
source host, B and C are destination hosts.
"""
import json
import uuid
from pathlib import Path

HERE = Path(__file__).parent
NS = uuid.UUID("6f1d2c3a-4b5e-4f60-9a71-8b9c0d1e2f30")


def uid(name: str) -> str:
    return str(uuid.uuid5(NS, name))


def script(lines):
    return [l for l in "\n".join(lines).split("\n")]


def req(name, method, base, path, body=None, tests=None, pre=None, desc="", query=None):
    url_raw = "{{" + base + "}}" + path
    item = {
        "name": name,
        "request": {
            "method": method,
            "header": [{"key": "Content-Type", "value": "application/json"}] if body is not None else [],
            "url": {
                "raw": url_raw + (("?" + "&".join(f"{k}={v}" for k, v in query)) if query else ""),
                "host": ["{{" + base + "}}"],
                "path": [p for p in path.strip("/").split("/") if p],
            },
            "description": desc,
        },
        "event": [],
    }
    if query:
        item["request"]["url"]["query"] = [{"key": k, "value": v} for k, v in query]
    if body is not None:
        item["request"]["body"] = {
            "mode": "raw",
            "raw": body if isinstance(body, str) else json.dumps(body, indent=2),
            "options": {"raw": {"language": "json"}},
        }
    if pre:
        item["event"].append({"listen": "prerequest", "script": {"type": "text/javascript", "exec": script(pre)}})
    if tests:
        item["event"].append({"listen": "test", "script": {"type": "text/javascript", "exec": script(tests)}})
    return item


def status(*codes):
    codes_js = ", ".join(str(c) for c in codes)
    return [f"pm.test('status is {' or '.join(map(str, codes))}', () => pm.expect(pm.response.code).to.be.oneOf([{codes_js}]));"]


def folder(name, desc, items):
    return {"name": name, "description": desc, "item": items}


WAIT = lambda ms: [f"// Give the data path time to move some grains.", f"setTimeout(() => {{}}, {ms});"]

AGENTS = (("A", "agentA"), ("B", "agentB"), ("C", "agentC"))

# --------------------------------------------------------------------------------------------
health = folder(
    "0. Agent health",
    "Liveness and identity of the three agents. `/healthz` and `/metrics` are not protected by the API token.",
    [item for (n, base) in AGENTS for item in (
        req(f"{n} · Health", "GET", base, "/healthz", tests=status(200) + [
            "pm.test('status ok', () => pm.expect(pm.response.json().status).to.eql('ok'));"]),
        req(f"{n} · Info", "GET", base, "/agent/v1/info", tests=status(200) + [
            "const j = pm.response.json();",
            "pm.test('MXL loaded', () => pm.expect(j.mxlVersion).to.be.a('string'));",
            f"console.log('{n}: node', j.nodeId, 'default provider', j.defaultProvider, 'MXL', j.mxlVersion);"]),
    )],
)

discovery = folder(
    "1. Discovery",
    "What the controller reads before replicating: fabric interfaces on every host, the MXL domain to use on each agent "
    "(`domainA`, `domainB`, `domainC`: the one named by `domainSelectA/B/C`, or the first), and the source flow on A.\n\n"
    "**Source flow:** set `sourceFlowId` in the environment to replicate a specific flow. Left empty, 1.7 picks the first flow "
    "on A that is `active` (a media function is writing it) and `replicable` (video, audio or data). Saves `flowId` and `flowDef`.",
    [
        *[req(f"1.{i + 1} {n} · Fabric interfaces ({{{{provider}}}})", "GET", base, "/agent/v1/interfaces",
              query=[("provider", "{{provider}}")], tests=status(200) + [
                  "const j = pm.response.json();",
                  "const p = pm.variables.get('provider');",
                  f"pm.test('{n} has a Remote Write interface for ' + p, () => pm.expect(j.interfaces.some(i => i.remoteWrite)).to.eql(true));",
                  f"if (p === 'efa' || p === 'verbs') pm.test('{n} interface is RDMA', () => pm.expect(j.interfaces.some(i => i.rdma)).to.eql(true));",
                  "console.log(j.interfaces.map(i => `${i.provider} ${i.node} rdma=${i.rdma}`).join('\\n'));"],
              desc="`efa` on AWS, `verbs` on premises; every host of one replication must offer the same provider.")
          for i, (n, base) in enumerate(AGENTS)],
        *[req(f"1.{i + 4} {n} · List domains", "GET", base, "/agent/v1/domains", tests=status(200) + [
              "const d = pm.response.json().domains;",
              f"pm.test('{n} serves a domain', () => pm.expect(d.length).to.be.above(0));",
              "console.log(d.map(x => `${x.label} ${x.path} ${x.flowCount} flows ${x.source} ${x.id}`).join('\\n'));",
              f"const want = (pm.variables.get('domainSelect{n}') || '').trim();",
              "const pick = want ? d.find(x => x.id === want || x.label === want || x.path === want || x.path.endsWith('/' + want)) : d[0];",
              f"pm.test('{n} domain ' + (want || '(first)') + ' found', () => pm.expect(pick, 'no domain matches ' + want).to.be.an('object'));",
              f"if (pick) {{ pm.collectionVariables.set('domain{n}', pick.id); console.log('domain{n} =', pick.label, pick.path, pick.id); }}"],
              desc="Lists every MXL domain the agent serves: configured ones and those discovered under `/dev/shm` (`source`), each with its `flowCount`. "
                   f"Set `domainSelect{n}` in the environment (label, path, directory name such as `mxl2`, or id) to use a domain other than the first.")
          for i, (n, base) in enumerate(AGENTS)],
        req("1.7 A · Pick the source flow", "GET", "agentA", "/agent/v1/domains/{{domainA}}/flows", tests=status(200) + [
            "const flows = pm.response.json().flows;",
            "const wanted = pm.variables.get('sourceFlowId');",
            "const f = wanted ? flows.find(x => x.id === wanted) : flows.find(x => x.active && x.replicable);",
            "pm.test(wanted ? 'sourceFlowId exists on A' : 'A has an active, replicable flow', () => pm.expect(f, 'no such flow on A').to.be.an('object'));",
            "if (f) { pm.collectionVariables.set('flowId', f.id); console.log('source flow', f.id, f.label, f.mediaType); }",
            "console.log(flows.map(x => `${x.id} ${x.label} active=${x.active} replicable=${x.replicable}`).join('\\n'));"],
            desc="Lists every flow in domain A and chooses the source flow (see the folder description)."),
        req("1.8 A · Get source flow", "GET", "agentA", "/agent/v1/domains/{{domainA}}/flows/{{flowId}}", tests=status(200) + [
            "const j = pm.response.json();",
            "pm.test('replicable format', () => pm.expect(j.replicable).to.eql(true));",
            "pm.test('has a writer', () => pm.expect(j.active).to.eql(true));"],
            desc="Ring geometry, head index and the current TAI index. `headIndex` close to `currentIndex` means the source is live."),
        req("1.9 A · Get source flow definition", "GET", "agentA", "/agent/v1/domains/{{domainA}}/flows/{{flowId}}/definition", tests=status(200) + [
            "pm.collectionVariables.set('flowDef', JSON.stringify(pm.response.json()));",
            "pm.test('definition has the flow id', () => pm.expect(pm.response.json().id).to.eql(pm.collectionVariables.get('flowId')));"],
            desc="The exact `flow_def.json`. Every replica uses it unchanged: MXL Fabrics does not check media formats."),
    ],
)


def replicate(n, num):
    base, dom, tid, tinfo = f"agent{n}", f"domain{n}", f"targetId{n}", f"targetInfo{n}"
    first = n == "B"
    return folder(
        f"{num}. Replicate A → {n}" + ("" if first else " (fan-out: same initiator)"),
        (f"Copies the source flow from A into {n}'s domain. The destination is prepared first, because only target set-up produces the `targetInfo` the source needs.\n\n"
         f"1. Create the target (replica flow + Fabrics target) on {n} → `targetInfo`\n"
         "2. Create the initiator for the flow on A, or reuse it (200)\n"
         f"3. Attach {n}'s `targetInfo` to A's initiator\n"
         f"4. Verify on {n} that grains arrive\n\n"
         + ("" if first else "A second destination needs no second read of the source: the same initiator writes every grain to every attached target. "
            "This folder also runs on its own (after folders 0 and 1) to test A → C alone.\n\n")
         + f"Saves `{tid}`, `{tinfo}`, `initiatorId`."),
        [
            req(f"{num}.1 {n} · Create target (replica)", "POST", base, "/agent/v1/targets",
                body='{\n  "domainId": "{{' + dom + '}}",\n  "flowDef": {{flowDef}},\n  "flowOptions": { "urn:x-mxl:option:history_duration/v1.0": 200000000 },\n  "interface": { "provider": "{{provider}}" },\n  "label": "replica on ' + n + '"\n}',
                tests=status(201) + [
                    "const j = pm.response.json();",
                    f"pm.collectionVariables.set('{tid}', j.id);",
                    f"pm.collectionVariables.set('{tinfo}', JSON.stringify(j.targetInfo));",
                    "pm.test('target ready', () => pm.expect(j.state).to.be.oneOf(['READY', 'ACTIVE']));",
                    "pm.test('target info present', () => pm.expect(j.targetInfo.length).to.be.above(10));",
                    f"console.log('{n} target', j.id, 'on', j.interface.provider, j.interface.node || '', j.interface.service || '');"],
                desc=f"Creates the replica flow in {n}'s domain with the source definition (same flow id), wraps its writer in a Fabrics target and returns `targetInfo`. "
                     "A 409 `destination-flow-has-writer` means a replica of this flow already exists there: run the teardown folder first."),
            req(f"{num}.2 A · Create or reuse initiator", "POST", "agentA", "/agent/v1/initiators",
                body={"domainId": "{{domainA}}", "flowId": "{{flowId}}", "interface": {"provider": "{{provider}}"}},
                tests=status(200, 201) + [
                    "const j = pm.response.json();",
                    "pm.collectionVariables.set('initiatorId', j.id);",
                    ("console.log(pm.response.code === 201 ? 'initiator created' : 'existing initiator reused');" if first else
                     "console.log(pm.response.code === 200 ? 'fan-out: existing initiator reused' : 'initiator created (A to C run on its own)');")],
                desc="Idempotent per (flow, provider, node): the first call creates the initiator (201), later calls return the same one (200)."),
            req(f"{num}.3 A · Attach {n}", "POST", "agentA", "/agent/v1/initiators/{{initiatorId}}/targets",
                body='{\n  "targetInfo": {{' + tinfo + '}},\n  "targetRef": "{{' + tid + '}}",\n  "label": "node-' + n.lower() + '"\n}',
                tests=status(202) + [
                    "pm.test('attaching', () => pm.expect(pm.response.json().state).to.be.oneOf(['ATTACHING', 'ATTACHED']));"],
                desc=f"Relays {n}'s `targetInfo` to A. `targetRef` is the controller's handle for this destination; the remote target id keeps it unique."),
            req(f"{num}.4 A · Get initiator", "GET", "agentA", "/agent/v1/initiators/{{initiatorId}}", pre=WAIT(1500), tests=status(200) + [
                "const j = pm.response.json();",
                "pm.test('initiator active', () => pm.expect(j.state).to.eql('ACTIVE'));",
                f"const t = j.targets.find(x => x.targetRef === pm.collectionVariables.get('{tid}'));",
                f"pm.test('{n} attached', () => pm.expect(t && t.state).to.eql('ATTACHED'));",
                "console.log('attachments:', j.targets.map(x => `${x.label} ${x.state}`).join(', '));"],
                desc="Attachment state says the initiator is writing to the target; it is not proof of delivery. The next request is."),
            req(f"{num}.5 {n} · Delivery check", "GET", base, "/agent/v1/targets/{{" + tid + "}}", pre=WAIT(1000), tests=status(200) + [
                "const j = pm.response.json();",
                "pm.test('target ACTIVE', () => pm.expect(j.state).to.eql('ACTIVE'));",
                f"pm.test('grains committed on {n}', () => pm.expect(j.stats.units).to.be.above(0));",
                "pm.test('latency at most 2 grains', () => pm.expect(j.stats.latency).to.be.at.most(2));",
                f"console.log(`{n} committed ${{j.stats.units}} units, latency ${{j.stats.latency}}`);"],
                desc="The authoritative delivery check: committed units and latency (current TAI index minus last committed index) on the destination."),
            req(f"{num}.6 {n} · Get replica flow", "GET", base, "/agent/v1/domains/{{" + dom + "}}/flows/{{flowId}}", tests=status(200) + [
                "const j = pm.response.json();",
                "pm.test('replica has a writer', () => pm.expect(j.active).to.eql(true));",
                "pm.test('replica head near now', () => pm.expect(j.currentIndex - j.headIndex).to.be.at.most(3));"],
                desc=f"The replica is an ordinary MXL flow in {n}'s domain with the source flow id: media functions on {n} open it like a local flow."),
        ],
    )


rep_b = replicate("B", 2)
rep_c = replicate("C", 3)

monitor = folder(
    "4. Monitor",
    "Read-only views a controller polls. For push updates use `GET /agent/v1/events`, a Server-Sent Events stream (folder 7).",
    [
        req("A · List initiators", "GET", "agentA", "/agent/v1/initiators", tests=status(200)),
        req("A · List attachments", "GET", "agentA", "/agent/v1/initiators/{{initiatorId}}/targets", tests=status(200) + [
            "console.log(pm.response.json().targets.map(x => `${x.label} ${x.state}`).join(', '));"]),
        req("B · List targets", "GET", "agentB", "/agent/v1/targets", tests=status(200)),
        req("C · List targets", "GET", "agentC", "/agent/v1/targets", tests=status(200)),
        req("A · Metrics", "GET", "agentA", "/metrics", tests=status(200)),
        req("B · Metrics", "GET", "agentB", "/metrics", tests=status(200)),
        req("C · Metrics", "GET", "agentC", "/metrics", tests=status(200)),
    ],
)

GONE_OK = status(204, 404)
teardown = folder(
    "5. Teardown",
    "Source first, then receivers: detach each destination, delete the initiator, then delete the targets. "
    "A 404 counts as success, so this folder also cleans up after a run that covered only B or only C.",
    [
        req("5.1 A · Detach C", "DELETE", "agentA", "/agent/v1/initiators/{{initiatorId}}/targets/{{targetIdC}}", tests=GONE_OK),
        req("5.2 A · Detach B", "DELETE", "agentA", "/agent/v1/initiators/{{initiatorId}}/targets/{{targetIdB}}", tests=GONE_OK),
        req("5.3 A · Delete initiator", "DELETE", "agentA", "/agent/v1/initiators/{{initiatorId}}", tests=GONE_OK,
            desc="Refused with 409 while targets are attached, unless `?force=true`."),
        req("5.4 B · Delete target", "DELETE", "agentB", "/agent/v1/targets/{{targetIdB}}", tests=GONE_OK),
        req("5.5 C · Delete target", "DELETE", "agentC", "/agent/v1/targets/{{targetIdC}}", tests=GONE_OK),
    ],
)

errors = folder(
    "6. Error cases",
    "Each returns RFC 9457 problem details: `{type, title, status, detail, mxlStatus?}`. Nothing is created.",
    [
        req("B · Event flow is refused (422)", "POST", "agentB", "/agent/v1/targets",
            body={"domainId": "{{domainB}}", "flowDef": {"id": "11111111-2222-3333-4444-555555555555", "format": "urn:x-nmos:format:event", "label": "events"}},
            tests=status(422) + ["pm.test('unsupported-format', () => pm.expect(pm.response.json().type).to.eql('unsupported-format'));"]),
        req("A · Unknown flow (404)", "POST", "agentA", "/agent/v1/initiators",
            body={"domainId": "{{domainA}}", "flowId": "00000000-0000-0000-0000-000000000000"},
            tests=status(404) + ["pm.test('flow-not-found', () => pm.expect(pm.response.json().type).to.eql('flow-not-found'));"]),
        req("C · Unknown domain (404)", "GET", "agentC", "/agent/v1/domains/00000000-0000-0000-0000-000000000000/flows",
            tests=status(404) + ["pm.test('domain-not-found', () => pm.expect(pm.response.json().type).to.eql('domain-not-found'));"]),
        req("B · Invalid flow definition (400)", "POST", "agentB", "/agent/v1/targets",
            body={"domainId": "{{domainB}}", "flowDef": {"label": "no id"}},
            tests=status(400) + ["pm.test('invalid-flow-definition', () => pm.expect(pm.response.json().type).to.eql('invalid-flow-definition'));"]),
        req("A · Unknown initiator (404)", "GET", "agentA", "/agent/v1/initiators/00000000-0000-0000-0000-000000000000",
            tests=status(404)),
    ],
)

extras = folder(
    "7. More scenarios",
    "Not part of the run order. Run individually after adjusting variables.",
    [
        req("C · Create target on a fixed RDMA port (verbs, on premises)", "POST", "agentC", "/agent/v1/targets",
            body='{\n  "domainId": "{{domainC}}",\n  "flowDef": {{flowDef}},\n  "interface": { "provider": "verbs", "node": "10.130.40.31", "service": "23550" }\n}',
            desc="On-premises hosts with several RoCE/InfiniBand ports: bind the target to one RDMA NIC's IP and a chosen port. Save the response's `id` and `targetInfo` into `targetIdC` / `targetInfoC` to attach it with 3.3."),
        req("A · Create initiator on a fixed RDMA port (verbs, on premises)", "POST", "agentA", "/agent/v1/initiators",
            body={"domainId": "{{domainA}}", "flowId": "{{flowId}}", "interface": {"provider": "verbs", "node": "10.130.40.12"}}),
        req("A · Event stream (SSE)", "GET", "agentA", "/agent/v1/events",
            desc="Long-lived stream. Each event: `{kind, objectId, state, detail, nodeId, timestamp}`. It never ends: open it on its own, not in the Collection Runner."),
        req("A · Force-delete initiator with targets", "DELETE", "agentA", "/agent/v1/initiators/{{initiatorId}}", query=[("force", "true")]),
    ],
)

VARS = ["agentA", "agentB", "agentC", "provider", "apiToken", "sourceFlowId", "domainSelectA", "domainSelectB", "domainSelectC"]
collection = {
    "info": {
        "_postman_id": uid("collection"),
        "name": "MXL Flow Replicator — Agent API (3 hosts)",
        "description": (
            "Plays the **controller** against three MXL Flow Replicator agents: **A** is the source host, **B** and **C** are destination hosts. "
            "A's flow is copied to B, then to C through the same initiator (fan-out).\n\n"
            "Run folders 0 → 5 in order with the Collection Runner: health, discovery, A → B, A → C, monitor, teardown. "
            "For one destination only, run 0, 1, then 2 (or 3), then 5.\n\n"
            "**Before running:** a media function on A must be writing the flow to replicate. Set `sourceFlowId` to choose it, or leave it empty to use the first active flow on A.\n\n"
            "Environment variables: `agentA`, `agentB`, `agentC` (base URLs), `provider` (`efa` on AWS, `verbs` on premises), "
            "`sourceFlowId` (optional), `domainSelectA/B/C` (optional: which domain to use on each host, by label, path, directory name or id), `apiToken` (only when agents run with `AGENT_API_TOKEN`). Everything else is filled in by the test scripts."
        ),
        "schema": "https://schema.getpostman.com/json/collection/v2.1.0/collection.json",
    },
    "auth": {"type": "bearer", "bearer": [{"key": "token", "value": "{{apiToken}}", "type": "string"}]},
    "variable": [{"key": k, "value": v} for k, v in [
        ("agentA", "http://host-a:8080"), ("agentB", "http://host-b:8080"), ("agentC", "http://host-c:8080"),
        ("provider", "verbs"), ("apiToken", ""), ("sourceFlowId", ""),
        ("domainSelectA", ""), ("domainSelectB", ""), ("domainSelectC", ""),
        ("domainA", ""), ("domainB", ""), ("domainC", ""), ("flowId", ""), ("flowDef", "{}"), ("initiatorId", ""),
        ("targetIdB", ""), ("targetInfoB", "\"\""), ("targetIdC", ""), ("targetInfoC", "\"\""),
    ]],
    "item": [health, discovery, rep_b, rep_c, monitor, teardown, errors, extras],
}


def env(name, a, b, c, provider):
    vals = {"agentA": a, "agentB": b, "agentC": c, "provider": provider, "apiToken": "", "sourceFlowId": "",
            "domainSelectA": "", "domainSelectB": "", "domainSelectC": ""}
    return {
        "id": uid("env-" + name),
        "name": name,
        "values": [{"key": k, "value": vals[k], "enabled": True} for k in VARS],
        "_postman_variable_scope": "environment",
    }


def write(fname, obj):
    (HERE / fname).write_text(json.dumps(obj, indent=2) + "\n")


write("mxl-flow-replicator.postman_collection.json", collection)
write("aws-efa.postman_environment.json",
      env("MXL replicator · AWS, 3 hosts (efa, edit URLs)", "http://host-a-public-ip:8080", "http://host-b-public-ip:8080", "http://host-c-public-ip:8080", "efa"))
write("on-prem-verbs.postman_environment.json",
      env("MXL replicator · on premises, 3 hosts (verbs, edit URLs)", "http://host-a.example:8080", "http://host-b.example:8080", "http://host-c.example:8080", "verbs"))
print("written")
