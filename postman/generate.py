#!/usr/bin/env python3
"""Generates the Postman collection and environments for the MXL Flow Replicator Agent API.

    python3 postman/generate.py

Writes postman/mxl-flow-replicator.postman_collection.json and two environments.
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

# --------------------------------------------------------------------------------------------
health = folder(
    "0. Agent health",
    "Liveness, identity and Prometheus metrics of both agents. Not protected by the API token.",
    [
        req("A · Health", "GET", "agentA", "/healthz", tests=status(200) + [
            "pm.test('status ok', () => pm.expect(pm.response.json().status).to.eql('ok'));"]),
        req("A · Info", "GET", "agentA", "/agent/v1/info", tests=status(200) + [
            "const j = pm.response.json();",
            "pm.test('MXL loaded', () => pm.expect(j.mxlVersion).to.be.a('string'));",
            "if (!j.testSourcesEnabled) console.warn('Agent A has AGENT_ENABLE_TEST_SOURCES=false: folder 2 will fail; create the source flow with a real media function instead.');"]),
        req("B · Health", "GET", "agentB", "/healthz", tests=status(200)),
        req("B · Info", "GET", "agentB", "/agent/v1/info", tests=status(200)),
    ],
)

discovery = folder(
    "1. Discovery",
    "What a controller reads from each node: fabric interfaces, MXL domains and the flows in them.\n\nSaves `domainA` and `domainB` (first domain of each agent) for the next folders.",
    [
        req("A · List fabric interfaces", "GET", "agentA", "/agent/v1/interfaces", tests=status(200) + [
            "const j = pm.response.json();",
            "pm.test('has interfaces', () => pm.expect(j.interfaces.length).to.be.above(0));",
            "const p = pm.variables.get('provider');",
            "if (p === 'efa' || p === 'verbs') pm.test('A has an RDMA interface for ' + p, () => pm.expect(j.interfaces.some(i => i.rdma && i.provider === p)).to.eql(true));",
            "console.log(j.interfaces.map(i => `${i.provider} ${i.node} rdma=${i.rdma}`).join('\\n'));"],
            desc="`mxlFabricsGetInterfaces`: provider, node address, `rdma` and capabilities. Production hosts need an RDMA interface: `efa` on AWS, `verbs` on premises. Filter with `?provider=verbs&node=10.0.0.1`."),
        req("B · List fabric interfaces ({{provider}})", "GET", "agentB", "/agent/v1/interfaces", query=[("provider", "{{provider}}")], tests=status(200) + [
            "const j = pm.response.json();",
            "pm.test('B has an interface for {{provider}}', () => pm.expect(j.interfaces.length).to.be.above(0));"]),
        req("A · List domains", "GET", "agentA", "/agent/v1/domains", tests=status(200) + [
            "const d = pm.response.json().domains;",
            "pm.test('one or more domains', () => pm.expect(d.length).to.be.above(0));",
            "pm.collectionVariables.set('domainA', d[0].id);"]),
        req("B · List domains", "GET", "agentB", "/agent/v1/domains", tests=status(200) + [
            "const d = pm.response.json().domains;",
            "pm.collectionVariables.set('domainB', d[0].id);"]),
        req("A · Get domain", "GET", "agentA", "/agent/v1/domains/{{domainA}}", tests=status(200) + [
            "pm.test('domain on tmpfs', () => pm.expect(pm.response.json().isTmpfs).to.eql(true));"]),
        req("A · List flows in domain", "GET", "agentA", "/agent/v1/domains/{{domainA}}/flows", tests=status(200)),
    ],
)

test_source = folder(
    "2. Test source on A (optional)",
    "Writes a synthetic 1080p50 v210 video flow into domain A, so there is something to replicate. "
    "Needs `AGENT_ENABLE_TEST_SOURCES=true` on agent A. Skip this folder and set `flowId` by hand to replicate a real flow.\n\n"
    "Saves `testSourceId` and `flowId`.",
    [
        req("A · Create video test source", "POST", "agentA", "/agent/v1/test-sources",
            body={"domainId": "{{domainA}}", "kind": "video", "label": "CAM1 test", "grainRate": {"numerator": 50, "denominator": 1}},
            tests=status(201) + [
                "const j = pm.response.json();",
                "pm.collectionVariables.set('testSourceId', j.id);",
                "pm.collectionVariables.set('flowId', j.flowId);",
                "pm.test('writing', () => pm.expect(j.state).to.eql('ACTIVE'));"],
            desc="`kind`: `video` (1080p v210), `audio` (float32, `channelCount`) or `data` (video/smpte291). Or pass a full `flowDef`."),
        req("A · Get test source", "GET", "agentA", "/agent/v1/test-sources/{{testSourceId}}",
            pre=WAIT(1000), tests=status(200) + [
                "pm.test('grains written', () => pm.expect(pm.response.json().stats.units).to.be.above(0));"]),
    ],
)

replicate = folder(
    "3. Replicate flow A → B (controller workflow)",
    "The six steps from the specification, in order. The destination is prepared first, because only target setup produces the `TargetInfo` the source needs.\n\n"
    "1. Read the source flow definition on A\n2. Create the target (replica flow + Fabrics target) on B → `targetInfo`\n"
    "3. Create (or reuse) the initiator for the flow on A\n4. Attach B's `targetInfo` to A's initiator\n5. Verify on B that grains arrive\n\n"
    "Run the whole folder with the Collection Runner. Saves `flowDef`, `targetId`, `targetInfoJson`, `initiatorId`.",
    [
        req("3.1 A · Get source flow", "GET", "agentA", "/agent/v1/domains/{{domainA}}/flows/{{flowId}}", tests=status(200) + [
            "const j = pm.response.json();",
            "pm.test('replicable format', () => pm.expect(j.replicable).to.eql(true));",
            "pm.test('has a writer', () => pm.expect(j.active).to.eql(true));"],
            desc="Ring geometry, head index and the current TAI index. `headIndex` close to `currentIndex` means the source is live."),
        req("3.2 A · Get source flow definition", "GET", "agentA", "/agent/v1/domains/{{domainA}}/flows/{{flowId}}/definition", tests=status(200) + [
            "pm.collectionVariables.set('flowDef', JSON.stringify(pm.response.json()));",
            "pm.test('definition has the flow id', () => pm.expect(pm.response.json().id).to.eql(pm.collectionVariables.get('flowId')));"],
            desc="The exact `flow_def.json`. The replica must use it unchanged: MXL Fabrics does not check media formats."),
        req("3.3 B · Create target (replica)", "POST", "agentB", "/agent/v1/targets",
            body='{\n  "domainId": "{{domainB}}",\n  "flowDef": {{flowDef}},\n  "flowOptions": { "urn:x-mxl:option:history_duration/v1.0": 200000000 },\n  "interface": { "provider": "{{provider}}" },\n  "label": "replication CAM1 A to B"\n}',
            tests=status(201) + [
                "const j = pm.response.json();",
                "pm.collectionVariables.set('targetId', j.id);",
                "pm.collectionVariables.set('targetInfoJson', JSON.stringify(j.targetInfo));",
                "pm.test('target ready', () => pm.expect(j.state).to.be.oneOf(['READY', 'ACTIVE']));",
                "pm.test('target info present', () => pm.expect(j.targetInfo.length).to.be.above(10));",
                "console.log('target listens on', j.interface.provider, j.interface.node, j.interface.service);"],
            desc="Creates the replica flow in domain B with the source definition (same flow id), wraps its writer in a Fabrics target and returns `targetInfo`. "
                 "`interface.node` / `interface.service` are optional: by default the agent uses `FABRICS_NODE` and a port from `FABRICS_TARGET_PORTS`."),
        req("3.4 A · Create initiator", "POST", "agentA", "/agent/v1/initiators",
            body={"domainId": "{{domainA}}", "flowId": "{{flowId}}", "interface": {"provider": "{{provider}}"}},
            tests=status(200, 201) + [
                "const j = pm.response.json();",
                "pm.collectionVariables.set('initiatorId', j.id);",
                "pm.test('201 = new, 200 = existing initiator reused', () => true);"],
            desc="Idempotent per (flow, provider, node): a second call returns the same initiator with 200, which is how fan-out to more destinations works."),
        req("3.5 A · Attach target to initiator", "POST", "agentA", "/agent/v1/initiators/{{initiatorId}}/targets",
            body='{\n  "targetInfo": {{targetInfoJson}},\n  "targetRef": "{{targetId}}",\n  "label": "node-b"\n}',
            tests=status(202) + [
                "pm.test('attaching', () => pm.expect(pm.response.json().state).to.be.oneOf(['ATTACHING', 'ATTACHED']));"],
            desc="Relays B's `targetInfo` to A (`mxlFabricsInitiatorAddTarget`). `targetRef` is the controller's handle for this destination; using the remote target id keeps it unique."),
        req("3.6 A · Get initiator", "GET", "agentA", "/agent/v1/initiators/{{initiatorId}}", pre=WAIT(1500), tests=status(200) + [
            "const j = pm.response.json();",
            "pm.test('initiator active', () => pm.expect(j.state).to.eql('ACTIVE'));",
            "pm.test('target attached', () => pm.expect(j.targets.map(t => t.state)).to.include('ATTACHED'));",
            "pm.test('grains sent', () => pm.expect(j.stats.units).to.be.above(0));"]),
        req("3.7 B · Get target (delivery check)", "GET", "agentB", "/agent/v1/targets/{{targetId}}", pre=WAIT(1000), tests=status(200) + [
            "const j = pm.response.json();",
            "pm.test('target ACTIVE', () => pm.expect(j.state).to.eql('ACTIVE'));",
            "pm.test('grains committed on B', () => pm.expect(j.stats.units).to.be.above(0));",
            "pm.test('latency at most 2 grains', () => pm.expect(j.stats.latency).to.be.at.most(2));",
            "console.log(`B committed ${j.stats.units} grains, latency ${j.stats.latency}`);"],
            desc="The authoritative delivery check: the destination's committed grain counter and latency (current TAI index minus last committed index)."),
        req("3.8 B · Get replica flow", "GET", "agentB", "/agent/v1/domains/{{domainB}}/flows/{{flowId}}", tests=status(200) + [
            "const j = pm.response.json();",
            "pm.test('replica has a writer', () => pm.expect(j.active).to.eql(true));",
            "pm.test('replica head near now', () => pm.expect(j.currentIndex - j.headIndex).to.be.at.most(3));"]),
        req("3.9 B · Metrics", "GET", "agentB", "/metrics", tests=status(200) + [
            "pm.test('target series present', () => pm.expect(pm.response.text()).to.include('role=\"target\"'));"]),
    ],
)

monitor = folder(
    "4. Monitor",
    "Read-only views a controller polls. For push updates use `GET /agent/v1/events`, a Server-Sent Events stream "
    "(in folder 7; open it in a browser, with `curl -N`, or on its own in Postman).",
    [
        req("A · List initiators", "GET", "agentA", "/agent/v1/initiators", tests=status(200)),
        req("A · List attached targets", "GET", "agentA", "/agent/v1/initiators/{{initiatorId}}/targets", tests=status(200)),
        req("A · Get attached target", "GET", "agentA", "/agent/v1/initiators/{{initiatorId}}/targets/{{targetId}}", tests=status(200)),
        req("B · List targets", "GET", "agentB", "/agent/v1/targets", tests=status(200)),
        req("A · Metrics", "GET", "agentA", "/metrics", tests=status(200)),
    ],
)

teardown = folder(
    "5. Teardown",
    "Reverse order: stop sending first, then remove the receiver. Deleting the target releases the replica's writer, so MXL removes the replica flow.",
    [
        req("5.1 A · Detach target", "DELETE", "agentA", "/agent/v1/initiators/{{initiatorId}}/targets/{{targetId}}", tests=status(204)),
        req("5.2 A · Delete initiator", "DELETE", "agentA", "/agent/v1/initiators/{{initiatorId}}", tests=status(204),
            desc="Refused with 409 while targets are attached, unless `?force=true`."),
        req("5.3 B · Delete target", "DELETE", "agentB", "/agent/v1/targets/{{targetId}}", tests=status(204)),
        req("5.4 A · Delete test source", "DELETE", "agentA", "/agent/v1/test-sources/{{testSourceId}}", tests=status(204, 404)),
    ],
)

errors = folder(
    "6. Error cases",
    "Each returns RFC 9457 problem details: `{type, title, status, detail, mxlStatus?}`.",
    [
        req("B · Event flow is refused (422)", "POST", "agentB", "/agent/v1/targets",
            body={"domainId": "{{domainB}}", "flowDef": {"id": "11111111-2222-3333-4444-555555555555", "format": "urn:x-nmos:format:event", "label": "events"}},
            tests=status(422) + ["pm.test('unsupported-format', () => pm.expect(pm.response.json().type).to.eql('unsupported-format'));"]),
        req("A · Unknown flow (404)", "POST", "agentA", "/agent/v1/initiators",
            body={"domainId": "{{domainA}}", "flowId": "00000000-0000-0000-0000-000000000000"},
            tests=status(404) + ["pm.test('flow-not-found', () => pm.expect(pm.response.json().type).to.eql('flow-not-found'));"]),
        req("A · Unknown domain (404)", "GET", "agentA", "/agent/v1/domains/00000000-0000-0000-0000-000000000000/flows",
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
    "Not part of the happy path. Run individually after adjusting variables.",
    [
        req("A · Create audio test source (2 ch float32)", "POST", "agentA", "/agent/v1/test-sources",
            body={"domainId": "{{domainA}}", "kind": "audio", "label": "MIC1 test", "channelCount": 2},
            tests=status(201) + ["pm.collectionVariables.set('testSourceId', pm.response.json().id);",
                                 "pm.collectionVariables.set('flowId', pm.response.json().flowId);"]),
        req("A · Create data test source (ST 291)", "POST", "agentA", "/agent/v1/test-sources",
            body={"domainId": "{{domainA}}", "kind": "data", "label": "ANC test"},
            tests=status(201) + ["pm.collectionVariables.set('testSourceId', pm.response.json().id);",
                                 "pm.collectionVariables.set('flowId', pm.response.json().flowId);"]),
        req("A · List test sources", "GET", "agentA", "/agent/v1/test-sources", tests=status(200)),
        req("B · Create target on a fixed RDMA port (verbs, on premises)", "POST", "agentB", "/agent/v1/targets",
            body='{\n  "domainId": "{{domainB}}",\n  "flowDef": {{flowDef}},\n  "interface": { "provider": "verbs", "node": "10.130.40.21", "service": "23550" }\n}',
            desc="On-premises hosts with several RoCE/InfiniBand ports: bind the target to one RDMA NIC's IP and a chosen port."),
        req("A · Create initiator on a fixed RDMA port (verbs, on premises)", "POST", "agentA", "/agent/v1/initiators",
            body={"domainId": "{{domainA}}", "flowId": "{{flowId}}", "interface": {"provider": "verbs", "node": "10.130.40.12"}}),
        req("B · Create target over EFA (AWS)", "POST", "agentB", "/agent/v1/targets",
            body='{\n  "domainId": "{{domainB}}",\n  "flowDef": {{flowDef}},\n  "interface": { "provider": "efa" }\n}',
            desc="AWS: name only the provider. No node and no service: each instance has one EFA and the agent picks it."),
        req("A · Create initiator over EFA (AWS)", "POST", "agentA", "/agent/v1/initiators",
            body={"domainId": "{{domainA}}", "flowId": "{{flowId}}", "interface": {"provider": "efa"}}),
        req("A · Event stream (SSE)", "GET", "agentA", "/agent/v1/events",
            desc="Long-lived stream. Each event: `{kind, objectId, state, detail, nodeId, timestamp}`. It never ends: open it manually, not in the Collection Runner."),
        req("A · Force-delete initiator with targets", "DELETE", "agentA", "/agent/v1/initiators/{{initiatorId}}", query=[("force", "true")]),
    ],
)

collection = {
    "info": {
        "_postman_id": uid("collection"),
        "name": "MXL Flow Replicator — Agent API",
        "description": (
            "Plays the **controller** against two MXL Flow Replicator agents: A (source host) and B (destination host).\n\n"
            "Run folders 0 → 5 in order with the Collection Runner for a full replication cycle: discovery, a test source on A, "
            "target on B, initiator on A, attach, delivery check on B, teardown.\n\n"
            "Variables (collection level): `agentA`, `agentB` (base URLs), `provider` (`efa` on AWS, `verbs` on premises, `tcp` only for the docker-compose test set-up), "
            "`apiToken` (only when agents run with `AGENT_API_TOKEN`). Everything else is filled in by the test scripts."
        ),
        "schema": "https://schema.getpostman.com/json/collection/v2.1.0/collection.json",
    },
    "auth": {"type": "bearer", "bearer": [{"key": "token", "value": "{{apiToken}}", "type": "string"}]},
    "variable": [
        {"key": "agentA", "value": "http://localhost:8081"},
        {"key": "agentB", "value": "http://localhost:8082"},
        {"key": "provider", "value": "verbs"},
        {"key": "apiToken", "value": ""},
        {"key": "domainA", "value": ""},
        {"key": "domainB", "value": ""},
        {"key": "flowId", "value": ""},
        {"key": "flowDef", "value": "{}"},
        {"key": "testSourceId", "value": ""},
        {"key": "targetId", "value": ""},
        {"key": "targetInfoJson", "value": "\"\""},
        {"key": "initiatorId", "value": ""},
    ],
    "item": [health, discovery, test_source, replicate, monitor, teardown, errors, extras],
}


def env(name, a, b, provider):
    return {
        "id": uid("env-" + name),
        "name": name,
        "values": [
            {"key": "agentA", "value": a, "enabled": True},
            {"key": "agentB", "value": b, "enabled": True},
            {"key": "provider", "value": provider, "enabled": True},
            {"key": "apiToken", "value": "", "enabled": True},
        ],
        "_postman_variable_scope": "environment",
    }


(HERE / "mxl-flow-replicator.postman_collection.json").write_text(json.dumps(collection, indent=2) + "\n")
(HERE / "docker-compose-local.postman_environment.json").write_text(
    json.dumps(env("MXL replicator · local test (tcp, no RDMA)", "http://localhost:8081", "http://localhost:8082", "tcp"), indent=2) + "\n")
(HERE / "aws-efa.postman_environment.json").write_text(
    json.dumps(env("MXL replicator · AWS hosts (efa, edit URLs)", "http://host-a-public-ip:8080", "http://host-b-public-ip:8080", "efa"), indent=2) + "\n")
(HERE / "on-prem-verbs.postman_environment.json").write_text(
    json.dumps(env("MXL replicator · on-premises hosts (verbs, edit URLs)", "http://host-a.example:8080", "http://host-b.example:8080", "verbs"), indent=2) + "\n")
print("written")
