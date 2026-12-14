# MXL Flow Replicator — Integration Specification for External Orchestrators

Dec 13, 2026

## Summary

An external orchestrator copies an MXL flow from one host to another by making five REST calls to two MXL Flow Replicator agents: read the source flow definition, create a target on the destination, create an initiator on the source, attach the target to the initiator, and confirm delivery on the destination. The agents move the media by RDMA write over MXL Fabrics (libfabric): the `efa` provider on AWS, the cloud's own RDMA provider on other clouds, and `verbs` (RoCE or InfiniBand) on premises. The orchestrator never touches media.

This specification is for the developer adding that orchestration to an existing control system (broadcast controller, NMOS controller, automation platform). It describes the deployed agent exactly as built: `mxl-flow-replicator` 0.1.0, image `ghcr.io/cezarycieslewski/mxl-flow-replicator`, MXL 1.2.0 (commit `816486b`), Agent API `/agent/v1`.

| The agents provide | The orchestrator provides |
| --- | --- |
| Discovery of domains, flows and fabric interfaces on each host | The list of hosts and their API addresses |
| Replica flow creation with the exact source definition | The decision which flow goes to which host and domain |
| Fabric set-up and the per-grain data path | Relaying `targetInfo` from destination to source |
| State, counters, events and Prometheus metrics per object | Delivery checks, retries, re-attach after failure |
| Fan-out: one source read feeds any number of destinations | Desired-state storage and reconciliation after agent restarts |

Verified on two AWS `g6.8xlarge` hosts in eu-central-1a: moxela's 1080p output replicated host to host over EFA. The `tcp` provider was also run, as a test path. The `verbs` path for on-premises hosts is supported by the agent and MXL Fabrics but has not yet been run with this agent.

## System overview

The orchestrator talks only to the agents' REST API; each agent owns all MXL and Fabrics objects on its host, and media flows directly between hosts.

![System overview: control and data paths](images/integration-overview.png)

The orchestrator sets up the destination first, because only a target can produce the `targetInfo` the source needs, then hands that `targetInfo` to the source agent. From then on the agents move every grain without the orchestrator; it only monitors and repairs.

## Concepts and identifiers

Every identifier the orchestrator stores comes from an agent response; none has to be invented except optional labels and `targetRef`.

| Term | What it is | Identifier | Lifetime |
| --- | --- | --- | --- |
| Node | One host running one agent | `nodeId` from `GET /agent/v1/info` (`AGENT_NODE_ID`, default host name) | Host |
| Agent address | Base URL of the Agent API | Configured in the orchestrator, e.g. `http://3.75.32.63:8080` | Host |
| Domain | An MXL domain directory on a node (tmpfs, e.g. `/dev/shm/mxl`, `/dev/shm/mxl2`). The agent serves the configured ones and every MXL domain it finds under `/dev/shm` | `domainId`: UUID from the domain's `domain_def.json` (AMWA BCP-007-03); for a discovered domain without one, a UUID derived from its path | Persistent while the directory exists; recreated with a new id after a reboot empties `/dev/shm` |
| Flow | One media flow (video, audio, data) in a domain | `flowId`: UUID from the flow's NMOS `flow_def.json` | While its writer runs |
| Replica | The copy of a source flow in the destination domain | Same `flowId` as the source | While its target exists |
| Target | Destination-side object: replica writer + Fabrics receiver | `targetId`: UUID from `POST /targets` | Until deleted or the agent restarts |
| `targetInfo` | Opaque string the target produces; the source needs it to write into the target | String in the target response | Valid only for that target; a re-created target has a new one |
| Initiator | Source-side object: flow reader + Fabrics sender; one per (flow, provider, node) | `initiatorId`: UUID from `POST /initiators` | Until deleted or the agent restarts |
| Attachment | A target attached to an initiator | `targetRef`: chosen by the orchestrator; use the destination `targetId` | Until detached |
| Replication | The orchestrator's own record tying the above together | Orchestrator-defined | Orchestrator-defined |

**Recommended replication record** kept by the orchestrator:

```json
{
  "replicationId": "rep-0001",
  "source":      { "node": "node-a", "agent": "http://3.75.32.63:8080", "domainId": "865d0e21-…", "flowId": "3ee0aa66-38f5-45b0-9320-8f72a51b6d23" },
  "destination": { "node": "node-b", "agent": "http://3.78.107.197:8080", "domainId": "4a6e7842-…" },
  "provider": "efa",
  "desired": "ACTIVE",
  "observed": { "targetId": "b37b3c4b-…", "initiatorId": "91f0…", "targetRef": "b37b3c4b-…", "state": "ACTIVE", "checkedAt": "2026-12-13T19:00:00Z" }
}
```

The agents keep no state on disk. `desired` is the orchestrator's source of truth; `observed` is rebuilt from the agents.

## Workflow with API calls

![Workflow: REST calls for one replication](images/integration-workflow.png)

The numbered calls are the whole integration: discovery once per host, three calls to set up, two to verify, three to remove. Every call below shows the exact request; replace `$A` and `$B` with each agent's base URL (for example `http://10.0.1.185:8080`) and add `-H "Authorization: Bearer $TOKEN"` when the agents use a token.

### 1 Discover (①–④)

```bash
curl -s $A/agent/v1/info
curl -s "$A/agent/v1/interfaces?provider=efa"     # remoteWrite: true required
curl -s $A/agent/v1/domains                         # -> dA
curl -s $B/agent/v1/domains                         # -> dB  (same three calls on B)
curl -s $A/agent/v1/domains/$dA/flows               # -> flowId (active, replicable)
curl -s $A/agent/v1/domains/$dA/flows/$flowId/definition > flow_def.json
```

### 2 Set up (⑤–⑦)

```bash
# ⑤ destination first: creates the replica flow and returns targetInfo
curl -s -X POST $B/agent/v1/targets -H 'Content-Type: application/json' \
  -d "{\"domainId\":\"$dB\",\"flowDef\":$(cat flow_def.json),\"interface\":{\"provider\":\"efa\"},\"label\":\"rep-0001\"}" > target.json
targetId=$(jq -r .id target.json)

# ⑥ source: create or reuse the initiator for this flow
initiatorId=$(curl -s -X POST $A/agent/v1/initiators -H 'Content-Type: application/json' \
  -d "{\"domainId\":\"$dA\",\"flowId\":\"$flowId\",\"interface\":{\"provider\":\"efa\"}}" | jq -r .id)

# ⑦ hand the destination's targetInfo to the source
jq '{targetInfo: .targetInfo, targetRef: .id, label: "node-b"}' target.json |
  curl -s -X POST $A/agent/v1/initiators/$initiatorId/targets -H 'Content-Type: application/json' -d @-
```

### 3 Verify (⑧–⑨)

Poll the destination target every second for up to 15 seconds. Success means `state` is `ACTIVE`, `stats.units` grew by roughly the frame rate (50 per second for 50 fps video, 48 000 per second for 48 kHz audio) and `stats.latency` is 0–2. Then confirm the replica in the destination domain (`active: true`) and only after that tell the receiving media function to open `flowId`.

```bash
curl -s $B/agent/v1/targets/$targetId | jq '{state, units: .stats.units, latency: .stats.latency}'
curl -s $B/agent/v1/domains/$dB/flows/$flowId | jq '{active, headIndex, currentIndex}'
```

If the target is still `READY` with `units: 0` after 15 s, the fabric path is blocked; see Recovery under Orchestrator logic.

### 4 Tear down (⑩–⑫)

```bash
curl -s -X DELETE $A/agent/v1/initiators/$initiatorId/targets/$targetId
curl -s -X DELETE $A/agent/v1/initiators/$initiatorId      # only if no other destination uses it
curl -s -X DELETE $B/agent/v1/targets/$targetId
```

The Postman collection in the repository (`postman/mxl-flow-replicator.postman_collection.json`) runs the same sequence across three hosts, with variables and assertions: discovery on A, B and C (folders 0 and 1), A → B (folder 2), A → C through the same initiator (folder 3), and teardown (folder 5). Use it as an executable reference while building the integration; the `aws-efa` and `on-prem-verbs` environments match the two deployments.

A complete reference implementation of this workflow, including the repair loop from Orchestrator logic, is the orchestration simulator in the repository (`orchestrator/`, image `ghcr.io/cezarycieslewski/mxl-flow-orchestrator`): a web UI where you pick a flow, a destination host and a destination domain, press Connect, and later Disconnect. Its activity panel shows each Agent API call with the workflow step it belongs to.

## Agent API reference

Base path `/agent/v1`, JSON in and out, field names in camelCase. When the agent runs with `AGENT_API_TOKEN`, every `/agent/v1` call needs `Authorization: Bearer <token>`; `/healthz` and `/metrics` never do. Long operations return when the object is set up (a few hundred milliseconds); nothing is asynchronous except attachment, which returns `202`.

### Endpoints

| Method | Path | Purpose | Success |
| --- | --- | --- | --- |
| GET | `/healthz` | Liveness; counts of domains, targets, initiators | 200 |
| GET | `/metrics` | Prometheus text, prefix `mxl_replicator_` | 200 |
| GET | `/agent/v1/info` | `nodeId`, agent and MXL versions, defaults, `authRequired` | 200 |
| GET | `/agent/v1/interfaces?provider=&node=` | Fabric interfaces with `remoteWrite` capability | 200 |
| GET | `/agent/v1/domains` | Every MXL domain on the node: configured (`MXL_DOMAINS`) and discovered under `/dev/shm`, each with `flowCount` and `source`; rescans on every call | 200 |
| GET | `/agent/v1/domains/{domainId}` | One domain | 200 |
| GET | `/agent/v1/domains/{domainId}/flows` | Flows in a domain | 200 |
| GET | `/agent/v1/domains/{domainId}/flows/{flowId}` | Flow detail: definition, rate, ring, `headIndex`, `currentIndex` | 200 |
| GET | `/agent/v1/domains/{domainId}/flows/{flowId}/definition` | Raw NMOS `flow_def.json` | 200 |
| POST | `/agent/v1/targets` | Create replica flow + target; returns `targetInfo` | 201 |
| GET | `/agent/v1/targets`, `/targets/{targetId}` | Target state and counters | 200 |
| DELETE | `/agent/v1/targets/{targetId}` | Stop receiving, release the replica writer | 204 |
| POST | `/agent/v1/initiators` | Create (201) or reuse (200) the initiator for a flow | 201 / 200 |
| GET | `/agent/v1/initiators`, `/initiators/{initiatorId}` | Initiator state, counters, attachments | 200 |
| DELETE | `/agent/v1/initiators/{initiatorId}[?force=true]` | Stop sending; 409 while targets are attached unless forced | 204 |
| POST | `/agent/v1/initiators/{initiatorId}/targets` | Attach a `targetInfo` | 202 |
| GET | `/agent/v1/initiators/{initiatorId}/targets[/{targetRef}]` | Attachments | 200 |
| DELETE | `/agent/v1/initiators/{initiatorId}/targets/{targetRef}` | Detach | 204 |
| GET | `/agent/v1/events` | Server-Sent Events stream of state changes | 200 (stream) |
| POST, GET, DELETE | `/agent/v1/test-sources[/{id}]` | Synthetic flows; only with `AGENT_ENABLE_TEST_SOURCES=true` | 201 / 200 / 204 |

### Read a flow

`GET /agent/v1/domains/{domainId}/flows` returns `{"flows": [ ... ]}`:

```json
{ "id": "3ee0aa66-38f5-45b0-9320-8f72a51b6d23", "label": "Moxela mxl_output_1 MOX1",
  "format": "urn:x-nmos:format:video", "mediaType": "video/v210",
  "active": true, "replicable": true,
  "uri": "mxl:///dev/shm/mxl?id=3ee0aa66-38f5-45b0-9320-8f72a51b6d23" }
```

Replicate only flows with `active: true` (a writer is running) and `replicable: true` (video, audio or data). `GET …/flows/{flowId}/definition` returns the `flow_def.json` object to pass unchanged to `POST /targets`.

### Create a target (destination agent)

```http
POST /agent/v1/targets
{
  "domainId": "4a6e7842-6b4c-40fc-8177-562a9fb33a0b",
  "flowDef": { "id": "3ee0aa66-…", "format": "urn:x-nmos:format:video", "...": "exact source flow_def.json" },
  "flowOptions": { "urn:x-mxl:option:history_duration/v1.0": 200000000 },
  "interface": { "provider": "efa" },
  "label": "rep-0001"
}
```

| Field | Required | Notes |
| --- | --- | --- |
| `domainId` | Yes | Destination domain |
| `flowDef` | Yes | Object or JSON string; keep the source `id` so the replica has the same flow id |
| `flowOptions` | No | MXL flow options; `history_duration` in nanoseconds (200 ms shown) |
| `interface.provider` | No | `efa` (AWS), `verbs` (on premises), `auto` (best RDMA interface: `efa`, then `verbs`; never `tcp`), or `tcp` for test set-ups only. Default from `FABRICS_PROVIDER` |
| `interface.node` | On multi-port `verbs` hosts | For `verbs`, the IP of the RDMA NIC's netdev when the host has several RDMA ports; for `tcp`, the private IP; leave empty for `efa` |
| `interface.service` | No | Port for `verbs` and `tcp`; default from `FABRICS_TARGET_PORTS` (23500–23599); ignored by EFA |
| `label` | No | Free text, e.g. the replication id |

Response `201`:

```json
{
  "id": "b37b3c4b-1ed5-489a-96cc-2a507e9eebe4",
  "domainId": "4a6e7842-…", "flowId": "3ee0aa66-…", "flowLabel": "Moxela mxl_output_1 MOX1",
  "format": "urn:x-nmos:format:video", "discrete": true, "rate": { "numerator": 50, "denominator": 1 },
  "state": "READY", "lastError": null,
  "interface": { "provider": "efa", "node": null, "service": null },
  "targetInfo": "{\"id\":\"…\",\"regions\":[…],\"addr\":…}",
  "flowCreated": true, "createdAt": "2026-12-13T19:00:00Z",
  "stats": { "units": 0, "batches": 0, "bytes": 0, "lastIndex": 0, "lastActivity": null, "idleMs": null,
             "latency": null, "errors": 0, "skipped": 0, "invalid": 0 }
}
```

Treat `targetInfo` as an opaque string and as a secret: pass it unchanged to the source, never parse or log it.

### Create or reuse an initiator (source agent)

```http
POST /agent/v1/initiators
{ "domainId": "865d0e21-da32-4751-883e-b15bc62d5132", "flowId": "3ee0aa66-…", "interface": { "provider": "efa" } }
```

`201` creates a new initiator, `200` returns the existing one for the same domain, flow, provider and node. The body is an initiator view: `id`, `state`, `interface`, `targets` (attachments), `stats`. Use the same provider as the destination target; on a `verbs` host with several RDMA ports, set `interface.node` to the source's RDMA NIC IP.

### Attach and detach

```http
POST /agent/v1/initiators/{initiatorId}/targets
{ "targetInfo": "<targetInfo string from the destination>", "targetRef": "b37b3c4b-1ed5-489a-96cc-2a507e9eebe4", "label": "node-b" }
```

Returns `202` with `{ "targetRef", "state": "ATTACHING", "addedAt", "attachedAt": null, "lastError": null }`. `DELETE /agent/v1/initiators/{initiatorId}/targets/{targetRef}` returns `204` once the initiator has stopped writing to that target.

### Errors

RFC 9457 problem details, `Content-Type: application/problem+json`:

```json
{ "type": "flow-definition-mismatch", "title": "Conflict", "status": 409,
  "detail": "flow 3ee0aa66-… exists in domain 4a6e7842-… with another definition: fields differ: frame_width",
  "mxlStatus": null }
```

| `type` | Status | Meaning | Orchestrator action |
| --- | --- | --- | --- |
| `invalid-id`, `invalid-flow-definition`, `invalid-provider`, `invalid-target-info` | 400 | Bad request body or id | Fix the request; do not retry |
| `unauthorized` | 401 | Token missing or wrong | Fix credentials |
| `interface-not-allowed` | 403 | Node not in `FABRICS_INTERFACE_ALLOWLIST` | Use an allowed address |
| `flow-not-found`, `domain-not-found`, `target-not-found`, `initiator-not-found`, `target-not-attached` | 404 | Object gone | Re-read state; recreate if desired |
| `destination-flow-has-writer`, `flow-definition-mismatch`, `service-in-use`, `target-already-attached`, `initiator-has-targets` | 409 | Conflicts with existing state | Resolve the conflict, see Orchestrator logic |
| `unsupported-format` | 422 | Event or GPU flow | Do not replicate this flow |
| `interface-not-found` | 422 | No interface with Remote Write for the provider; for `auto`, no RDMA interface (`efa` or `verbs`) on the host | Deployment fault: alert; do not fall back to `tcp` |
| `target-setup-failed`, `initiator-setup-failed`, `flow-writer-failed` | 500 | MXL or libfabric failed; `mxlStatus` has the code | Retry with backoff; alert after 3 failures |
| `no-free-port` | 503 | Target port range exhausted | Free targets or widen the range |

## State model and monitoring

A replication is healthy when the **destination target** is `ACTIVE` with `stats.units` rising and `stats.latency` of 0–2. The source side cannot prove delivery: MXL Fabrics does not report per-target connection state to the initiator and retries lost connections internally, so an attachment that reads `ATTACHED` only means the initiator is posting writes to it.

### Target and initiator states (`state`)

| State | Target (destination) | Initiator (source) |
| --- | --- | --- |
| `STARTING` | Setting up writer and fabric | Setting up reader and fabric |
| `READY` | Set up, no grain received yet | No targets attached |
| `CONNECTING` | — | At least one attachment still `ATTACHING` |
| `ACTIVE` | Grains or samples being committed | Transfers being posted |
| `DEGRADED` | No data for more than 2 s after being active | Progress errors in the last second |
| `FAILED` | Receive loop stopped; see `lastError` | Transfer loop stopped; see `lastError` |
| `STOPPING`, `STOPPED` | Being deleted | Being deleted |

Attachment states: `ATTACHING` → `ATTACHED`; `FAILED` when not set up within `AGENT_CONNECT_TIMEOUT_MS` (default 15 s); `REMOVING` during detach.

### Counters (`stats`)

| Field | Meaning |
| --- | --- |
| `units` | Grains (video, data) or samples (audio) moved since creation |
| `batches`, `bytes` | Transfers or commits, and payload bytes |
| `lastIndex`, `lastActivity`, `idleMs` | Last grain or sample index moved, and when |
| `latency` | Current TAI index minus `lastIndex`, in grains or samples; 0–2 grains is normal |
| `skipped` | Grains or samples the sender dropped because it fell behind |
| `invalid` | Grains the source writer marked invalid, sent header-only |
| `errors` | Errors seen by the worker; `lastError` holds the latest |

### Health checks the orchestrator should run

| Check | Call | Healthy | Interval |
| --- | --- | --- | --- |
| Agent alive | `GET /healthz` | 200 | 10 s |
| Delivery | `GET /agent/v1/targets/{targetId}` on the destination | `ACTIVE`, `units` up by about the frame rate per second, `latency` ≤ 2 | 5 s |
| Sender | `GET /agent/v1/initiators/{initiatorId}` on the source | `ACTIVE`, `skipped` not rising | 5 s |
| Source flow | `GET /agent/v1/domains/{domainId}/flows/{flowId}` on the source | `active: true`, `currentIndex − headIndex` ≤ 3 | 10 s |

For push updates subscribe to `GET /agent/v1/events` (Server-Sent Events). Each event: `{"kind": "target|initiator|initiator-target|test-source", "objectId", "state", "detail", "nodeId", "timestamp"}`, with the event name set to `kind`. Events are a hint, not a record: reconnect drops missed events, so re-read the objects after a reconnect.

`GET /metrics` exposes the same counters per worker for Prometheus (`mxl_replicator_units_total`, `_latency_units`, `_idle_seconds`, `_skipped_total`, `_errors_total`, `_worker_state`), labelled by `node`, `role`, `id`, `flow_id`, `flow_label` and `provider`.

## Orchestrator logic

### Choosing the transport

The agents always use libfabric; the *provider* selects libfabric's back end for the network hardware. Choose it per deployment:

| Deployment | Provider | `interface.node` |
| --- | --- | --- |
| AWS, EFA-enabled instances | `efa` | Leave empty: each instance has one EFA and the agent picks it |
| Other public clouds with RDMA | That cloud's libfabric RDMA provider (often `verbs`); confirm with `fi_info -l` on the instance and `GET /interfaces` | As that provider needs |
| On premises, COTS servers with RoCE or InfiniBand NICs (e.g. NVIDIA ConnectX) | `verbs` | Empty on single-port hosts; the RDMA NIC's IP on hosts with several RDMA ports |
| Test set-ups without RDMA (laptop, CI) | `tcp`, never in production | Each side's private IP |

1. Call `GET /agent/v1/interfaces` on both hosts and pick the provider for which both list an interface with `rdma: true` and `remoteWrite: true`.
2. Send that provider explicitly in `POST /targets` and `POST /initiators`. `auto` also works on RDMA hosts (efa before verbs), but it never falls back to `tcp`: a host without RDMA answers `422 interface-not-found`. Treat that as a deployment fault to alert on, not as a cue to retry with `tcp`.
3. Both ends of one replication must use the same provider. RDMA does not cross between AWS and an on-premises site, so a cloud-to-ground copy is outside this agent.

### Fan-out

To send one flow to several destinations, create a target on each destination, call `POST /initiators` once per destination with the same body (the second and later calls return `200` and the same initiator), and attach each `targetInfo` with its own `targetRef`. The source reads the flow once whatever the number of destinations. Detach and delete each destination independently; delete the initiator only after the last detach.

### Idempotency

| Call | Repeat behaviour | Orchestrator rule |
| --- | --- | --- |
| `POST /initiators` | Returns the existing initiator (`200`) | Safe to retry |
| `POST /targets` | `409 destination-flow-has-writer` if a target for that flow exists in the domain | Before retrying, `GET /targets` and reuse a matching `flowId` + `domainId` |
| `POST …/targets` (attach) | `409 target-already-attached` for the same `targetRef` | Treat 409 as success if the existing attachment is not `FAILED` |
| `DELETE` calls | `404` when already gone | Treat 404 as success |

### Recovery

| Observation | Likely cause | Action |
| --- | --- | --- |
| Destination target `READY` with `units: 0` more than 10 s after attach | Fabric path blocked. EFA: security group without a self-referencing outbound rule. verbs: RoCE path not configured for RDMA (PFC/ECN), firewall on the target port, or the wrong `node` on a multi-port host | Check prerequisites; detach, delete target, recreate both |
| `422 interface-not-found` on create | Host has no RDMA interface for the provider (EFA not attached, RDMA driver or `/dev/infiniband` missing in the container) | Alert as a deployment fault; do not fall back to `tcp` |
| Destination target `DEGRADED` | Source stopped writing, or the path broke | Check source flow `active`; if active, re-attach (detach + attach the same `targetInfo`) |
| Target `FAILED` or `404` | Target worker died or agent restarted | Create a new target, then detach the old `targetRef` on the source and attach the new `targetInfo` |
| Initiator `FAILED` or `404` | Source agent restarted or worker died | Create a new initiator, attach every live destination `targetInfo` again |
| Initiator `skipped` rising | Sender falls behind (CPU or fabric congestion) | Alert; consider fewer destinations per initiator |
| `/healthz` fails | Agent or host down | Mark replications on that node `UNKNOWN`; reconcile when it returns |

A re-created target always has a new `targetInfo`; reusing an old one silently delivers nothing.

### Reconciliation after any agent restart

The agents keep nothing on disk, so after an agent restart its targets and initiators are gone. On `/healthz` recovering, or every 60 s:

1. For each replication whose desired state is `ACTIVE`, read `GET /targets` on the destination and `GET /initiators` on the source.
2. Missing target → run workflow steps 3–7 again. Missing initiator → run steps 5–7 for every destination of that flow.
3. Objects on an agent that no replication owns → delete them (detach, delete initiator, delete target).

### Removing a replication

Always in this order: detach on the source, delete the initiator if no other destination uses it, delete the target on the destination. Deleting the target first leaves the source writing into a vanished receiver until the detach.

## Deployment and network prerequisites

One agent container runs on every MXL host, next to the media functions, sharing the host's `/dev/shm`: it serves `/dev/shm/mxl` and every other MXL domain there (`/dev/shm/mxl2`, `/dev/shm/mxl3`, …), each listed with its flow count.

AWS (EFA):

```bash
docker run -d --name mxl-agent --restart unless-stopped \
  --network host --device /dev/infiniband --cap-add IPC_LOCK --ulimit memlock=-1 \
  -v /dev/shm:/dev/shm \
  -e AGENT_NODE_ID=node-a -e MXL_DOMAINS=studio-a=/dev/shm/mxl \
  -e FABRICS_PROVIDER=efa -e AGENT_API_TOKEN=<secret> \
  ghcr.io/cezarycieslewski/mxl-flow-replicator:latest
```

On premises (verbs, RoCE or InfiniBand):

```bash
docker run -d --name mxl-agent --restart unless-stopped \
  --network host --device /dev/infiniband --cap-add IPC_LOCK --ulimit memlock=-1 \
  -v /dev/shm:/dev/shm \
  -e AGENT_NODE_ID=node-a -e MXL_DOMAINS=studio-a=/dev/shm/mxl \
  -e FABRICS_PROVIDER=verbs -e FABRICS_NODE=10.130.40.12 -e FABRICS_INTERFACE_ALLOWLIST=10.130.40.12 \
  -e AGENT_API_TOKEN=<secret> \
  ghcr.io/cezarycieslewski/mxl-flow-replicator:latest
```

`FABRICS_NODE` and the allowlist are only needed when the host has more than one RDMA port. The repository's `deploy/docker-compose.host.yml` does the same for both cases.

| Setting | Value | Why |
| --- | --- | --- |
| `--network host` | Required | Fabric traffic and the API use the host's interfaces |
| `--device /dev/infiniband`, `IPC_LOCK`, `memlock=-1` | Required for `efa` and `verbs` | RDMA device access and memory registration |
| `-v /dev/shm:/dev/shm` | The host's whole `/dev/shm` | The agent must see every domain the media functions use; replicas appear in them |
| `AGENT_NODE_ID` | Unique per host | Shown in `/info`, events and metrics |
| `MXL_DOMAINS` | `label=path`, comma separated (default `/dev/shm/mxl`) | Always served, created if missing; the label names it in the API |
| `MXL_DOMAIN_DISCOVERY` | Default `/dev/shm`; empty disables | Every sub-directory with a `domain_def.json` or `*.mxl-flow` flows, or named like `MXL_DOMAIN_NAME_PATTERN`, is served too (e.g. `mxl2`, `mxl-domain-B`); new and removed domains are picked up without a restart; discovered domains are never written to |
| `MXL_DOMAIN_NAME_PATTERN` | Default `mxl*` | Names of directories served as domains while still empty, so they can receive a first replica |
| `FABRICS_PROVIDER` | `efa` on AWS, `verbs` on premises; `auto` picks the best RDMA interface; `tcp` for test set-ups only | Default when a request names none; the agent logs a warning when it is `tcp` |
| `FABRICS_NODE` | Unset for `efa`; the RDMA NIC's IP for `verbs` on multi-port hosts | Chooses the NIC; an IP here makes EFA interface lookup fail |
| `FABRICS_INTERFACE_ALLOWLIST` | Same IP as `FABRICS_NODE`, or unset | Stops requests binding other NICs |
| `FABRICS_TARGET_PORTS` | Default `23500-23599` | Target ports for `verbs` and `tcp` |
| `AGENT_API_TOKEN` | Set in any shared network | Bearer token for `/agent/v1` |
| `AGENT_LISTEN` | Default `0.0.0.0:8080` | Change if 8080 is taken on the host |
| `AGENT_ENABLE_TEST_SOURCES` | `false` in production | Enables synthetic flows for testing |

### AWS network requirements

| Path | From → to | Rule |
| --- | --- | --- |
| Agent API | Orchestrator → each host, TCP 8080 | Inbound on the hosts' primary security group, from the orchestrator's address only |
| EFA data | Host ↔ host, EFA interfaces | Security group on the **EFA interfaces** with inbound *All traffic from itself* **and** outbound *All traffic to itself*. An outbound rule to `0.0.0.0/0` alone does not pass EFA traffic: in our set-up EFA sent nothing until the self-referencing outbound rule existed |
| Placement | Both hosts | Same Availability Zone; instance types with EFA RDMA write (e.g. `g6.8xlarge`) |
| TCP data (test set-ups only) | Source private IP → destination private IP, TCP 23500–23599 | Inbound on the destination's primary security group |

Before first use on a host pair, prove the EFA path once outside the agents: on the destination run `fi_pingpong -p efa -e rdm`, on the source `fi_pingpong -p efa -e rdm <destination private IP>`; a results table means EFA works. Setting up EFA on an existing instance is described in the separate guide *Attach an EFA to an existing stopped EC2 instance*.

### On-premises requirements (verbs)

| Item | Requirement |
| --- | --- |
| NICs | RDMA NICs with RoCEv2 or InfiniBand (e.g. NVIDIA ConnectX), with driver and rdma-core on the host; `ibv_devices` lists them |
| Container | Same flags as for EFA: host network, `--device /dev/infiniband`, `IPC_LOCK`, `memlock=-1` |
| RoCE network | Switch ports and NICs set up for RDMA traffic (PFC on the RDMA priority, ECN, DSCP marking), as in the MXL Fabrics getting-started guide |
| Ports | Each target listens on its port (23500–23599 by default) on the RDMA NIC's IP; open that range between hosts if a firewall is on the path |
| Clock | `CLOCK_TAI` disciplined by PTP on every host, because grain indices are TAI-based |

Before first use on a host pair, prove RDMA write once outside the agents with perftest: `ib_write_bw -d <device>` on the destination, `ib_write_bw -d <device> <destination RDMA IP>` on the source. Then check `GET /agent/v1/interfaces?provider=verbs` on both agents: each must list the NIC with `rdma: true` and `remoteWrite: true`.

### Media functions on the destination

The replica is an ordinary MXL flow in the destination domain with the **source's flow id**. A media function on the destination opens it like a local flow (`mxlCreateFlowReader(instance, flowId)`) once the target is `ACTIVE`; the orchestrator should configure that function only after the delivery check passes. Replica files are created by the agent (root), readable by other users.

## Limitations and open items

| Item | Effect on the orchestrator | Status |
| --- | --- | --- |
| Agents keep no state across restarts | Orchestrator must reconcile (see Orchestrator logic) | By design |
| Initiator cannot report per-destination delivery | Confirm delivery on the destination target only | MXL Fabrics limitation |
| When a destination is unreachable, the sender retries the same grain and does not process detach requests until it can post again | A detach call can hang; delete the initiator (always works) and recreate it for the remaining destinations | Fix written, not yet released |
| Event flows and GPU-memory flows | `422 unsupported-format` | MXL Fabrics limitation |
| Completion-queue depth not configurable | None at current load; may matter with many destinations per flow | Waiting on the MXL Rust bindings |
| No replication between AWS and an on-premises site | RDMA does not cross between them; both ends must use the same provider | Out of scope |
| API is plain HTTP with an optional bearer token | Restrict port 8080 to the orchestrator; terminate TLS in front if needed | By design |
| No northbound `/replications` API in the agent | The orchestrator implements the replication resource itself, as described here | By design |
| Tested providers | `efa` on AWS `g6.8xlarge` (production path) and `tcp` (test path). `verbs` is supported by the agent and MXL Fabrics but not yet run with this agent: validate it on the first on-premises host pair | Open |

## References

- Agent source, Dockerfile, Postman collection: [cezarycieslewski/mxl-flow-replicator](https://github.com/cezarycieslewski/mxl-flow-replicator)
- MXL SDK and Fabrics API: [dmf-mxl/mxl](https://github.com/dmf-mxl/mxl), commit `816486b`
- Domain and flow identifiers in NMOS: [AMWA BCP-007-03, NMOS With MXL](https://specs.amwa.tv/bcp-007-03/v1.0.x/NMOS-With-MXL/)
- EFA set-up: [Get started with EFA](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/efa-start.html), [EFA supported instance types](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/efa.html)
- Problem details: [RFC 9457](https://www.rfc-editor.org/rfc/rfc9457)
