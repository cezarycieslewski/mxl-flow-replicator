# MXL Flow Replicator

Node agent that copies [MXL](https://github.com/dmf-mxl/mxl) flows from a domain on one server into a domain on another server, over **MXL Fabrics**, which runs on libfabric and uses RDMA writes: the `efa` provider on AWS and `verbs` (RoCE or InfiniBand) on premises. The libfabric `tcp` provider also works, without RDMA, for testing. It implements the **Agent API** of the *MXL Flow Replication Control API* specification: one agent per host owns every MXL and Fabrics object, and a controller drives agents over REST.

A Postman collection in [`postman/`](postman/) plays the controller across three hosts, so you can run a full replication without writing one. Specifications and guides are in [`docs/`](docs/README.md); a web-based orchestration simulator is in [`orchestrator/`](orchestrator/README.md).

```
 controller (Postman)            REST /agent/v1
 ───────┬───────────────────────────────┬────────
        │ 4. attach targetInfo          │ 2. create target → targetInfo
 ┌──────▼──────── host A ───┐    ┌──────▼──────── host B ───┐
 │ agent                    │    │ agent                    │
 │  initiator worker        │    │  target worker           │
 │  FlowReader → Transfer ──┼────┼─► ReadGrain → Commit      │
 │ /dev/shm/mxl  source flow│RDMA│ /dev/shm/mxl  replica     │
 └──────────────────────────┘    └──────────────────────────┘
```

## What it does

| Capability | Status |
| --- | --- |
| Video (`video/v210`, `v210a`, …) and data (`video/smpte291`) flows, grain by grain | Implemented, tested |
| Audio (`audio/float32`, planar) flows, in sync-batch sized sample batches | Implemented, tested |
| Fan-out: one initiator per source flow feeds any number of destinations | Implemented, tested |
| Replica created from the source's exact `flow_def.json` (same flow id) | Implemented |
| Refuses a destination flow that has a writer or a different definition | Implemented |
| Event flows, GPU-memory flows | Refused (`unsupported-format`): MXL Fabrics does not support them |
| Synthetic test sources (video, audio, data) for testing without a media function | Implemented, opt-in |
| Server-Sent Events, Prometheus metrics, health | Implemented |
| Optional bearer-token auth on `/agent/v1` | Implemented |

Verified on Ubuntu 24.04 with MXL `816486b` (1.2.0-dev) and libfabric 2.5.1 over the `tcp` provider, two and three agents on one machine: 1080p50 video at 50 grains/s with the replica at most one grain behind, 2-channel 48 kHz audio at 48,000 samples/s, data at 50 grains/s, fan-out to two destinations, a destination vanishing while the others keep receiving, and the error cases in the Postman collection. Also run on AWS between two `g6.8xlarge` instances over the `efa` provider. Not yet run over `verbs` (RoCE/InfiniBand).

## Choosing the fabric provider

The agent always uses libfabric; the *provider* is the libfabric back end for the network hardware.

| Where | `FABRICS_PROVIDER` | `FABRICS_NODE` |
| --- | --- | --- |
| AWS (EFA-enabled instances) | `efa` | Leave unset |
| Other clouds with RDMA | The libfabric provider of that cloud's RDMA NIC (often `verbs`); check with `fi_info -l` on the instance | As that provider needs |
| On premises (COTS servers with RoCE or InfiniBand NICs, e.g. NVIDIA ConnectX) | `verbs` | IP of the RDMA NIC's netdev, when the host has more than one RDMA port |
| Development without RDMA hardware | `tcp` | IP of the NIC to use |

`auto` (the default) picks the best RDMA interface, `efa` before `verbs`, and never falls back to `tcp` or `shm`: on a host without RDMA it answers `422 interface-not-found` until `tcp` is named explicitly. Both ends of one replication must use the same provider.

## Orchestration simulator

[`orchestrator/`](orchestrator/README.md) is a containerised orchestration system with a web UI: it lists the domains and flows on every host, starts a replication when you pick a flow, a destination host and a destination domain and press **Connect**, and tears down that replication on **Disconnect**. It uses only the Agent API, as the integration specification describes, and repairs replications after agent restarts. Image: `ghcr.io/cezarycieslewski/mxl-flow-orchestrator`.

## Testing with Postman (three hosts)

The collection in [`postman/`](postman/) plays the controller against three agents: **A** is the source host, **B** and **C** are destination hosts. It copies a flow from A to B, then to C through the same initiator (fan-out), checks delivery on each destination and tears everything down.

1. Import `postman/mxl-flow-replicator.postman_collection.json` and one environment:
   - `aws-efa.postman_environment.json`: AWS instances, provider `efa`
   - `on-prem-verbs.postman_environment.json`: on-premises hosts, provider `verbs`
2. Set `agentA`, `agentB` and `agentC` to the three agents' URLs. A media function on A must be writing the flow to replicate: set `sourceFlowId` to choose it, or leave it empty to use the first active flow on A.
3. Run folders **0 → 5** with the Collection Runner: health, discovery, A → B, A → C, monitor, teardown. For a single destination run 0, 1, 2 (or 3), then 5.

Folder 6 checks error responses and creates nothing; folder 7 holds single requests (fixed RDMA port, event stream, force delete).

The first image build compiles libfabric, MXL and the agent (about 10–15 minutes). CI publishes the image as `ghcr.io/<owner>/mxl-flow-replicator`.

## Controller workflow

The destination is prepared first, because only target setup produces the `TargetInfo` the source needs.

```bash
A=http://host-a:8080/agent/v1; B=http://host-b:8080/agent/v1

# 1. Source flow definition (exact flow_def.json)
curl -s $A/domains/$DOMAIN_A/flows/$FLOW/definition > flow.json

# 2. Target on B: creates the replica flow and returns targetInfo
curl -s -X POST $B/targets -H 'content-type: application/json' \
  -d "{\"domainId\":\"$DOMAIN_B\",\"flowDef\":$(cat flow.json),\"interface\":{\"provider\":\"verbs\"}}"
#   → {"id":"<targetId>","state":"READY","targetInfo":"{...}","interface":{"provider":"verbs","node":"10.0.0.2","service":"23500"},...}

# 3. Initiator on A (idempotent per flow + interface: reused for more destinations)
curl -s -X POST $A/initiators -H 'content-type: application/json' \
  -d "{\"domainId\":\"$DOMAIN_A\",\"flowId\":\"$FLOW\",\"interface\":{\"provider\":\"verbs\"}}"

# 4. Attach B's targetInfo to A's initiator
curl -s -X POST $A/initiators/$INITIATOR/targets -H 'content-type: application/json' \
  -d "{\"targetInfo\":$(jq '.targetInfo' target.json),\"targetRef\":\"$TARGET\"}"

# 5. Delivery check on B
curl -s $B/targets/$TARGET | jq '.state, .stats.units, .stats.latency'

# Teardown: detach on A, delete initiator on A, delete target on B
```

Delivery is confirmed on the **destination**: MXL Fabrics does not report per-target connection state to the initiator and retries lost connections by itself, so an attachment reads `ATTACHED` once the initiator is posting transfers to it. The target's `state` (`ACTIVE`, or `DEGRADED` after 2 s without data), `stats.units` and `stats.latency` are the ground truth. When a target is re-created it has a new `targetInfo`: detach the old `targetRef` and attach the new one.

## Agent API

All paths below are under `/agent/v1` and return JSON. Errors are [RFC 9457](https://www.rfc-editor.org/rfc/rfc9457) problem details: `{"type","title","status","detail","mxlStatus"?}`.

| Method | Path | Purpose | Success |
| --- | --- | --- | --- |
| GET | `/info` | Node id, agent and MXL versions, defaults | 200 |
| GET | `/interfaces?provider=&node=` | Fabric interfaces with Remote Write (`mxlFabricsGetInterfaces`) | 200 |
| GET | `/domains` | Domains served, id from `domain_def.json` | 200 |
| GET | `/domains/{domainId}` | One domain | 200 |
| GET | `/domains/{domainId}/flows` | Flows: id, label, format, media type, active writer, replicable | 200 |
| GET | `/domains/{domainId}/flows/{flowId}` | Flow detail: definition, rate, ring geometry, `headIndex`, `currentIndex` | 200 |
| GET | `/domains/{domainId}/flows/{flowId}/definition` | Raw `flow_def.json` | 200 |
| POST | `/targets` | Create replica flow + Fabrics target; returns `targetInfo` | 201 |
| GET | `/targets`, `/targets/{id}` | Target state and counters | 200 |
| DELETE | `/targets/{id}` | Stop, destroy target, release the replica writer | 204 |
| POST | `/initiators` | Create (201) or reuse (200) the initiator for a flow | 201/200 |
| GET | `/initiators`, `/initiators/{id}` | Initiator state, counters, attached targets | 200 |
| DELETE | `/initiators/{id}[?force=true]` | Stop; 409 while targets are attached unless forced | 204 |
| POST | `/initiators/{id}/targets` | Attach a `targetInfo` (`mxlFabricsInitiatorAddTarget`) | 202 |
| GET | `/initiators/{id}/targets[/{targetRef}]` | Attachments and their state | 200 |
| DELETE | `/initiators/{id}/targets/{targetRef}` | Detach (`mxlFabricsInitiatorRemoveTarget`) | 204 |
| GET | `/events` | Server-Sent Events: `target`, `initiator`, `initiator-target`, `test-source` state changes | 200 |
| POST/GET/DELETE | `/test-sources[/{id}]` | Synthetic flows (only with `AGENT_ENABLE_TEST_SOURCES=true`) | 201/200/204 |

Outside `/agent/v1`, without auth: `GET /healthz`, `GET /metrics` (Prometheus, prefix `mxl_replicator_`).

### Requests

`POST /targets`

```json
{
  "domainId": "4a6e7842-6b4c-40fc-8177-562a9fb33a0b",
  "flowDef": { "id": "5fbec3b1-…", "format": "urn:x-nmos:format:video", "...": "exact source flow_def.json, object or string" },
  "flowOptions": { "urn:x-mxl:option:history_duration/v1.0": 200000000 },
  "interface": { "provider": "auto|tcp|verbs|efa|shm", "node": "10.0.0.2", "service": "23500" },
  "label": "replication 7d0e…"
}
```

`interface` and its fields are optional: the provider defaults to `FABRICS_PROVIDER` (`auto` picks the best RDMA interface, efa > verbs, never tcp or shm), the node to `FABRICS_NODE`, the service to the next free port in `FABRICS_TARGET_PORTS`. `GET /interfaces` marks each interface with `rdma: true|false`.

`POST /initiators`: `{"domainId", "flowId", "interface"?}`. `POST /initiators/{id}/targets`: `{"targetInfo": "<string from the target>", "targetRef"?: "...", "label"?: "..."}`.

Error types: `flow-not-found`, `domain-not-found`, `destination-flow-has-writer`, `flow-definition-mismatch`, `invalid-flow-definition`, `unsupported-format`, `interface-not-found`, `interface-not-allowed`, `invalid-provider`, `service-in-use`, `no-free-port`, `target-setup-failed`, `initiator-setup-failed`, `invalid-target-info`, `target-already-attached`, `target-not-attached`, `initiator-has-targets`, `unauthorized`.

### States

Targets and initiators: `STARTING → READY → (CONNECTING) → ACTIVE ⇄ DEGRADED`, `FAILED` with `lastError`, `STOPPING → STOPPED`. Attachments: `ATTACHING → ATTACHED`, `FAILED` (not set up within `AGENT_CONNECT_TIMEOUT_MS`), `REMOVING`.

## Configuration

Every flag is also an environment variable.

| Variable | Default | Meaning |
| --- | --- | --- |
| `AGENT_LISTEN` | `0.0.0.0:8080` | Agent API address |
| `AGENT_NODE_ID` | host name | Node identity reported to the controller |
| `MXL_DOMAINS` | `/dev/shm/mxl` | Comma-separated `path` or `label=path`. A directory without `domain_def.json` gets one with a new id |
| `MXL_DOMAIN_DISCOVERY` | `/dev/shm` | Directories scanned for more MXL domains, comma separated: every sub-directory holding a `domain_def.json` or `*.mxl-flow` flows, or named like `MXL_DOMAIN_NAME_PATTERN`, is served too, and rescanned on each domain listing. Discovered domains are never written to; one without `domain_def.json` gets an id derived from its path. Empty disables discovery |
| `MXL_DOMAIN_NAME_PATTERN` | `mxl*` | Directory names under the discovery roots served as domains even while empty (no flow, no `domain_def.json` yet), comma separated globs; empty disables it |
| `MXL_LIB` / `MXL_FABRICS_LIB` | `libmxl.so` / `libmxl-fabrics.so` | MXL libraries, loaded at runtime |
| `FABRICS_PROVIDER` | `auto` | Default provider: `efa` (AWS), `verbs` (on premises), `auto` (best RDMA interface), or `tcp`/`shm` for testing only |
| `FABRICS_NODE` | — | Default local fabric address: the RDMA NIC's IP for `verbs` and `tcp`; leave unset for `efa` |
| `FABRICS_TARGET_PORTS` | `23500-23599` | Ports handed to targets |
| `FABRICS_INTERFACE_ALLOWLIST` | — | Comma-separated fabric addresses the agent may bind |
| `AGENT_CONNECT_TIMEOUT_MS` | `15000` | Attachment marked `FAILED` after this |
| `AGENT_API_TOKEN` | — | Require `Authorization: Bearer <token>` on `/agent/v1` |
| `AGENT_ENABLE_TEST_SOURCES` | `false` | Enable `/agent/v1/test-sources` |
| `LOG_FORMAT` | `text` | `text` or `json`; level via `RUST_LOG` |

## Running on RDMA hosts

Run one agent per server with [`deploy/docker-compose.host.yml`](deploy/docker-compose.host.yml): host networking, `/dev/infiniband`, `IPC_LOCK`, unlimited memlock, and the host's whole `/dev/shm` (tmpfs) shared with the media functions, so every MXL domain there is served. On premises set `FABRICS_PROVIDER=verbs` (RoCEv2 or InfiniBand, e.g. NVIDIA ConnectX) and, on hosts with several RDMA ports, `FABRICS_NODE` to the RDMA NIC's IP. On AWS set `FABRICS_PROVIDER=efa` and leave `FABRICS_NODE` unset; the EFA security group needs inbound and outbound rules that reference the group itself. Hosts need a disciplined `CLOCK_TAI` (PTP), because grain indices are TAI-based. For RoCE, apply the DSCP/PFC settings from the MXL Fabrics getting-started guide.

## Building without Docker

```bash
sudo apt-get install -y build-essential cmake ninja-build pkg-config autoconf automake libtool \
     uuid-dev librdmacm-dev libibverbs-dev clang libclang-dev git
sudo docker/build-mxl.sh             # libfabric → /usr/local, MXL → /opt/mxl (no vcpkg needed)
cargo build --release
LD_LIBRARY_PATH=/opt/mxl/lib:/usr/local/lib MXL_DOMAINS=/dev/shm/mxl target/release/mxl-replicator-agent
```

The Rust crate depends on the MXL Rust bindings at the pinned commit with `mxl-not-built`: bindings are generated from headers, and the libraries are loaded at runtime, so `cargo build` does not need the C++ SDK.

## Design notes

- One OS thread per target, initiator and test source. MXL Fabrics objects are created and used only on that thread; REST requests reach an initiator through a command queue.
- Target loop: block up to 200 ms for one completion, drain every further completion, then commit them all (two-phase drain).
- Initiator loop: start at the current TAI index, skip ahead on `TOO_LATE` (counted in `skipped`), send invalid grains header-only, and bound the progress wait to one grain period so a destination that is still connecting cannot hold up the others.
- The agent keeps no state on disk; after a restart the controller recreates targets and initiators.

## Known limitations

- Completion-queue depth (`cqDepth`) is not exposed: the MXL Rust bindings at this commit pass no target/initiator options.
- No mTLS in the agent itself; put a TLS-terminating proxy in front, or keep the API on a management network, and use `AGENT_API_TOKEN`.
- The controller service from the specification (`/api/v1/replications`) is not part of this repository; the Postman collection performs its steps.
