# Documentation

| Document | For whom |
| --- | --- |
| [Integration specification for external orchestrators](integration-spec.md) | Developers building MXL flow replication into an orchestration system on top of the agents' API: workflow with API calls, API reference, states, orchestrator logic, deployment (AWS `efa`, on-premises `verbs`) |
| [MXL Flow Replication Control API specification](control-api-spec.md) | Architecture and design: MXL SDK analysis, how replication over libfabric works, controller and agent APIs, implementation plan |
| [Attach an EFA to an existing stopped EC2 instance](aws-efa-setup.md) | Operators preparing AWS hosts for `efa` |
| [Orchestration simulator](../orchestrator/README.md) | A working orchestrator with a web UI built on the Agent API: reference implementation of the integration specification |
| [Concept deck](mxl-flow-replication-overview.pptx) | PowerPoint overview of the concept |

The Markdown files are exported from the living documents in Claude; the diagrams are in [`images/`](images/).
