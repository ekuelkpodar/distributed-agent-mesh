# Distributed Multi-Agent Coordination System

A production-grade distributed multi-agent coordination system that enables AI agents to coordinate without centralized state, using proven distributed systems patterns.

## Features

- **Decentralized Coordination**: No single point of failure using CouchDB multi-master replication
- **Event-Driven Communication**: Real-time agent messaging via NATS JetStream
- **Byzantine Fault Tolerance**: PBFT consensus for untrusted agent scenarios
- **Causality Tracking**: Vector clocks for distributed event ordering
- **Full Observability**: OpenTelemetry tracing, Prometheus metrics, Grafana dashboards
- **Partition Tolerance**: Graceful handling of network partitions with eventual consistency

## Architecture

```mermaid
flowchart TB
    subgraph Agents["Agent Mesh Layer"]
        direction LR
        A1[("Agent 1<br/>Coordinator")]
        A2[("Agent 2<br/>Worker")]
        A3[("Agent 3<br/>Worker")]
        AN[("Agent N<br/>Worker")]
    end

    subgraph Coordination["Coordination Layer"]
        direction LR
        VC["Vector Clocks<br/>Causality Tracking"]
        PBFT["PBFT Consensus<br/>Byzantine Tolerance"]
        CR["Conflict Resolver<br/>State Merging"]
    end

    subgraph Messaging["Event Streaming Layer"]
        direction LR
        subgraph NATS["NATS JetStream Cluster"]
            N1[(NATS 1)]
            N2[(NATS 2)]
            N3[(NATS 3)]
        end
    end

    subgraph Storage["State Storage Layer"]
        direction LR
        subgraph CouchDB["CouchDB Multi-Master Cluster"]
            C1[(CouchDB α)]
            C2[(CouchDB β)]
            C3[(CouchDB γ)]
        end
    end

    subgraph Observability["Observability Layer"]
        direction LR
        J["Jaeger<br/>Distributed Tracing"]
        P["Prometheus<br/>Metrics"]
        G["Grafana<br/>Dashboards"]
        AD["Anomaly Detector<br/>Emergent Behavior"]
    end

    %% Agent connections
    A1 <--> A2
    A2 <--> A3
    A3 <--> AN
    A1 <--> AN

    %% Agents to Coordination
    Agents --> Coordination

    %% Agents to NATS
    A1 & A2 & A3 & AN --> NATS

    %% NATS internal replication
    N1 <-.-> N2
    N2 <-.-> N3
    N1 <-.-> N3

    %% Agents to CouchDB
    A1 & A2 & A3 & AN --> CouchDB

    %% CouchDB replication
    C1 <-.->|Replication| C2
    C2 <-.->|Replication| C3
    C1 <-.->|Replication| C3

    %% Observability connections
    Agents --> Observability
    Messaging --> P
    Storage --> P
    J --> G
    P --> G
    P --> AD

    %% Styling
    classDef agentStyle fill:#4a9eff,stroke:#2171ce,color:#fff
    classDef natsStyle fill:#27ae60,stroke:#1e8449,color:#fff
    classDef couchStyle fill:#e74c3c,stroke:#c0392b,color:#fff
    classDef obsStyle fill:#9b59b6,stroke:#7d3c98,color:#fff
    classDef coordStyle fill:#f39c12,stroke:#d68910,color:#fff

    class A1,A2,A3,AN agentStyle
    class N1,N2,N3 natsStyle
    class C1,C2,C3 couchStyle
    class J,P,G,AD obsStyle
    class VC,PBFT,CR coordStyle
```

### Component Overview

```mermaid
flowchart LR
    subgraph Client["Client Request"]
        REQ([Request])
    end

    subgraph Agent["Agent Processing"]
        direction TB
        RECV["Receive Request"]
        TRACK["Track Causality<br/>(Vector Clock)"]
        COORD["Coordinate<br/>(PBFT if needed)"]
        EXEC["Execute Task"]
        SYNC["Sync State"]
    end

    subgraph External["External Systems"]
        direction TB
        NATS[("NATS<br/>Events")]
        COUCH[("CouchDB<br/>State")]
        TRACE[("Jaeger<br/>Traces")]
    end

    REQ --> RECV
    RECV --> TRACK
    TRACK --> COORD
    COORD --> EXEC
    EXEC --> SYNC

    TRACK --> NATS
    COORD --> NATS
    SYNC --> COUCH
    RECV --> TRACE
    EXEC --> TRACE
```

### Data Flow

```mermaid
sequenceDiagram
    participant C as Coordinator
    participant W1 as Worker 1
    participant W2 as Worker 2
    participant NATS as NATS JetStream
    participant DB as CouchDB

    C->>NATS: Publish task.assigned
    NATS-->>W1: Deliver task
    NATS-->>W2: Deliver task (backup)

    W1->>W1: Execute task
    W1->>NATS: Publish task.completed
    W1->>DB: Save state (vector clock)

    NATS-->>C: Deliver completion
    C->>DB: Update coordination state

    Note over DB: Multi-master replication
    DB-->>DB: Sync across nodes
```

## Quick Start

### Prerequisites

- Python 3.11+
- Docker and Docker Compose
- Make

### Installation

```bash
# Clone and navigate to project
cd distributed-agent-mesh

# Create virtual environment
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate

# Install dependencies
make dev-install

# Copy environment file
cp .env.example .env
```

### Start Infrastructure

```bash
# Start all infrastructure (CouchDB, NATS, Jaeger, Prometheus, Grafana)
make infra-up

# Verify infrastructure is running
make health-check
```

### Run Agents

```bash
# Terminal 1: Start coordinator agent
make run-coordinator

# Terminal 2: Start worker agents
make run-workers
```

### Access Dashboards

- **CouchDB**: http://localhost:5984/_utils (admin/password)
- **NATS Monitoring**: http://localhost:8222
- **Jaeger UI**: http://localhost:16686
- **Prometheus**: http://localhost:9090
- **Grafana**: http://localhost:3000 (admin/admin)

## Project Structure

```
distributed-agent-mesh/
├── agents/                 # Agent implementations
│   ├── agent.py           # Base agent class
│   ├── capability.py      # Capability definitions
│   ├── discovery.py       # Agent discovery service
│   └── task_coordinator.py # Task delegation
├── coordination/          # Distributed coordination
│   ├── vector_clock.py    # Vector clock implementation
│   ├── pbft_consensus.py  # PBFT protocol
│   └── conflict_resolver.py # State conflict resolution
├── storage/               # Persistence layer
│   ├── couchdb_client.py  # CouchDB async client
│   └── replication_manager.py # Replication setup
├── messaging/             # Event streaming
│   ├── nats_client.py     # NATS JetStream client
│   └── stream_manager.py  # Stream management
├── observability/         # Monitoring & tracing
│   ├── tracing.py         # OpenTelemetry integration
│   └── metrics.py         # Prometheus metrics
├── infrastructure/        # Docker configurations
│   ├── couchdb/          # CouchDB cluster
│   ├── nats/             # NATS cluster
│   └── observability/    # Monitoring stack
├── tests/                 # Test suites
│   ├── chaos/            # Chaos engineering
│   └── performance/      # Load tests
└── examples/             # Demo scenarios
```

## Key Concepts

### Vector Clocks

Track causality across distributed agents:

```python
from coordination.vector_clock import VectorClock

clock = VectorClock(agent_id="agent-1")
clock.increment()  # Local event
clock.update(remote_clock)  # Received message

# Check causality
if clock_a.happens_before(clock_b):
    print("Event A caused Event B")
elif clock_a.concurrent(clock_b):
    print("Events are concurrent - potential conflict")
```

### PBFT Consensus

Byzantine fault tolerant consensus for critical decisions:

```python
from coordination.pbft_consensus import PBFTNode

node = PBFTNode(node_id="1", total_nodes=4)  # Tolerates 1 Byzantine node

# Primary proposes
if node.is_primary():
    msg = node.propose_request({"action": "assign_task", "task_id": "123"})
```

### Agent Coordination

```python
from agents.agent import Agent, AgentCapability

# Create agent with capabilities
agent = Agent(
    agent_id="worker-1",
    capabilities=[
        AgentCapability(name="data-processing", version="1.0"),
        AgentCapability(name="ml-inference", version="2.0")
    ]
)

# Start and coordinate
await agent.start()
await agent.coordinate_with("coordinator-1", {"task": "process_data"})
```

## Testing

```bash
# Run all tests
make test

# Run unit tests only
make test-unit

# Run integration tests (requires Docker)
make test-integration

# Run chaos tests
make test-chaos

# Run load tests
make test-load
```

## Configuration

See `.env.example` for all configuration options:

| Variable | Description | Default |
|----------|-------------|---------|
| `COUCHDB_URL` | CouchDB connection URL | `http://localhost:5984` |
| `NATS_SERVERS` | NATS server addresses | `nats://localhost:4222` |
| `AGENT_HEARTBEAT_INTERVAL` | Heartbeat frequency (seconds) | `10` |
| `PBFT_VIEW_CHANGE_TIMEOUT` | PBFT view change timeout | `30` |

## Performance Targets

| Metric | Target |
|--------|--------|
| Agent discovery latency | < 100ms |
| State synchronization | < 500ms |
| Consensus decision time | < 2s (10 nodes) |
| Message throughput | > 10,000 msgs/sec |
| Byzantine tolerance | f = (N-1)/3 nodes |

## License

MIT License - see LICENSE file for details.
