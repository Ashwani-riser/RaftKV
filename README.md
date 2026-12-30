# RaftKV

### Fault-Tolerant Distributed Key-Value Store Built from Scratch in Go

RaftKV is a distributed key-value store implemented in Go, combining a custom **Raft consensus algorithm** with a persistent **LSM-tree storage engine**.

The system provides replicated key-value operations, leader election, majority-based log commitment, crash recovery, and linearizable reads using Raft's ReadIndex mechanism.

It uses gRPC and Protocol Buffers for client and inter-node communication and supports multi-node deployment through Docker Compose.

---

## Architecture

RaftKV follows a distributed architecture in which each node runs an independent Raft instance, KV service, and persistent storage engine.

### High-Level Architecture

```mermaid
flowchart TB
    Client["Client Application"]

    subgraph Cluster["RaftKV Distributed Cluster"]
        direction LR

        subgraph N1["Node 1"]
            KV1["KV Service"]
            R1["Raft Consensus"]
            S1["LSM Storage"]
            KV1 --> R1
            R1 --> S1
        end

        subgraph N2["Node 2"]
            KV2["KV Service"]
            R2["Raft Consensus"]
            S2["LSM Storage"]
            KV2 --> R2
            R2 --> S2
        end

        subgraph N3["Node 3"]
            KV3["KV Service"]
            R3["Raft Consensus"]
            S3["LSM Storage"]
            KV3 --> R3
            R3 --> S3
        end

        R1 <-->|"Raft RPC"| R2
        R2 <-->|"Raft RPC"| R3
        R1 <-->|"Raft RPC"| R3
    end

    Client -->|"gRPC / Protobuf"| KV1
    Client -.->|"gRPC"| KV2
    Client -.->|"gRPC"| KV3
```

**Core components:**

| Component | Responsibility |
|---|---|
| KV Service | Handles client PUT, GET and DELETE requests |
| Raft Consensus | Leader election, log replication and commit coordination |
| WAL | Durable recording of storage operations |
| MemTable | In-memory ordered data structure |
| SSTables | Persistent sorted key-value data |
| Bloom Filter | Reduces unnecessary SSTable lookups |
| Compaction | Merges SSTables and removes obsolete entries |
| gRPC Transport | Inter-node Raft communication |

### Raft Node Lifecycle

```mermaid
stateDiagram-v2
    [*] --> Follower
    Follower --> Candidate: Election timeout
    Candidate --> Leader: Majority votes
    Candidate --> Follower: Higher term / valid leader
    Leader --> Follower: Higher term discovered
    Leader --> Leader: Heartbeat and replication
```

---

## Request Workflows

### 1. Write Workflow (PUT / DELETE)

All write operations are coordinated by the Raft leader.

```mermaid
flowchart TD
    A["Client sends PUT / DELETE"] --> B["KV Service"]
    B --> C{"Is node leader?"}
    C -->|No| D["Return leader hint"]
    C -->|Yes| E["Encode command"]
    E --> F["Append entry to Raft log"]
    F --> G["Replicate using AppendEntries"]
    G --> H{"Majority replicated?"}
    H -->|No| I["Wait for replication"]
    I --> G
    H -->|Yes| J["Advance commit index"]
    J --> K["Apply committed command"]
    K --> L["Update local storage"]
    L --> M["Return success to client"]
```

**Write sequence:**

1. Client submits a PUT or DELETE request to a KV service.
2. The request is forwarded through the Raft leader.
3. The leader appends the command to its Raft log.
4. The log entry is replicated to follower nodes using AppendEntries.
5. Once a majority acknowledges replication, the entry becomes committed.
6. The committed command is applied to the state machine and local storage.
7. The client receives a successful response.

### 2. Linearizable Read Workflow

RaftKV uses **ReadIndex** to coordinate reads without appending a new log entry for every GET.

```mermaid
flowchart TD
    A["Client sends GET"] --> B["KV Service"]
    B --> C["Leader validates ReadIndex"]
    C --> D["Confirm leadership with quorum"]
    D --> E{"Quorum confirmed?"}
    E -->|No| F["Return error"]
    E -->|Yes| G["Obtain committed index"]
    G --> H["Wait until applied index reaches read index"]
    H --> I["Read from local storage"]
    I --> J["Return value to client"]
```

**Read sequence:**

1. Client sends a GET request.
2. The leader confirms its authority with a quorum.
3. ReadIndex returns a safe committed log index.
4. The node waits until its state machine has applied that index.
5. The value is fetched from local storage and returned.

This provides linearizable read semantics without requiring a new Raft log entry for each read.

### 3. LSM-Tree Storage Workflow

```mermaid
flowchart TD
    A["Write Operation"] --> B["WAL Append"]
    B --> C["fsync"]
    C --> D["MemTable (Skip List)"]
    D --> E{"MemTable Full?"}
    E -->|No| F["Continue Serving Requests"]
    E -->|Yes| G["Flush Sorted Data"]
    G --> H["Create SSTable"]
    H --> I["Build Index and Bloom Filter"]
    I --> J["Persist SSTable"]
    J --> K["Compaction"]
    K --> L["Merged SSTables"]
```

**Storage components:**

- **WAL:** Records mutations durably before updating the MemTable.
- **MemTable:** Maintains recent entries in sorted order using a skip list.
- **SSTables:** Store sorted persistent key-value records.
- **Bloom Filters:** Help identify SSTables that are unlikely to contain a key.
- **Compaction:** Merges SSTables, resolves outdated values and handles tombstones.

---

## Key Features

### Raft Consensus

- Custom Raft implementation from scratch.
- Leader election with randomized election timeouts.
- Log replication through AppendEntries RPC.
- Majority-based commit mechanism.
- Persistent `currentTerm`, `votedFor`, and log state.
- Higher-term handling and automatic leader failover.

### LSM-Tree Storage Engine

- Write-Ahead Log (WAL) with fsync.
- Skip-list-based MemTable.
- Sorted String Tables (SSTables).
- Sparse indexing for SSTable lookups.
- Bloom filters for efficient key lookups.
- Heap-based SSTable compaction.
- Tombstone-based deletion.
- Sorted range scans.

### Distributed KV Operations

- Replicated PUT and DELETE operations.
- Linearizable reads using Raft ReadIndex.
- Duplicate-request detection using ClientID and sequence numbers.
- gRPC-based client and inter-node APIs.

### Deployment

- Three-node Raft cluster.
- Dockerized deployment using Docker Compose.
- Persistent node data using Docker volumes.

---

## Benchmarks

Measurements collected on a local WSL2 Linux environment using warm-cache storage benchmarks.

### Storage Read Latency

| Operation | Metric | Latency |
|---|---|---:|
| MemTable GET | p99 | ~0.3 µs |
| SSTable GET | p50 | ~15 µs |
| SSTable GET | p99 | ~90 µs |

### Leader Failover

Measured across 20 trials on a three-node gRPC cluster.

| Metric | Result |
|---|---:|
| Median election time | ~0.94 s |
| Median write recovery | ~1.04 s |
| Worst-case write recovery | ~2.7 s |

All 20 failover trials completed successfully.

---

## Failure Testing

Tested distributed behavior through multi-node integration and manual failure scenarios:

- Leader failure and re-election.
- Node restart and recovery.
- Log replication after network recovery.
- Network partition and healing.
- Acknowledged-write survival during tested failover scenarios.
- Recovery of client write operations after leader failure.

---

## Tech Stack

| Category | Technologies |
|---|---|
| Language | Go |
| Consensus | Custom Raft |
| Storage Engine | LSM-Tree, WAL, Skip List, SSTables |
| Communication | gRPC, Protocol Buffers |
| Deployment | Docker, Docker Compose |
| Testing | Go Testing, Race Detector, Integration Tests |
| Environment | Linux / WSL2 |

---

## Getting Started

### Prerequisites

- Go
- Docker
- Docker Compose

### Clone Repository

```bash
git clone https://github.com/Ashwani-riser/RaftKV.git
cd RaftKV
```

### Build and Start Cluster

```bash
docker compose build
docker compose up -d
```

### Check Running Containers

```bash
docker compose ps
```

### View Node Logs

```bash
docker compose logs -f
```

### Stop Cluster

```bash
docker compose down
```

---

## Running Tests

Run all tests:

```bash
go test ./...
```

Run tests with race detection:

```bash
go test -race ./...
```

Build the project:

```bash
go build ./...
```

---

## Project Structure

```text
RaftKV/
├── api/
│   └── raftpb/
├── cmd/
│   └── raftkv/
├── internal/
│   ├── kv/
│   ├── raft/
│   ├── storage/
│   └── wal/
├── proto/
│   └── raft.proto
├── docker-compose.yml
├── Dockerfile
├── go.mod
└── go.sum
```

---

## Engineering Goals

RaftKV explores the core challenges of distributed systems engineering by implementing consensus, persistent storage, replication, and failure recovery without relying on an existing Raft implementation.

The project focuses on understanding how distributed nodes coordinate, maintain consistent state, and recover from failures.

## Author

**Ashwani Kumar**

[GitHub](https://github.com/Ashwani-riser)
