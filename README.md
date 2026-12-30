# RaftKV

### Fault-Tolerant Distributed Key-Value Store Built from Scratch in Go

RaftKV is a distributed key-value store implemented in Go, combining a custom **Raft consensus algorithm** with a persistent **LSM-tree storage engine**.

It explores the core challenges of distributed systems engineering, including leader election, replicated state management, durable storage, crash recovery, and coordination between distributed nodes.

The system exposes client and inter-node APIs through **gRPC and Protocol Buffers** and supports multi-node deployment using Docker Compose.

---

## Architecture

RaftKV follows a distributed architecture in which each node runs an independent Raft instance, KV service, and local storage engine.

### High-Level Architecture

```mermaid
flowchart TB
    C["Client Application"]

    subgraph Cluster["RaftKV - Distributed Cluster"]
        direction LR

        subgraph N1["Node 1 - Leader"]
            KV1["KV Service"]
            R1["Raft Consensus"]
            S1["LSM Storage"]
            KV1 --> R1
            R1 --> S1
        end

        subgraph N2["Node 2 - Follower"]
            KV2["KV Service"]
            R2["Raft Consensus"]
            S2["LSM Storage"]
            KV2 --> R2
            R2 --> S2
        end

        subgraph N3["Node 3 - Follower"]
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

    C -->|"gRPC / Protobuf"| KV1
    C -.->|"gRPC"| KV2
    C -.->|"gRPC"| KV3
```

**Core Components**

| Component | Responsibility |
|---|---|
| KV Service | Handles client PUT, GET and DELETE requests |
| Raft Consensus | Leader election, log replication and commit coordination |
| Raft Log | Maintains replicated commands across nodes |
| WAL | Records local storage mutations for crash recovery |
| MemTable | Maintains recent entries in sorted memory |
| SSTables | Stores persistent sorted key-value data |
| Bloom Filter | Reduces unnecessary SSTable lookups |
| Compaction | Merges SSTables and removes obsolete entries |
| gRPC Transport | Handles inter-node Raft communication |

### Raft Node Lifecycle

```mermaid
stateDiagram-v2
    [*] --> Follower
    Follower --> Candidate: Election timeout
    Candidate --> Leader: Majority votes
    Candidate --> Follower: Higher term / valid leader
    Leader --> Follower: Higher term discovered
    Leader --> Leader: Heartbeats and replication
```

---

## Request Workflows

### 1. Write Workflow - PUT / DELETE

All write operations are coordinated by the Raft leader.

```mermaid
flowchart TD
    A["Client sends PUT / DELETE"] --> B["KV Service"]
    B --> C{"Is node leader?"}
    C -->|No| D["Return leader hint"]
    C -->|Yes| E["Encode command"]
    E --> F["Append command to Raft log"]
    F --> G["Replicate using AppendEntries"]
    G --> H{"Majority replicated?"}
    H -->|No| I["Retry / wait for replication"]
    I --> G
    H -->|Yes| J["Advance commit index"]
    J --> K["Apply committed command"]
    K --> L["Update local storage"]
    L --> M["Return success to client"]
```

**Write Sequence**

1. Client submits a PUT or DELETE request.
2. The request is sent to a KV service on the cluster.
3. The leader appends the command to its Raft log.
4. The leader replicates the entry to followers using AppendEntries RPC.
5. Once a majority acknowledges replication, the entry becomes committed.
6. The committed command is applied to the state machine and local storage.
7. The client receives a successful response.

**Request Deduplication**

RaftKV uses ClientID and sequence numbers to identify repeated requests.

- Each client request carries a client identifier and sequence number.
- Previously applied requests are detected during command application.
- Duplicate requests are prevented from being applied again during normal operation.

### 2. Linearizable Read Workflow

RaftKV implements **ReadIndex** to coordinate reads without appending a new Raft log entry for every GET.

```mermaid
flowchart TD
    A["Client sends GET"] --> B["KV Service"]
    B --> C["Leader initiates ReadIndex"]
    C --> D["Confirm leadership with quorum"]
    D --> E{"Quorum confirmed?"}
    E -->|No| F["Return error"]
    E -->|Yes| G["Obtain committed index"]
    G --> H["Wait until applied index reaches read index"]
    H --> I["Read from local storage"]
    I --> J["Return value to client"]
```

**Read Sequence**

1. Client submits a GET request.
2. The leader confirms its authority using a quorum.
3. ReadIndex returns a safe committed log index.
4. The node waits until its state machine has applied that index.
5. The value is fetched from local storage and returned.

ReadIndex is designed to provide linearizable reads without requiring a new Raft log entry for every GET. Formal linearizability verification using Porcupine remains a planned improvement.

### 3. LSM-Tree Storage Workflow

```mermaid
flowchart TD
    A["Write Operation"] --> B["WAL Append"]
    B --> C["fsync"]
    C --> D["Update MemTable"]
    D --> E{"Flush Required?"}
    E -->|No| F["Continue Serving Requests"]
    E -->|Yes| G["Flush Sorted Entries"]
    G --> H["Create SSTable"]
    H --> I["Build Sparse Index and Bloom Filter"]
    I --> J["Persist SSTable"]
    J --> K["Compaction"]
    K --> L["Merged SSTables"]
```

**Storage Components**

- **WAL:** Records storage mutations durably before updating the MemTable.
- **MemTable:** Maintains recent entries in sorted order using a skip list.
- **SSTables:** Store sorted persistent key-value records.
- **Sparse Index:** Helps locate relevant SSTable blocks efficiently.
- **Bloom Filters:** Identify SSTables that are unlikely to contain a requested key.
- **Compaction:** Merges SSTables, resolves outdated values and handles tombstones.

**Read Path**

1. Search the MemTable first.
2. If the key is absent, check SSTables from newest to oldest.
3. Use Bloom filters to avoid unnecessary SSTable lookups.
4. Use the sparse index to locate the relevant block.
5. Return the newest matching value or report that the key does not exist.

---

## Key Features

### Raft Consensus

- Custom Raft implementation from scratch.
- Leader election with randomized election timeouts.
- Log replication using AppendEntries RPC.
- Majority-based commit mechanism.
- Persistent `currentTerm`, `votedFor`, and log state.
- Higher-term handling and automatic leader failover.

### LSM-Tree Storage Engine

- Write-Ahead Log with fsync.
- Skip-list-based MemTable.
- Sorted String Tables (SSTables).
- Sparse indexing for SSTable lookups.
- Bloom filters for efficient key lookups.
- Heap-based SSTable compaction.
- Tombstone-based deletion.
- Sorted range scans.

### Distributed KV Operations

- Replicated PUT and DELETE operations.
- ReadIndex-based linearizable read mechanism.
- Duplicate-request detection using ClientID and sequence numbers.
- gRPC-based client and inter-node APIs.

### Deployment

- Three-node Raft cluster.
- Dockerized deployment using Docker Compose.
- Persistent node data using Docker volumes.

---

## Benchmarks

Measurements collected on a local WSL2 Linux environment.

### Storage Read Latency

Warm-cache storage benchmark results, using the median across five runs.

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

### Benchmark Notes

- **Environment:** AMD Ryzen 3 3250U, WSL2 Linux/amd64, native WSL filesystem.
- **Storage benchmarks:** Median results across five runs; SSTable reads are served from the warm OS page cache.
- **Failover environment:** Three nodes running on a single machine over loopback gRPC.
- **Election timeout:** Randomized between 800 and 1200 ms.
- **Election measurement:** Time from initiating old-leader shutdown until a surviving node is observed as leader.
- **Write recovery:** Time from initiating old-leader shutdown until the first successful client PUT.
- **Worst-case recovery:** Approximately 2.7 seconds, observed during trials with split-vote retries (3 of 20 trials).
- Write throughput is not reported; these local measurements are not intended to represent production disk performance.

---

## Failure Testing

Tested through multi-node integration tests and manual failure scenarios:

- Leader failure and re-election.
- Node restart and recovery.
- Simulated network partition and healing using in-memory transport.
- Log replication after network recovery.
- Acknowledged-write survival in tested failover scenarios.
- Client write recovery after leader failure.

Formal linearizability verification and automated network-level chaos testing remain future improvements.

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

## Limitations and Roadmap

- [ ] Raft log compaction with snapshots and InstallSnapshot.
- [ ] Dynamic cluster membership changes.
- [ ] Automated network fault injection and chaos testing.
- [ ] Formal linearizability checking using Porcupine.
- [ ] Prometheus metrics and Grafana dashboards.
- [ ] Five-node cluster deployment and evaluation.

---

## Engineering Goals

RaftKV was built to explore distributed systems engineering by implementing consensus, persistent storage, replication, and failure recovery without relying on an existing Raft implementation.

The project focuses on understanding how distributed nodes coordinate, maintain consistent state, and recover from failures.

---

## Author

**Ashwani Kumar**

[GitHub](https://github.com/Ashwani-riser)
