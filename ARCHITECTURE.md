# Architecture Documentation

## System Overview

This distributed key-value store implements a horizontally scalable, strongly consistent storage system using Raft consensus and consistent hashing.

## Core Components

### 1. Raft Consensus Layer

The system uses Hashicorp's Raft implementation for:
- **Leader Election**: Ensures a single leader handles all writes
- **Log Replication**: Replicates all operations to follower nodes
- **Consistency**: Guarantees strong consistency across the cluster

**Key Files:**
- `internal/raft/fsm.go`: Raft finite state machine implementation

### 2. Consistent Hashing

Implements consistent hashing with virtual nodes for:
- **Sharding**: Distributes keys evenly across nodes
- **Rebalancing**: Minimal data movement when nodes join/leave
- **Replication**: Supports configurable replication factor

**Key Files:**
- `internal/consistenthash/ring.go`: Consistent hash ring implementation

### 3. Write-Ahead Logging (WAL)

Provides durability and fast recovery:
- **Durability**: All operations written to disk before acknowledgment
- **Recovery**: Fast state reconstruction from log entries
- **Segment Rotation**: Automatic log rotation to manage disk usage

**Key Files:**
- `internal/wal/wal.go`: WAL implementation
- `internal/wal/adapter.go`: Adapter for Raft FSM integration

### 4. Key-Value Store

Main store implementation coordinating all components:
- **Request Routing**: Routes requests to appropriate nodes
- **Replication**: Ensures data is replicated across nodes
- **Client API**: gRPC interface for client operations

**Key Files:**
- `internal/store/store.go`: Main store implementation
- `internal/store/grpc_client.go`: gRPC client for inter-node communication

## Data Flow

### Write Operation

1. Client sends Put request via gRPC
2. Server determines responsible node(s) using consistent hashing
3. If local node is responsible:
   - Check if node is Raft leader
   - Create log entry and apply to Raft
   - Raft replicates to followers
   - Write to WAL for durability
   - Update state machine
4. If remote node is responsible:
   - Forward request via gRPC to responsible node
   - Responsible node follows same process

### Read Operation

1. Client sends Get request via gRPC
2. Server determines responsible node(s) using consistent hashing
3. If local node is responsible:
   - Check if node is Raft leader (for consistency)
   - Read from state machine
   - Return value
4. If remote node is responsible:
   - Forward request via gRPC to responsible node

## Fault Tolerance

### Leader Crash

1. Raft detects leader failure
2. New leader election begins
3. New leader recovers state from WAL
4. System continues operating with new leader

### Node Failure

1. Consistent hash ring removes failed node
2. Requests automatically routed to remaining nodes
3. Raft handles log replication with remaining nodes
4. System continues operating with reduced capacity

### Network Partition

1. Raft ensures only majority partition can elect leader
2. Minority partition cannot accept writes
3. When partition heals, logs are synchronized
4. Consistency maintained across partitions

## Performance Optimizations

1. **Batch Operations**: Multiple operations can be batched
2. **Connection Pooling**: Reused gRPC connections between nodes
3. **Read Optimization**: Reads can be served from followers (future enhancement)
4. **Snapshot Compression**: Periodic snapshots reduce log size

## Scaling Considerations

### Horizontal Scaling

- Add nodes dynamically via JoinCluster API
- Consistent hashing automatically rebalances
- Raft cluster membership updated automatically

### Vertical Scaling

- Increase replication factor for higher durability
- Adjust snapshot intervals for performance vs. recovery tradeoff
- Tune Raft timeouts for network conditions

## Monitoring and Observability

### Key Metrics

- Operations per second
- Latency percentiles (p50, p95, p99)
- Raft metrics (leader, term, log index)
- Node health and membership status

### Health Checks

- Liveness: TCP check on gRPC port
- Readiness: Verifies node can serve requests

## Security Considerations

1. **Authentication**: gRPC can use TLS for secure communication
2. **Authorization**: Role-based access control (future enhancement)
3. **Encryption**: Data encryption at rest (future enhancement)

