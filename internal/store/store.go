package store

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/distributed-kv-store/internal/consistenthash"
	raftfsm "github.com/distributed-kv-store/internal/raft"
	"github.com/distributed-kv-store/internal/wal"
	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb"
	"google.golang.org/grpc"
)

// Store represents the distributed key-value store
type Store struct {
	mu            sync.RWMutex
	nodeID        string
	address       string
	raft          *raft.Raft
	fsm           *raftfsm.FSM
	hashRing      *consistenthash.Ring
	replication   int
	peers         map[string]string // nodeID -> address
	grpcServer    *grpc.Server
	clientConn    map[string]*grpc.ClientConn // nodeID -> connection
	clientConnMu  sync.RWMutex
}

// Config holds configuration for the store
type Config struct {
	NodeID      string
	Address     string
	DataDir     string
	Replication int
	Peers       map[string]string
}

// NewStore creates a new store instance
func NewStore(config Config) (*Store, error) {
	// Create WAL
	walInstance, err := wal.NewWAL(config.DataDir, 100*1024*1024, 10) // 100MB segments, keep 10
	if err != nil {
		return nil, fmt.Errorf("failed to create WAL: %w", err)
	}

	// Create WAL adapter
	walAdapter := wal.NewWALAdapter(walInstance)

	// Create FSM
	fsmInstance := raftfsm.NewFSM(walAdapter)

	// Create Raft configuration
	raftConfig := raft.DefaultConfig()
	raftConfig.LocalID = raft.ServerID(config.NodeID)
	raftConfig.SnapshotInterval = 30 * time.Second
	raftConfig.SnapshotThreshold = 1000

	// Create Raft transport
	addr, err := net.ResolveTCPAddr("tcp", config.Address)
	if err != nil {
		return nil, fmt.Errorf("failed to resolve address: %w", err)
	}

	transport, err := raft.NewTCPTransport(config.Address, addr, 3, 10*time.Second, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to create transport: %w", err)
	}

	// Create log store
	logStore, err := raftboltdb.NewBoltStore(fmt.Sprintf("%s/raft.db", config.DataDir))
	if err != nil {
		return nil, fmt.Errorf("failed to create log store: %w", err)
	}

	// Create stable store
	stableStore, err := raftboltdb.NewBoltStore(fmt.Sprintf("%s/stable.db", config.DataDir))
	if err != nil {
		return nil, fmt.Errorf("failed to create stable store: %w", err)
	}

	// Create snapshot store
	snapshotStore, err := raft.NewFileSnapshotStore(config.DataDir, 3, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to create snapshot store: %w", err)
	}

	// Create Raft instance
	raftInstance, err := raft.NewRaft(raftConfig, fsmInstance, logStore, stableStore, snapshotStore, transport)
	if err != nil {
		return nil, fmt.Errorf("failed to create Raft: %w", err)
	}

	// Create consistent hash ring
	hashRing := consistenthash.NewRing(150) // 150 virtual nodes per physical node
	hashRing.Add(config.NodeID)

	store := &Store{
		nodeID:      config.NodeID,
		address:     config.Address,
		raft:        raftInstance,
		fsm:         fsmInstance,
		hashRing:    hashRing,
		replication: config.Replication,
		peers:       make(map[string]string),
		clientConn:  make(map[string]*grpc.ClientConn),
	}

	// Add peers to hash ring
	for nodeID, addr := range config.Peers {
		store.peers[nodeID] = addr
		hashRing.Add(nodeID)
	}

	return store, nil
}

// Get retrieves a value by key
func (s *Store) Get(key string) (string, bool, error) {
	// Determine which node(s) should handle this key
	nodes := s.hashRing.GetN(key, s.replication)

	// Try to get from local node first if we're responsible
	isLocal := false
	for _, nodeID := range nodes {
		if nodeID == s.nodeID {
			isLocal = true
			break
		}
	}

	if isLocal {
		// Check if we're the leader
		if s.raft.State() != raft.Leader {
			return "", false, fmt.Errorf("not the leader")
		}

		value, ok := s.fsm.Get(key)
		return value, ok, nil
	}

	// Forward to responsible node
	if len(nodes) > 0 {
		return s.forwardGet(nodes[0], key)
	}

	return "", false, fmt.Errorf("no nodes available")
}

// Put stores a key-value pair
func (s *Store) Put(key, value string) error {
	// Determine which node(s) should handle this key
	nodes := s.hashRing.GetN(key, s.replication)

	// Check if we're responsible
	isLocal := false
	for _, nodeID := range nodes {
		if nodeID == s.nodeID {
			isLocal = true
			break
		}
	}

	if isLocal {
		// Check if we're the leader
		if s.raft.State() != raft.Leader {
			return fmt.Errorf("not the leader")
		}

		// Create log entry
		entry := raftfsm.LogEntry{
			OpType: 0, // Put
			Key:    key,
			Value:  value,
		}

		data, err := json.Marshal(entry)
		if err != nil {
			return fmt.Errorf("failed to marshal entry: %w", err)
		}

		// Apply to Raft
		future := s.raft.Apply(data, 5*time.Second)
		if err := future.Error(); err != nil {
			return fmt.Errorf("failed to apply: %w", err)
		}

		return nil
	}

	// Forward to responsible node
	if len(nodes) > 0 {
		return s.forwardPut(nodes[0], key, value)
	}

	return fmt.Errorf("no nodes available")
}

// Delete removes a key
func (s *Store) Delete(key string) error {
	// Determine which node(s) should handle this key
	nodes := s.hashRing.GetN(key, s.replication)

	// Check if we're responsible
	isLocal := false
	for _, nodeID := range nodes {
		if nodeID == s.nodeID {
			isLocal = true
			break
		}
	}

	if isLocal {
		// Check if we're the leader
		if s.raft.State() != raft.Leader {
			return fmt.Errorf("not the leader")
		}

		// Create log entry
		entry := raftfsm.LogEntry{
			OpType: 1, // Delete
			Key:    key,
		}

		data, err := json.Marshal(entry)
		if err != nil {
			return fmt.Errorf("failed to marshal entry: %w", err)
		}

		// Apply to Raft
		future := s.raft.Apply(data, 5*time.Second)
		if err := future.Error(); err != nil {
			return fmt.Errorf("failed to apply: %w", err)
		}

		return nil
	}

	// Forward to responsible node
	if len(nodes) > 0 {
		return s.forwardDelete(nodes[0], key)
	}

	return fmt.Errorf("no nodes available")
}

// forwardGet, forwardPut, forwardDelete are implemented in grpc_client.go

// JoinCluster adds a node to the cluster
func (s *Store) JoinCluster(nodeID, address string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	// Add to peers
	s.peers[nodeID] = address
	s.hashRing.Add(nodeID)

	// Add to Raft cluster
	future := s.raft.AddVoter(raft.ServerID(nodeID), raft.ServerAddress(address), 0, 0)
	return future.Error()
}

// LeaveCluster removes a node from the cluster
func (s *Store) LeaveCluster(nodeID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	// Remove from peers
	delete(s.peers, nodeID)
	s.hashRing.Remove(nodeID)

	// Remove from Raft cluster
	future := s.raft.RemoveServer(raft.ServerID(nodeID), 0, 0)
	return future.Error()
}

// IsLeader checks if this node is the leader
func (s *Store) IsLeader() bool {
	return s.raft.State() == raft.Leader
}

// Shutdown gracefully shuts down the store
func (s *Store) Shutdown() error {
	// Close gRPC server
	if s.grpcServer != nil {
		s.grpcServer.GracefulStop()
	}

	// Close client connections
	s.clientConnMu.Lock()
	for _, conn := range s.clientConn {
		conn.Close()
	}
	s.clientConnMu.Unlock()

	// Shutdown Raft
	future := s.raft.Shutdown()
	return future.Error()
}
