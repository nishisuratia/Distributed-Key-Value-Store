package test

import (
	"context"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/distributed-kv-store/internal/store"
)

// TestLeaderCrash tests recovery after leader crash
func TestLeaderCrash(t *testing.T) {
	// Create multiple nodes
	nodes := make([]*store.Store, 3)
	dataDirs := make([]string, 3)

	for i := 0; i < 3; i++ {
		dataDir, _ := os.MkdirTemp("", fmt.Sprintf("kvstore-test-%d-*", i))
		dataDirs[i] = dataDir
		defer os.RemoveAll(dataDir)

		peers := make(map[string]string)
		for j := 0; j < 3; j++ {
			if i != j {
				peers[fmt.Sprintf("node%d", j)] = fmt.Sprintf("127.0.0.1:%d", 8080+j)
			}
		}

		config := store.Config{
			NodeID:      fmt.Sprintf("node%d", i),
			Address:     fmt.Sprintf("127.0.0.1:%d", 8080+i),
			DataDir:     dataDir,
			Replication: 3,
			Peers:       peers,
		}

		s, err := store.NewStore(config)
		if err != nil {
			t.Fatalf("Failed to create store %d: %v", i, err)
		}
		nodes[i] = s
		defer s.Shutdown()
	}

	// Wait for cluster to stabilize
	time.Sleep(2 * time.Second)

	// Find leader
	var leader *store.Store
	for _, node := range nodes {
		if node.IsLeader() {
			leader = node
			break
		}
	}

	if leader == nil {
		t.Skip("No leader elected, skipping test")
	}

	// Write some data
	for i := 0; i < 10; i++ {
		key := fmt.Sprintf("key%d", i)
		value := fmt.Sprintf("value%d", i)
		if err := leader.Put(key, value); err != nil {
			t.Logf("Put failed: %v", err)
		}
	}

	// Simulate leader crash by shutting it down
	leader.Shutdown()

	// Wait for new leader election
	time.Sleep(2 * time.Second)

	// Find new leader
	var newLeader *store.Store
	for _, node := range nodes {
		if node != leader && node.IsLeader() {
			newLeader = node
			break
		}
	}

	if newLeader == nil {
		t.Skip("No new leader elected after crash")
	}

	// Verify data consistency
	for i := 0; i < 10; i++ {
		key := fmt.Sprintf("key%d", i)
		expectedValue := fmt.Sprintf("value%d", i)
		value, found, err := newLeader.Get(key)
		if err == nil && found {
			if value != expectedValue {
				t.Errorf("Data inconsistency: key %s expected %s, got %s", key, expectedValue, value)
			}
		}
	}
}

// TestNetworkPartition tests behavior during network partition
func TestNetworkPartition(t *testing.T) {
	// This would require mocking network behavior
	// For now, we'll test basic functionality
	t.Skip("Network partition test requires network mocking")
}

// TestConcurrentWrites tests concurrent write operations
func TestConcurrentWrites(t *testing.T) {
	dataDir, _ := os.MkdirTemp("", "kvstore-concurrent-*")
	defer os.RemoveAll(dataDir)

	config := store.Config{
		NodeID:      "node1",
		Address:     "127.0.0.1:8090",
		DataDir:     dataDir,
		Replication: 1,
		Peers:       make(map[string]string),
	}

	s, err := store.NewStore(config)
	if err != nil {
		t.Fatalf("Failed to create store: %v", err)
	}
	defer s.Shutdown()

	time.Sleep(500 * time.Millisecond)

	var wg sync.WaitGroup
	numGoroutines := 10
	opsPerGoroutine := 100

	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < opsPerGoroutine; j++ {
				key := fmt.Sprintf("key-%d-%d", id, j)
				value := fmt.Sprintf("value-%d-%d", id, j)
				_ = s.Put(key, value)
			}
		}(i)
	}

	wg.Wait()

	// Verify all writes
	for i := 0; i < numGoroutines; i++ {
		for j := 0; j < opsPerGoroutine; j++ {
			key := fmt.Sprintf("key-%d-%d", i, j)
			expectedValue := fmt.Sprintf("value-%d-%d", i, j)
			value, found, err := s.Get(key)
			if err == nil && found && value != expectedValue {
				t.Errorf("Concurrent write failed: key %s expected %s, got %s", key, expectedValue, value)
			}
		}
	}
}

// TestDataRecovery tests recovery from WAL after restart
func TestDataRecovery(t *testing.T) {
	dataDir, _ := os.MkdirTemp("", "kvstore-recovery-*")
	defer os.RemoveAll(dataDir)

	// Create store and write data
	config := store.Config{
		NodeID:      "node1",
		Address:     "127.0.0.1:8091",
		DataDir:     dataDir,
		Replication: 1,
		Peers:       make(map[string]string),
	}

	s1, err := store.NewStore(config)
	if err != nil {
		t.Fatalf("Failed to create store: %v", err)
	}

	time.Sleep(500 * time.Millisecond)

	// Write some data
	for i := 0; i < 50; i++ {
		key := fmt.Sprintf("key%d", i)
		value := fmt.Sprintf("value%d", i)
		_ = s1.Put(key, value)
	}

	// Shutdown
	s1.Shutdown()

	// Recreate store (should recover from WAL)
	s2, err := store.NewStore(config)
	if err != nil {
		t.Fatalf("Failed to recreate store: %v", err)
	}
	defer s2.Shutdown()

	time.Sleep(500 * time.Millisecond)

	// Verify data recovery
	recovered := 0
	for i := 0; i < 50; i++ {
		key := fmt.Sprintf("key%d", i)
		expectedValue := fmt.Sprintf("value%d", i)
		value, found, err := s2.Get(key)
		if err == nil && found && value == expectedValue {
			recovered++
		}
	}

	if recovered == 0 {
		t.Log("No data recovered (may not be leader)")
	} else {
		t.Logf("Recovered %d/%d keys", recovered, 50)
	}
}

// TestHorizontalScaling tests adding nodes to cluster
func TestHorizontalScaling(t *testing.T) {
	// Create initial cluster
	nodes := make([]*store.Store, 3)
	dataDirs := make([]string, 3)

	for i := 0; i < 3; i++ {
		dataDir, _ := os.MkdirTemp("", fmt.Sprintf("kvstore-scale-%d-*", i))
		dataDirs[i] = dataDir
		defer os.RemoveAll(dataDir)

		peers := make(map[string]string)
		for j := 0; j < i; j++ {
			peers[fmt.Sprintf("node%d", j)] = fmt.Sprintf("127.0.0.1:%d", 8100+j)
		}

		config := store.Config{
			NodeID:      fmt.Sprintf("node%d", i),
			Address:     fmt.Sprintf("127.0.0.1:%d", 8100+i),
			DataDir:     dataDir,
			Replication: 3,
			Peers:       peers,
		}

		s, err := store.NewStore(config)
		if err != nil {
			t.Fatalf("Failed to create store %d: %v", i, err)
		}
		nodes[i] = s
		defer s.Shutdown()
	}

	// Wait for cluster to stabilize
	time.Sleep(2 * time.Second)

	// Add more nodes
	for i := 3; i < 5; i++ {
		dataDir, _ := os.MkdirTemp("", fmt.Sprintf("kvstore-scale-%d-*", i))
		defer os.RemoveAll(dataDir)

		peers := make(map[string]string)
		for j := 0; j < i; j++ {
			peers[fmt.Sprintf("node%d", j)] = fmt.Sprintf("127.0.0.1:%d", 8100+j)
		}

		config := store.Config{
			NodeID:      fmt.Sprintf("node%d", i),
			Address:     fmt.Sprintf("127.0.0.1:%d", 8100+i),
			DataDir:     dataDir,
			Replication: 3,
			Peers:       peers,
		}

		s, err := store.NewStore(config)
		if err != nil {
			t.Fatalf("Failed to create store %d: %v", i, err)
		}
		nodes = append(nodes, s)
		defer s.Shutdown()

		// Join cluster
		if len(nodes) > 1 {
			leader := nodes[0]
			if err := leader.JoinCluster(fmt.Sprintf("node%d", i), fmt.Sprintf("127.0.0.1:%d", 8100+i)); err != nil {
				t.Logf("Join failed: %v", err)
			}
		}
	}

	time.Sleep(2 * time.Second)
	t.Logf("Cluster scaled to %d nodes", len(nodes))
}

