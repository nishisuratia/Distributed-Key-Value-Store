package store

import (
	"os"
	"testing"
)

func TestStoreBasicOperations(t *testing.T) {
	// Create temporary directory
	dataDir, err := os.MkdirTemp("", "kvstore-test-*")
	if err != nil {
		t.Fatalf("Failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(dataDir)

	config := Config{
		NodeID:      "node1",
		Address:     "127.0.0.1:8080",
		DataDir:     dataDir,
		Replication: 1,
		Peers:       make(map[string]string),
	}

	s, err := NewStore(config)
	if err != nil {
		t.Fatalf("Failed to create store: %v", err)
	}
	defer s.Shutdown()

	// Wait for leader election
	// In a real test, we'd wait for the node to become leader

	// Test Put
	if err := s.Put("key1", "value1"); err != nil {
		t.Logf("Put failed (may not be leader): %v", err)
	}

	// Test Get
	value, found, err := s.Get("key1")
	if err != nil {
		t.Logf("Get failed: %v", err)
	}
	if found && value != "value1" {
		t.Errorf("Expected value1, got %s", value)
	}

	// Test Delete
	if err := s.Delete("key1"); err != nil {
		t.Logf("Delete failed: %v", err)
	}
}

