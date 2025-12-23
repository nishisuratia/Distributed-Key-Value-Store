package raft

import (
	"encoding/json"
	"fmt"
	"io"
	"sync"

	"github.com/hashicorp/raft"
)

// FSM implements the Raft finite state machine for the key-value store
type FSM struct {
	mu    sync.RWMutex
	data  map[string]string
	wal   WALInterface
}

// WALInterface defines the interface for write-ahead logging
type WALInterface interface {
	Append(entry LogEntry) error
	ReadAll() ([]LogEntry, error)
	Truncate(index uint64) error
	LastIndex() uint64
	LastTerm() uint64
	Close() error
}

// LogEntry represents a log entry
type LogEntry struct {
	Index  uint64
	Term   uint64
	OpType byte
	Key    string
	Value  string
}

// NewFSM creates a new FSM instance
func NewFSM(wal WALInterface) *FSM {
	fsm := &FSM{
		data: make(map[string]string),
		wal:  wal,
	}

	// Recover state from WAL
	fsm.recover()
	return fsm
}

// Apply applies a Raft log entry to the FSM
func (f *FSM) Apply(log *raft.Log) interface{} {
	f.mu.Lock()
	defer f.mu.Unlock()

	var entry LogEntry
	if err := json.Unmarshal(log.Data, &entry); err != nil {
		return fmt.Errorf("failed to unmarshal log entry: %w", err)
	}

	entry.Index = log.Index
	entry.Term = log.Term

	// Apply operation
	switch entry.OpType {
	case 0: // Put
		f.data[entry.Key] = entry.Value
	case 1: // Delete
		delete(f.data, entry.Key)
	default:
		return fmt.Errorf("unknown operation type: %d", entry.OpType)
	}

	return nil
}

// Snapshot creates a snapshot of the current state
func (f *FSM) Snapshot() (raft.FSMSnapshot, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()

	data := make(map[string]string)
	for k, v := range f.data {
		data[k] = v
	}

	return &snapshot{data: data}, nil
}

// Restore restores the FSM from a snapshot
func (f *FSM) Restore(reader io.ReadCloser) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.data = make(map[string]string)

	var snapshot map[string]string
	if err := json.NewDecoder(reader).Decode(&snapshot); err != nil {
		return fmt.Errorf("failed to decode snapshot: %w", err)
	}

	f.data = snapshot
	return nil
}

// Get retrieves a value by key
func (f *FSM) Get(key string) (string, bool) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	value, ok := f.data[key]
	return value, ok
}

// recover recovers state from WAL
func (f *FSM) recover() {
	entries, err := f.wal.ReadAll()
	if err != nil {
		return // No WAL entries to recover
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	for _, entry := range entries {
		switch entry.OpType {
		case 0: // Put
			f.data[entry.Key] = entry.Value
		case 1: // Delete
			delete(f.data, entry.Key)
		}
	}
}

// snapshot implements raft.FSMSnapshot
type snapshot struct {
	data map[string]string
}

func (s *snapshot) Persist(sink raft.SnapshotSink) error {
	if err := json.NewEncoder(sink).Encode(s.data); err != nil {
		sink.Cancel()
		return err
	}
	return sink.Close()
}

func (s *snapshot) Release() {}

