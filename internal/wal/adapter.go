package wal

import (
	"github.com/distributed-kv-store/internal/raft"
)

// WALAdapter adapts WAL to Raft FSM's WALInterface
type WALAdapter struct {
	wal *WAL
}

// NewWALAdapter creates a new WAL adapter
func NewWALAdapter(wal *WAL) *WALAdapter {
	return &WALAdapter{wal: wal}
}

// Append appends a log entry
func (a *WALAdapter) Append(entry raft.LogEntry) error {
	return a.wal.Append(LogEntry{
		Index:  entry.Index,
		Term:   entry.Term,
		OpType: OperationType(entry.OpType),
		Key:    entry.Key,
		Value:  entry.Value,
	})
}

// ReadAll reads all entries
func (a *WALAdapter) ReadAll() ([]raft.LogEntry, error) {
	entries, err := a.wal.ReadAll()
	if err != nil {
		return nil, err
	}

	result := make([]raft.LogEntry, len(entries))
	for i, e := range entries {
		result[i] = raft.LogEntry{
			Index:  e.Index,
			Term:   e.Term,
			OpType: byte(e.OpType),
			Key:    e.Key,
			Value:  e.Value,
		}
	}
	return result, nil
}

// Truncate truncates the log
func (a *WALAdapter) Truncate(index uint64) error {
	return a.wal.Truncate(index)
}

// LastIndex returns the last index
func (a *WALAdapter) LastIndex() uint64 {
	return a.wal.LastIndex()
}

// LastTerm returns the last term
func (a *WALAdapter) LastTerm() uint64 {
	return a.wal.LastTerm()
}

// Close closes the WAL
func (a *WALAdapter) Close() error {
	return a.wal.Close()
}

