package wal

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
)

// OperationType represents the type of operation
type OperationType byte

const (
	OpPut OperationType = iota
	OpDelete
)

// LogEntry represents a single log entry
type LogEntry struct {
	Index    uint64
	Term     uint64
	OpType   OperationType
	Key      string
	Value    string
	Checksum uint32
}

// WAL implements write-ahead logging for durability
type WAL struct {
	mu          sync.Mutex
	file        *os.File
	filePath    string
	lastIndex   uint64
	lastTerm    uint64
	segmentSize int64
	maxSegments int
}

// NewWAL creates a new WAL instance
func NewWAL(dataDir string, segmentSize int64, maxSegments int) (*WAL, error) {
	if err := os.MkdirAll(dataDir, 0755); err != nil {
		return nil, fmt.Errorf("failed to create WAL directory: %w", err)
	}

	walPath := filepath.Join(dataDir, "wal.log")
	file, err := os.OpenFile(walPath, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0644)
	if err != nil {
		return nil, fmt.Errorf("failed to open WAL file: %w", err)
	}

	wal := &WAL{
		file:        file,
		filePath:    walPath,
		segmentSize: segmentSize,
		maxSegments: maxSegments,
	}

	// Recover last index and term from existing log
	if err := wal.recover(); err != nil {
		file.Close()
		return nil, fmt.Errorf("failed to recover WAL: %w", err)
	}

	return wal, nil
}

// Append appends a log entry to the WAL
func (w *WAL) Append(entry LogEntry) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	entry.Index = w.lastIndex + 1
	entry.Term = w.lastTerm
	entry.Checksum = w.computeChecksum(entry)

	data, err := w.encodeEntry(entry)
	if err != nil {
		return fmt.Errorf("failed to encode entry: %w", err)
	}

	// Write entry length (4 bytes) + entry data
	length := uint32(len(data))
	if err := binary.Write(w.file, binary.BigEndian, length); err != nil {
		return fmt.Errorf("failed to write entry length: %w", err)
	}

	if _, err := w.file.Write(data); err != nil {
		return fmt.Errorf("failed to write entry: %w", err)
	}

	// Sync to disk for durability
	if err := w.file.Sync(); err != nil {
		return fmt.Errorf("failed to sync WAL: %w", err)
	}

	w.lastIndex = entry.Index
	w.lastTerm = entry.Term

	// Rotate if segment size exceeded
	if stat, err := w.file.Stat(); err == nil {
		if stat.Size() >= w.segmentSize {
			return w.rotate()
		}
	}

	return nil
}

// ReadAll reads all entries from the WAL
func (w *WAL) ReadAll() ([]LogEntry, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	// Reset file pointer to beginning
	if _, err := w.file.Seek(0, io.SeekStart); err != nil {
		return nil, fmt.Errorf("failed to seek: %w", err)
	}

	var entries []LogEntry
	for {
		var length uint32
		if err := binary.Read(w.file, binary.BigEndian, &length); err != nil {
			if err == io.EOF {
				break
			}
			return nil, fmt.Errorf("failed to read entry length: %w", err)
		}

		data := make([]byte, length)
		if _, err := io.ReadFull(w.file, data); err != nil {
			return nil, fmt.Errorf("failed to read entry data: %w", err)
		}

		entry, err := w.decodeEntry(data)
		if err != nil {
			return nil, fmt.Errorf("failed to decode entry: %w", err)
		}

		// Verify checksum
		if entry.Checksum != w.computeChecksum(entry) {
			return nil, fmt.Errorf("checksum mismatch for entry %d", entry.Index)
		}

		entries = append(entries, entry)
	}

	return entries, nil
}

// Truncate truncates the log up to (and including) the given index
func (w *WAL) Truncate(index uint64) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	entries, err := w.ReadAll()
	if err != nil {
		return err
	}

	// Find entries after the truncation point
	var keepEntries []LogEntry
	for _, entry := range entries {
		if entry.Index > index {
			keepEntries = append(keepEntries, entry)
		}
	}

	// Close current file
	w.file.Close()

	// Create new file
	file, err := os.OpenFile(w.filePath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0644)
	if err != nil {
		return fmt.Errorf("failed to create new WAL file: %w", err)
	}
	w.file = file

	// Write kept entries
	for _, entry := range keepEntries {
		data, err := w.encodeEntry(entry)
		if err != nil {
			return err
		}
		binary.Write(w.file, binary.BigEndian, uint32(len(data)))
		w.file.Write(data)
	}

	if err := w.file.Sync(); err != nil {
		return err
	}

	// Update last index/term
	if len(keepEntries) > 0 {
		last := keepEntries[len(keepEntries)-1]
		w.lastIndex = last.Index
		w.lastTerm = last.Term
	} else {
		w.lastIndex = index
	}

	return nil
}

// LastIndex returns the last log index
func (w *WAL) LastIndex() uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.lastIndex
}

// LastTerm returns the last log term
func (w *WAL) LastTerm() uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.lastTerm
}

// Close closes the WAL file
func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.file.Close()
}

// encodeEntry encodes a log entry to bytes
func (w *WAL) encodeEntry(entry LogEntry) ([]byte, error) {
	type entryJSON struct {
		Index  uint64
		Term   uint64
		OpType byte
		Key    string
		Value  string
	}

	e := entryJSON{
		Index:  entry.Index,
		Term:   entry.Term,
		OpType: byte(entry.OpType),
		Key:    entry.Key,
		Value:  entry.Value,
	}

	return json.Marshal(e)
}

// decodeEntry decodes bytes to a log entry
func (w *WAL) decodeEntry(data []byte) (LogEntry, error) {
	type entryJSON struct {
		Index  uint64
		Term   uint64
		OpType byte
		Key    string
		Value  string
	}

	var e entryJSON
	if err := json.Unmarshal(data, &e); err != nil {
		return LogEntry{}, err
	}

	return LogEntry{
		Index:  e.Index,
		Term:   e.Term,
		OpType: OperationType(e.OpType),
		Key:    e.Key,
		Value:  e.Value,
	}, nil
}

// computeChecksum computes a simple checksum for an entry
func (w *WAL) computeChecksum(entry LogEntry) uint32 {
	data := fmt.Sprintf("%d:%d:%d:%s:%s", entry.Index, entry.Term, entry.OpType, entry.Key, entry.Value)
	var checksum uint32
	for _, b := range []byte(data) {
		checksum = checksum*31 + uint32(b)
	}
	return checksum
}

// recover recovers the last index and term from the WAL
func (w *WAL) recover() error {
	entries, err := w.ReadAll()
	if err != nil {
		// If file is empty or doesn't exist, start fresh
		w.lastIndex = 0
		w.lastTerm = 0
		return nil
	}

	if len(entries) > 0 {
		last := entries[len(entries)-1]
		w.lastIndex = last.Index
		w.lastTerm = last.Term
	}

	return nil
}

// rotate rotates the WAL file
func (w *WAL) rotate() error {
	// Close current file
	w.file.Close()

	// Rename current file
	backupPath := fmt.Sprintf("%s.%d", w.filePath, w.lastIndex)
	if err := os.Rename(w.filePath, backupPath); err != nil {
		return fmt.Errorf("failed to rename WAL file: %w", err)
	}

	// Create new file
	file, err := os.OpenFile(w.filePath, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0644)
	if err != nil {
		return fmt.Errorf("failed to create new WAL file: %w", err)
	}
	w.file = file

	// Clean up old segments (keep only maxSegments)
	// Implementation would list and delete old segments here
	return nil
}

