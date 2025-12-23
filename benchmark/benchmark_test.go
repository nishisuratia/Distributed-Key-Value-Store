package benchmark

import (
	"context"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/distributed-kv-store/internal/store"
)

func BenchmarkPut(b *testing.B) {
	dataDir, _ := os.MkdirTemp("", "kvstore-bench-*")
	defer os.RemoveAll(dataDir)

	config := store.Config{
		NodeID:      "bench-node",
		Address:     "127.0.0.1:8081",
		DataDir:     dataDir,
		Replication: 1,
		Peers:       make(map[string]string),
	}

	s, err := store.NewStore(config)
	if err != nil {
		b.Fatalf("Failed to create store: %v", err)
	}
	defer s.Shutdown()

	// Wait a bit for initialization
	time.Sleep(100 * time.Millisecond)

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			key := fmt.Sprintf("key%d", i)
			value := fmt.Sprintf("value%d", i)
			if err := s.Put(key, value); err != nil {
				// Ignore errors for benchmark (may not be leader)
				_ = err
			}
			i++
		}
	})
}

func BenchmarkGet(b *testing.B) {
	dataDir, _ := os.MkdirTemp("", "kvstore-bench-*")
	defer os.RemoveAll(dataDir)

	config := store.Config{
		NodeID:      "bench-node",
		Address:     "127.0.0.1:8082",
		DataDir:     dataDir,
		Replication: 1,
		Peers:       make(map[string]string),
	}

	s, err := store.NewStore(config)
	if err != nil {
		b.Fatalf("Failed to create store: %v", err)
	}
	defer s.Shutdown()

	// Pre-populate
	for i := 0; i < 1000; i++ {
		key := fmt.Sprintf("key%d", i)
		value := fmt.Sprintf("value%d", i)
		_ = s.Put(key, value)
	}

	time.Sleep(100 * time.Millisecond)

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			key := fmt.Sprintf("key%d", i%1000)
			_, _, _ = s.Get(key)
			i++
		}
	})
}

func BenchmarkConcurrentOperations(b *testing.B) {
	dataDir, _ := os.MkdirTemp("", "kvstore-bench-*")
	defer os.RemoveAll(dataDir)

	config := store.Config{
		NodeID:      "bench-node",
		Address:     "127.0.0.1:8083",
		DataDir:     dataDir,
		Replication: 1,
		Peers:       make(map[string]string),
	}

	s, err := store.NewStore(config)
	if err != nil {
		b.Fatalf("Failed to create store: %v", err)
	}
	defer s.Shutdown()

	time.Sleep(100 * time.Millisecond)

	var wg sync.WaitGroup
	opsPerGoroutine := b.N / 10
	if opsPerGoroutine == 0 {
		opsPerGoroutine = 1
	}

	b.ResetTimer()
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < opsPerGoroutine; j++ {
				key := fmt.Sprintf("key-%d-%d", id, j)
				value := fmt.Sprintf("value-%d-%d", id, j)
				_ = s.Put(key, value)
				_, _, _ = s.Get(key)
			}
		}(i)
	}
	wg.Wait()
}

// BenchmarkThroughput measures operations per second
func BenchmarkThroughput(b *testing.B) {
	dataDir, _ := os.MkdirTemp("", "kvstore-bench-*")
	defer os.RemoveAll(dataDir)

	config := store.Config{
		NodeID:      "bench-node",
		Address:     "127.0.0.1:8084",
		DataDir:     dataDir,
		Replication: 1,
		Peers:       make(map[string]string),
	}

	s, err := store.NewStore(config)
	if err != nil {
		b.Fatalf("Failed to create store: %v", err)
	}
	defer s.Shutdown()

	time.Sleep(100 * time.Millisecond)

	start := time.Now()
	ops := 0
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		key := fmt.Sprintf("key%d", i)
		value := fmt.Sprintf("value%d", i)
		if err := s.Put(key, value); err == nil {
			ops++
		}
	}

	duration := time.Since(start)
	opsPerSec := float64(ops) / duration.Seconds()

	b.ReportMetric(opsPerSec, "ops/sec")
	fmt.Printf("Throughput: %.2f ops/sec\n", opsPerSec)
}

// BenchmarkLatency measures read latency
func BenchmarkLatency(b *testing.B) {
	dataDir, _ := os.MkdirTemp("", "kvstore-bench-*")
	defer os.RemoveAll(dataDir)

	config := store.Config{
		NodeID:      "bench-node",
		Address:     "127.0.0.1:8085",
		DataDir:     dataDir,
		Replication: 1,
		Peers:       make(map[string]string),
	}

	s, err := store.NewStore(config)
	if err != nil {
		b.Fatalf("Failed to create store: %v", err)
	}
	defer s.Shutdown()

	// Pre-populate
	for i := 0; i < 100; i++ {
		key := fmt.Sprintf("key%d", i)
		value := fmt.Sprintf("value%d", i)
		_ = s.Put(key, value)
	}

	time.Sleep(100 * time.Millisecond)

	b.ResetTimer()
	var totalLatency time.Duration
	successfulReads := 0

	for i := 0; i < b.N; i++ {
		key := fmt.Sprintf("key%d", i%100)
		start := time.Now()
		_, _, err := s.Get(key)
		latency := time.Since(start)
		if err == nil {
			totalLatency += latency
			successfulReads++
		}
	}

	if successfulReads > 0 {
		avgLatency := totalLatency / time.Duration(successfulReads)
		b.ReportMetric(float64(avgLatency.Nanoseconds())/1e6, "ms/op")
		fmt.Printf("Average latency: %v\n", avgLatency)
	}
}

