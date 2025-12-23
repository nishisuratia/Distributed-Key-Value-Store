package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"

	"github.com/distributed-kv-store/internal/store"
	"github.com/distributed-kv-store/proto"
	"google.golang.org/grpc"
)

var (
	nodeID    = flag.String("node-id", "", "Node ID")
	address   = flag.String("address", ":8080", "Server address")
	dataDir   = flag.String("data-dir", "./data", "Data directory")
	grpcAddr  = flag.String("grpc-addr", ":9090", "gRPC server address")
	replication = flag.Int("replication", 3, "Replication factor")
)

func main() {
	flag.Parse()

	if *nodeID == "" {
		log.Fatal("node-id is required")
	}

	// Create store
	config := store.Config{
		NodeID:      *nodeID,
		Address:     *address,
		DataDir:     *dataDir,
		Replication: *replication,
		Peers:       make(map[string]string),
	}

	kvStore, err := store.NewStore(config)
	if err != nil {
		log.Fatalf("Failed to create store: %v", err)
	}
	defer kvStore.Shutdown()

	// Create gRPC server
	grpcServer := grpc.NewServer()
	kvService := NewKVService(kvStore)
	proto.RegisterKeyValueStoreServer(grpcServer, kvService)

	// Start gRPC server
	lis, err := net.Listen("tcp", *grpcAddr)
	if err != nil {
		log.Fatalf("Failed to listen: %v", err)
	}

	go func() {
		log.Printf("gRPC server listening on %s", *grpcAddr)
		if err := grpcServer.Serve(lis); err != nil {
			log.Fatalf("Failed to serve: %v", err)
		}
	}()

	// Wait for interrupt signal
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)
	<-sigChan

	log.Println("Shutting down...")
	grpcServer.GracefulStop()
}

// KVService implements the gRPC service
type KVService struct {
	proto.UnimplementedKeyValueStoreServer
	store *store.Store
}

func NewKVService(s *store.Store) *KVService {
	return &KVService{store: s}
}

func (s *KVService) Get(ctx context.Context, req *proto.GetRequest) (*proto.GetResponse, error) {
	value, found, err := s.store.Get(req.Key)
	if err != nil {
		return nil, err
	}
	return &proto.GetResponse{
		Value: value,
		Found: found,
	}, nil
}

func (s *KVService) Put(ctx context.Context, req *proto.PutRequest) (*proto.PutResponse, error) {
	err := s.store.Put(req.Key, req.Value)
	if err != nil {
		return &proto.PutResponse{Success: false}, err
	}
	return &proto.PutResponse{Success: true}, nil
}

func (s *KVService) Delete(ctx context.Context, req *proto.DeleteRequest) (*proto.DeleteResponse, error) {
	err := s.store.Delete(req.Key)
	if err != nil {
		return &proto.DeleteResponse{Success: false}, err
	}
	return &proto.DeleteResponse{Success: true}, nil
}

func (s *KVService) JoinCluster(ctx context.Context, req *proto.JoinRequest) (*proto.JoinResponse, error) {
	err := s.store.JoinCluster(req.NodeId, req.Address)
	if err != nil {
		return &proto.JoinResponse{Success: false}, err
	}
	return &proto.JoinResponse{Success: true}, nil
}

func (s *KVService) LeaveCluster(ctx context.Context, req *proto.LeaveRequest) (*proto.LeaveResponse, error) {
	err := s.store.LeaveCluster(req.NodeId)
	if err != nil {
		return &proto.LeaveResponse{Success: false}, err
	}
	return &proto.LeaveResponse{Success: true}, nil
}

