package store

import (
	"context"
	"fmt"
	"time"

	"github.com/distributed-kv-store/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// getClientConn gets or creates a gRPC client connection to a node
func (s *Store) getClientConn(nodeID string) (proto.KeyValueStoreClient, error) {
	s.clientConnMu.RLock()
	conn, exists := s.clientConn[nodeID]
	s.clientConnMu.RUnlock()

	if exists && conn != nil {
		return proto.NewKeyValueStoreClient(conn), nil
	}

	// Get address
	address, exists := s.peers[nodeID]
	if !exists {
		return nil, fmt.Errorf("node %s not found", nodeID)
	}

	// Create new connection
	s.clientConnMu.Lock()
	defer s.clientConnMu.Unlock()

	// Double check
	if conn, exists := s.clientConn[nodeID]; exists && conn != nil {
		return proto.NewKeyValueStoreClient(conn), nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	conn, err := grpc.DialContext(ctx, address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, fmt.Errorf("failed to dial %s: %w", address, err)
	}

	s.clientConn[nodeID] = conn
	return proto.NewKeyValueStoreClient(conn), nil
}

// forwardGet forwards a Get request to another node
func (s *Store) forwardGet(nodeID, key string) (string, bool, error) {
	client, err := s.getClientConn(nodeID)
	if err != nil {
		return "", false, err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	resp, err := client.Get(ctx, &proto.GetRequest{Key: key})
	if err != nil {
		return "", false, err
	}

	return resp.Value, resp.Found, nil
}

// forwardPut forwards a Put request to another node
func (s *Store) forwardPut(nodeID, key, value string) error {
	client, err := s.getClientConn(nodeID)
	if err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err = client.Put(ctx, &proto.PutRequest{Key: key, Value: value})
	return err
}

// forwardDelete forwards a Delete request to another node
func (s *Store) forwardDelete(nodeID, key string) error {
	client, err := s.getClientConn(nodeID)
	if err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err = client.Delete(ctx, &proto.DeleteRequest{Key: key})
	return err
}

