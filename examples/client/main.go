package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"time"

	"github.com/distributed-kv-store/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

var (
	serverAddr = flag.String("server", "localhost:9090", "Server address")
)

func main() {
	flag.Parse()

	// Connect to server
	conn, err := grpc.Dial(*serverAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("Failed to connect: %v", err)
	}
	defer conn.Close()

	client := proto.NewKeyValueStoreClient(conn)

	// Example operations
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Put operation
	fmt.Println("Putting key 'hello' with value 'world'...")
	putResp, err := client.Put(ctx, &proto.PutRequest{
		Key:   "hello",
		Value: "world",
	})
	if err != nil {
		log.Fatalf("Put failed: %v", err)
	}
	fmt.Printf("Put success: %v\n", putResp.Success)

	// Get operation
	fmt.Println("\nGetting key 'hello'...")
	getResp, err := client.Get(ctx, &proto.GetRequest{
		Key: "hello",
	})
	if err != nil {
		log.Fatalf("Get failed: %v", err)
	}
	if getResp.Found {
		fmt.Printf("Value: %s\n", getResp.Value)
	} else {
		fmt.Println("Key not found")
	}

	// Delete operation
	fmt.Println("\nDeleting key 'hello'...")
	deleteResp, err := client.Delete(ctx, &proto.DeleteRequest{
		Key: "hello",
	})
	if err != nil {
		log.Fatalf("Delete failed: %v", err)
	}
	fmt.Printf("Delete success: %v\n", deleteResp.Success)

	// Verify deletion
	fmt.Println("\nGetting key 'hello' after deletion...")
	getResp2, err := client.Get(ctx, &proto.GetRequest{
		Key: "hello",
	})
	if err != nil {
		log.Fatalf("Get failed: %v", err)
	}
	if getResp2.Found {
		fmt.Printf("Value still exists: %s\n", getResp2.Value)
	} else {
		fmt.Println("Key successfully deleted")
	}
}

