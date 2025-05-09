package api

import (
	"context"
	"fmt"
	"log"
	"net"
	"sync"

	pb "triarch/triarch-core/proto"

	"go.etcd.io/bbolt"

	"google.golang.org/grpc"
)

const (
	dbFile     = "nodes.db"
	bucketName = "nodes"
)

type Server struct {
	pb.UnimplementedNodeServiceServer
	db *bbolt.DB
	mu sync.Mutex
}

func (s *Server) RegisterNode(ctx context.Context, req *pb.RegisterNodeRequest) (*pb.RegisterNodeResponse, error) {
	log.Printf("[Server] Received registration request from node ID: %s, Address: %s", req.NodeId, req.Address)

	s.mu.Lock()
	defer s.mu.Unlock()

	err := s.db.Update(func(tx *bbolt.Tx) error {
		b := tx.Bucket([]byte(bucketName))
		if b == nil {
			return fmt.Errorf("bucket %s not found", bucketName)
		}
		return b.Put([]byte(req.NodeId), []byte(req.Address))
	})

	if err != nil {
		log.Printf("[Server] Failed to store node: %v", err)
		return &pb.RegisterNodeResponse{
			Success: false,
			Message: fmt.Sprintf("Registration failed: %v", err),
		}, nil
	}

	log.Printf("[Server] Node %s stored successfully in BoltDB", req.NodeId)

	return &pb.RegisterNodeResponse{
		Success: true,
		Message: "Node registered successfully",
	}, nil
}

func (s *Server) Close() {
	s.db.Close()
}

func NewGRPCServer() (*grpc.Server, net.Listener, *Server, error) {
	lis, err := net.Listen("tcp", ":50051")
	if err != nil {
		return nil, nil, nil, err
	}

	// Open BoltDB database (creates file if not exists)
	db, err := bbolt.Open(dbFile, 0600, nil)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("failed to open BoltDB: %v", err)
	}

	// Ensure bucket exists
	err = db.Update(func(tx *bbolt.Tx) error {
		_, err := tx.CreateBucketIfNotExists([]byte(bucketName))
		return err
	})
	if err != nil {
		db.Close()
		return nil, nil, nil, fmt.Errorf("failed to create bucket: %v", err)
	}

	server := &Server{
		db: db,
	}

	grpcServer := grpc.NewServer()
	pb.RegisterNodeServiceServer(grpcServer, server)

	log.Println("[Server] gRPC server ready (BoltDB backend) on port 50051")

	return grpcServer, lis, server, nil
}
