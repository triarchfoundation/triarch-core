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

// RegisterNode stores node_id and address in BoltDB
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

// ListNodes reads all node_id/address pairs from BoltDB and returns
func (s *Server) ListNodes(ctx context.Context, req *pb.ListNodesRequest) (*pb.ListNodesResponse, error) {
	log.Println("[Server] Received request to list all registered nodes")

	s.mu.Lock()
	defer s.mu.Unlock()

	var nodes []*pb.NodeInfo

	err := s.db.View(func(tx *bbolt.Tx) error {
		b := tx.Bucket([]byte(bucketName))
		if b == nil {
			return fmt.Errorf("bucket %s not found", bucketName)
		}

		return b.ForEach(func(k, v []byte) error {
			nodes = append(nodes, &pb.NodeInfo{
				NodeId:  string(k),
				Address: string(v),
			})
			return nil
		})
	})

	if err != nil {
		log.Printf("[Server] Failed to list nodes: %v", err)
		return &pb.ListNodesResponse{Nodes: []*pb.NodeInfo{}}, nil
	}

	log.Printf("[Server] Found %d nodes", len(nodes))

	return &pb.ListNodesResponse{
		Nodes: nodes,
	}, nil
}

// DeregisterNode removes node_id from BoltDB
func (s *Server) DeregisterNode(ctx context.Context, req *pb.DeregisterNodeRequest) (*pb.DeregisterNodeResponse, error) {
	log.Printf("[Server] Received deregistration request for node ID: %s", req.NodeId)

	s.mu.Lock()
	defer s.mu.Unlock()

	err := s.db.Update(func(tx *bbolt.Tx) error {
		b := tx.Bucket([]byte(bucketName))
		if b == nil {
			return fmt.Errorf("bucket %s not found", bucketName)
		}
		return b.Delete([]byte(req.NodeId))
	})

	if err != nil {
		log.Printf("[Server] Failed to deregister node: %v", err)
		return &pb.DeregisterNodeResponse{
			Success: false,
			Message: fmt.Sprintf("Deregistration failed: %v", err),
		}, nil
	}

	log.Printf("[Server] Node %s deregistered successfully", req.NodeId)

	return &pb.DeregisterNodeResponse{
		Success: true,
		Message: "Node deregistered successfully",
	}, nil
}

// Close gracefully closes BoltDB
func (s *Server) Close() {
	s.db.Close()
}

// NewGRPCServer initializes BoltDB and gRPC server
func NewGRPCServer() (*grpc.Server, net.Listener, *Server, error) {
	lis, err := net.Listen("tcp", ":50051")
	if err != nil {
		return nil, nil, nil, err
	}

	db, err := bbolt.Open(dbFile, 0600, nil)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("failed to open BoltDB: %v", err)
	}

	err = db.Update(func(tx *bbolt.Tx) error {
		_, err := tx.CreateBucketIfNotExists([]byte(bucketName))
		return err
	})
	if err != nil {
		db.Close()
		return nil, nil, nil, fmt.Errorf("failed to create bucket: %v", err)
	}

	server := &Server{db: db}

	grpcServer := grpc.NewServer()
	pb.RegisterNodeServiceServer(grpcServer, server)

	log.Println("[Server] gRPC server ready (BoltDB backend) on port 50051")

	return grpcServer, lis, server, nil
}
