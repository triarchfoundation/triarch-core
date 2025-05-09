package api

import (
	"context"
	"log"
	"net"
	"sync"

	pb "triarch/triarch-core/proto"

	"google.golang.org/grpc"
)

// NodeInfo represents a registered node's details
type NodeInfo struct {
	ID      string
	Address string
}

// Server implements the gRPC NodeService server
type Server struct {
	pb.UnimplementedNodeServiceServer

	mu    sync.RWMutex
	nodes map[string]NodeInfo
}

// NewServer initializes a Server with node registry
func NewServer() *Server {
	return &Server{
		nodes: make(map[string]NodeInfo),
	}
}

// RegisterNode handles node registration
func (s *Server) RegisterNode(ctx context.Context, req *pb.RegisterNodeRequest) (*pb.RegisterNodeResponse, error) {
	nodeID := req.GetNodeId()
	address := req.GetAddress()

	log.Printf("[Server] Received registration request — NodeID: %s, Address: %s", nodeID, address)

	// Store node info in the registry
	s.mu.Lock()
	s.nodes[nodeID] = NodeInfo{
		ID:      nodeID,
		Address: address,
	}
	s.mu.Unlock()

	log.Printf("[NodeRegistry] Node registered — ID: %s, Address: %s", nodeID, address)

	return &pb.RegisterNodeResponse{
		Success: true,
		Message: "Node registered successfully",
	}, nil
}

// ListNodes returns all registered nodes (optional helper function)
func (s *Server) ListNodes() []NodeInfo {
	s.mu.RLock()
	defer s.mu.RUnlock()

	nodes := make([]NodeInfo, 0, len(s.nodes))
	for _, node := range s.nodes {
		nodes = append(nodes, node)
	}
	return nodes
}

// StartGRPCServer starts the gRPC server
func StartGRPCServer() error {
	lis, err := net.Listen("tcp", ":50051")
	if err != nil {
		return err
	}

	grpcServer := grpc.NewServer()
	nodeServer := NewServer()

	pb.RegisterNodeServiceServer(grpcServer, nodeServer)

	log.Println("[Server] gRPC server listening on port 50051")
	return grpcServer.Serve(lis)
}
