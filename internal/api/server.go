package api

import (
	"context"
	"log"
	"net"

	pb "triarch/triarch-core/proto"

	"google.golang.org/grpc"
)

type Server struct {
	pb.UnimplementedNodeServiceServer
	nodes map[string]string // key: nodeID, value: address
}

func (s *Server) RegisterNode(ctx context.Context, req *pb.RegisterNodeRequest) (*pb.RegisterNodeResponse, error) {
	log.Printf("[Server] Received registration request from node ID: %s, Address: %s", req.NodeId, req.Address)

	// Store node info in map
	s.nodes[req.NodeId] = req.Address
	log.Printf("[Server] Node %s stored successfully", req.NodeId)

	return &pb.RegisterNodeResponse{
		Success: true,
		Message: "Node registered successfully",
	}, nil
}

// NewGRPCServer returns grpc.Server and net.Listener so caller can control lifecycle
func NewGRPCServer() (*grpc.Server, net.Listener, error) {
	lis, err := net.Listen("tcp", ":50051")
	if err != nil {
		return nil, nil, err
	}

	grpcServer := grpc.NewServer()
	s := &Server{
		nodes: make(map[string]string),
	}
	pb.RegisterNodeServiceServer(grpcServer, s)

	return grpcServer, lis, nil
}
