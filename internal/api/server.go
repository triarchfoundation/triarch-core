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
}

func (s *Server) RegisterNode(ctx context.Context, req *pb.RegisterNodeRequest) (*pb.RegisterNodeResponse, error) {
	log.Printf("Received registration request from node ID: %s, Address: %s", req.NodeId, req.Address)

	// Add node registration logic here, like storing in a map, DB, etc.

	return &pb.RegisterNodeResponse{
		Success: true,
		Message: "Node registered successfully",
	}, nil
}

func StartGRPCServer() error {
	lis, err := net.Listen("tcp", ":50051")
	if err != nil {
		return err
	}

	grpcServer := grpc.NewServer()
	pb.RegisterNodeServiceServer(grpcServer, &Server{})

	log.Println("gRPC server listening on port 50051")
	return grpcServer.Serve(lis)
}
