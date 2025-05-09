package main

import (
	"log"
	"os"
	"os/signal"
	"syscall"
	"triarch/triarch-core/internal/api"
)

func main() {
	grpcServer, lis, server, err := api.NewGRPCServer()
	if err != nil {
		log.Fatalf("Failed to start gRPC server: %v", err)
	}

	// Graceful shutdown on Ctrl+C
	go func() {
		stop := make(chan os.Signal, 1)
		signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
		<-stop

		log.Println("[Server] Shutting down...")
		grpcServer.GracefulStop()
		server.Close()
		log.Println("[Server] Server stopped gracefully")
		os.Exit(0)
	}()

	if err := grpcServer.Serve(lis); err != nil {
		log.Fatalf("gRPC server failed: %v", err)
	}
}
