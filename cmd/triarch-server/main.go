package main

import (
	"log"
	"os"
	"os/signal"
	"syscall"

	"triarch/triarch-core/internal/api"
)

func main() {
	log.Println("[Main] Starting Triarch gRPC Server...")

	// Start the gRPC server in a goroutine
	server, lis, err := api.NewGRPCServer()
	if err != nil {
		log.Fatalf("[Main] Failed to initialize gRPC server: %v", err)
	}

	go func() {
		log.Println("[Server] gRPC server listening on port 50051")
		if err := server.Serve(lis); err != nil {
			log.Fatalf("[Server] Failed to serve: %v", err)
		}
	}()

	// Wait for interrupt signal to gracefully shutdown
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)

	sig := <-sigChan
	log.Printf("[Main] Caught signal %v. Shutting down gracefully...", sig)

	server.GracefulStop()
	log.Println("[Main] Server shut down cleanly.")
}
