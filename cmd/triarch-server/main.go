package main

import (
	"log"
	"triarch/triarch-core/internal/api"
)

func main() {
	log.Println("[Main] Starting Triarch gRPC Server...")

	if err := api.StartGRPCServer(); err != nil {
		log.Fatalf("[Main] Failed to start gRPC server: %v", err)
	}
}
