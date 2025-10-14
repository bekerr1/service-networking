package main

import (
	"log"
	"net"
	"service-networking/controlplane"
	httpsource "service-networking/source/http"
)

func main() {
	log.Println("Starting Control Plane")

	source := httpsource.NewHTTPSourcer()
	// The control plane takes the sourcer and manages its lifecycle
	cp := controlplane.New(source)

	lis, err := net.Listen("tcp", ":15000")
	if err != nil {
		log.Fatalf("failed to listen: %v", err)
	}

	if err := cp.Start(lis); err != nil {
		log.Fatalf("failed to start control plane: %v", err)
	}

	log.Println("Exiting Control plane")
}
