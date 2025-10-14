package controlplane

import (
	"context"
	"log"
	"net"
	"os"
	"os/signal"

	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"

	clusterservice "github.com/envoyproxy/go-control-plane/envoy/service/cluster/v3"
	discoverygrpc "github.com/envoyproxy/go-control-plane/envoy/service/discovery/v3"
	endpointservice "github.com/envoyproxy/go-control-plane/envoy/service/endpoint/v3"
	listenerservice "github.com/envoyproxy/go-control-plane/envoy/service/listener/v3"
	routeservice "github.com/envoyproxy/go-control-plane/envoy/service/route/v3"
	xds "github.com/envoyproxy/go-control-plane/pkg/server/v3"
)

type ControlPlane struct {
	Server         *grpc.Server
	VersionedCache *VersionedCache

	sourcer DynamicSource
}

func New(sourcer DynamicSource) *ControlPlane {
	versionedCache := NewVersionedCache()
	server := xds.NewServer(context.Background(), versionedCache.SnapshotCache, nil)
	grpcServer := grpc.NewServer()
	reflection.Register(grpcServer)

	discoverygrpc.RegisterAggregatedDiscoveryServiceServer(grpcServer, server)
	endpointservice.RegisterEndpointDiscoveryServiceServer(grpcServer, server)
	clusterservice.RegisterClusterDiscoveryServiceServer(grpcServer, server)
	routeservice.RegisterRouteDiscoveryServiceServer(grpcServer, server)
	listenerservice.RegisterListenerDiscoveryServiceServer(grpcServer, server)

	log.Println("Control plane initialized")
	return &ControlPlane{
		Server:         grpcServer,
		VersionedCache: versionedCache,
		sourcer:        sourcer,
	}
}

func (cp *ControlPlane) Start(l net.Listener) error {
	stopCh := make(chan error)
	cp.sourcer.OnUpdate(cp.updateFromSource)
	cp.sourcer.Start(stopCh)

	go func() {
		log.Printf("Starting gRPC server on %s", l.Addr().String())
		if err := cp.Server.Serve(l); err != nil {
			stopCh <- err
		}
	}()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt)

	var err error
Loop:
	for {
		select {
		case err = <-stopCh:
			log.Printf("Recieved error on stopCh: %v", err)
			break Loop
		case <-sigCh:
			log.Printf("Recieved os.Interrupt, shutting down")
			break Loop
		default:
		}
	}
	cp.sourcer.Stop(ctx)
	return err
}

func (cp *ControlPlane) updateFromSource(generator ResourceGenerator) error {
	clusters, endpoints := generator.GenerateResources()
	if err := cp.VersionedCache.SetSnapshot(DefaultNodeID, clusters, endpoints); err != nil {
		return err
	}
	return nil
}
