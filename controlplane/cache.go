package controlplane

import (
	"context"
	"fmt"
	"log"

	"github.com/envoyproxy/go-control-plane/pkg/cache/types"
	"github.com/envoyproxy/go-control-plane/pkg/cache/v3"
	"github.com/envoyproxy/go-control-plane/pkg/resource/v3"
)

var DefaultNodeID = "node-group"

type VersionedCache struct {
	SnapshotCache cache.SnapshotCache

	version int
}

func NewVersionedCache() *VersionedCache {
	return &VersionedCache{
		SnapshotCache: cache.NewSnapshotCache(false, cache.IDHash{}, nil),
		version:       1,
	}
}

func (vc *VersionedCache) SetSnapshot(nodeId string, clusters []types.Resource, endpoints []types.Resource) error {
	log.Printf("Setting snapshot for node %s: %v, %v", nodeId, clusters, endpoints)
	snapshot, err := cache.NewSnapshot(fmt.Sprintf("%v", vc.version), map[resource.Type][]types.Resource{
		resource.ClusterType:  clusters,
		resource.EndpointType: endpoints,
	})
	if err != nil {
		return fmt.Errorf("failed to create snapshot: %w", err)
	}
	if err := snapshot.Consistent(); err != nil {
		return fmt.Errorf("inconsistent snapshot: %w", err)
	}
	log.Printf("Snapshot for node: %v", snapshot)
	if err := vc.SnapshotCache.SetSnapshot(context.Background(), nodeId, snapshot); err != nil {
		return fmt.Errorf("failed to set snapshot: %w", err)
	}
	log.Printf("Updated snapshot v%d", vc.version)
	vc.version++
	return nil
}
