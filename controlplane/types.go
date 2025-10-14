package controlplane

import (
	"context"

	"github.com/envoyproxy/go-control-plane/pkg/cache/types"
)

// DynamicSource represents an outside source that can notify the control plane.
// When the dynamic source has an update, it calls the provided callback function,
// passing in a ResourceGenerator to generate the new xDS resources.
type DynamicSource interface {
	// Start begins the control loop for a DynamicSourcer.
	// A sourcer must be started to begin listening for updates.
	Start(chan error)
	// Anything started must be stoppable.
	Stop(context.Context)
	// OnUpdate registers a callback function to be called when there is an update.
	// It provies a ResourceGenerator to generate the new resources.
	// This means any resource managed by a DynamicSource must be able to translate
	// the resources it manages into xDS resources.
	OnUpdate(func(ResourceGenerator) error)
}

// ResourceGenerator generates xDS resources for the control plane. Any outside source
// must implement this interface to provide resources to the control plane.
type ResourceGenerator interface {
	GenerateResources() (clusters []types.Resource, endpoints []types.Resource)
}
