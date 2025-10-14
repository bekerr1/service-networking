package http

import (
	"context"
	"encoding/json"
	"log"
	"net"
	"net/http"
	"service-networking/controlplane"
	"strconv"
	"sync"
	"time"

	cluster "github.com/envoyproxy/go-control-plane/envoy/config/cluster/v3"
	core "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	endpoint "github.com/envoyproxy/go-control-plane/envoy/config/endpoint/v3"
	"github.com/envoyproxy/go-control-plane/pkg/cache/types"
)

type Registration struct {
	ServiceName string            `json:"serviceName"`
	Endpoint    string            `json:"endpoint"`
	Metadata    map[string]string `json:"metadata"`
}

func (r Registration) Validate() bool {
	return r.ServiceName != "" && r.Endpoint != ""
}

type ServiceMap map[string][]Registration

var _ controlplane.ResourceGenerator = ServiceMap{}

func (sm ServiceMap) GenerateResources() ([]types.Resource, []types.Resource) {

	var clusters []types.Resource
	var endpoints []types.Resource

	for serviceName, serviceEndpoints := range sm {
		log.Printf("Generating resources for service: %s with endpoints: %v", serviceName, serviceEndpoints)
		// Create a Cluster
		cluster := &cluster.Cluster{
			Name:                 serviceName,
			ClusterDiscoveryType: &cluster.Cluster_Type{Type: cluster.Cluster_EDS},
			EdsClusterConfig: &cluster.Cluster_EdsClusterConfig{
				EdsConfig: &core.ConfigSource{
					ConfigSourceSpecifier: &core.ConfigSource_Ads{Ads: &core.AggregatedConfigSource{}},
				},
			},
			LbPolicy: cluster.Cluster_ROUND_ROBIN,
		}
		clusters = append(clusters, cluster)

		// Create Endpoints (ClusterLoadAssignment)
		var lbEndpoints []*endpoint.LbEndpoint
		for _, ep := range serviceEndpoints {
			host, port, _ := net.SplitHostPort(ep.Endpoint)
			portNum, _ := strconv.Atoi(port)
			lbEndpoints = append(lbEndpoints, &endpoint.LbEndpoint{
				HostIdentifier: &endpoint.LbEndpoint_Endpoint{
					Endpoint: &endpoint.Endpoint{
						Address: &core.Address{
							Address: &core.Address_SocketAddress{
								SocketAddress: &core.SocketAddress{
									Address: host,
									PortSpecifier: &core.SocketAddress_PortValue{
										PortValue: uint32(portNum),
									},
								},
							},
						},
					},
				},
			})
		}
		cla := &endpoint.ClusterLoadAssignment{
			ClusterName: serviceName,
			Endpoints:   []*endpoint.LocalityLbEndpoints{{LbEndpoints: lbEndpoints}},
		}
		endpoints = append(endpoints, cla)
	}

	return clusters, endpoints
}

// httpSourcer exposes an HTTP endpoint for service registration. Services can POST their
// registration details to this endpoint, and the sourcer will update the control plane accordingly.
type httpSourcer struct {
	services ServiceMap
	mu       sync.Mutex
	updateCh chan struct{}
	stopCh   chan error
	mux      *http.ServeMux
	server   *http.Server
}

var _ controlplane.DynamicSource = (*httpSourcer)(nil)

func NewHTTPSourcer() *httpSourcer {
	mux := http.NewServeMux()
	ds := &httpSourcer{
		services: make(map[string][]Registration),
		updateCh: make(chan struct{}, 1),
		mux:      mux,
		server: &http.Server{
			Addr:         ":8080",
			Handler:      mux,
			ReadTimeout:  10 * time.Second,
			WriteTimeout: 10 * time.Second,
		},
	}
	mux.HandleFunc("/register", ds.registerHandler)
	log.Println("HTTP sourcer initialized on :8080")
	return ds
}

func (ds *httpSourcer) Start(stopCh chan error) {
	log.Println("Starting HTTP sourcer on :8080")
	ds.stopCh = stopCh
	go func() {
		if err := ds.server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Printf("HTTP server ListenAndServe error: %v", err)
			stopCh <- err
		}
	}()
}

func (ds *httpSourcer) Stop(ctx context.Context) {
	if err := ds.server.Shutdown(ctx); err != nil {
		log.Printf("Error shutting down HTTP server: %v", err)
	}
}

// HTTP handler for registration
func (ds *httpSourcer) registerHandler(w http.ResponseWriter, r *http.Request) {
	reg := Registration{}
	json.NewDecoder(r.Body).Decode(&reg)
	if !reg.Validate() {
		http.Error(w, "Invalid registration data", http.StatusBadRequest)
		return
	}
	ds.mu.Lock()
	ds.services[reg.ServiceName] = append(ds.services[reg.ServiceName], Registration{
		Endpoint: reg.Endpoint,
		Metadata: reg.Metadata,
	})
	ds.mu.Unlock()
	ds.updateCh <- struct{}{}
	w.WriteHeader(http.StatusOK)
}

func (ds *httpSourcer) OnUpdate(updateFn func(controlplane.ResourceGenerator) error) {
	go func() {
		for {
			select {
			case <-ds.updateCh:
				retry := true
				for retry {
					ds.mu.Lock()
					if err := updateFn(ds.services); err != nil {
						// TODO: Exponential backoff, categorize retryable errors
						log.Printf("Error updating resources from http sourcer: %v; retrying", err)
						time.Sleep(1 * time.Second)
					} else {
						retry = false
					}
					ds.mu.Unlock()
				}
			case <-ds.stopCh:
				log.Println("Notified on StopCh, exiting OnUpdate loop")
				return
			default:
			}
		}
	}()
}
