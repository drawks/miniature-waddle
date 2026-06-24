package state

import "context"

// ConsensusBackend abstracts cluster state replication and leader election.
type ConsensusBackend interface {
	Start(ctx context.Context) error
	Stop() error
	ApplyTopology(ctx context.Context, topology Topology) error
	GetTopology(ctx context.Context) (Topology, error)
	SubscribeMasterChanges(ctx context.Context) <-chan MasterSwitchEvent
	IsLeader() bool
	Leader() string
}

// DiscoveryProvider abstracts node mesh discovery.
type DiscoveryProvider interface {
	Members() []DiscoveryNode
	Shutdown() error
}

// DiscoveryNode is a single Guardian node visible through discovery.
type DiscoveryNode struct {
	Name string
	Addr string
}

// ValkeyNode describes a monitored Valkey instance.
type ValkeyNode struct {
	Name    string `json:"name"`
	Addr    string `json:"addr"`
	Healthy bool   `json:"healthy"`
	Offset  int64  `json:"offset"`
}

// Topology stores the replicated state for one monitored cluster.
type Topology struct {
	ClusterName string       `json:"cluster_name"`
	Master      ValkeyNode   `json:"master"`
	Replicas    []ValkeyNode `json:"replicas"`
	Sentinels   []string     `json:"sentinels"`
}

// MasterSwitchEvent is published when the topology's master changes.
type MasterSwitchEvent struct {
	ClusterName string
	OldMaster   string
	NewMaster   string
}
