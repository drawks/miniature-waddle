package state

import (
	"fmt"
	"net"
	"strconv"

	"github.com/hashicorp/memberlist"
)

// MemberlistDiscovery provides SWIM gossip based discovery.
type MemberlistDiscovery struct {
	ml *memberlist.Memberlist
}

// NewMemberlistDiscovery starts a memberlist instance and optionally joins peers.
func NewMemberlistDiscovery(nodeName, bindAddr string, peers []string) (*MemberlistDiscovery, error) {
	host, portStr, err := net.SplitHostPort(bindAddr)
	if err != nil {
		return nil, fmt.Errorf("split bind address: %w", err)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		return nil, fmt.Errorf("parse bind port: %w", err)
	}
	cfg := memberlist.DefaultLANConfig()
	cfg.Name = nodeName
	cfg.BindAddr = host
	cfg.BindPort = port

	ml, err := memberlist.Create(cfg)
	if err != nil {
		return nil, fmt.Errorf("create memberlist: %w", err)
	}
	if len(peers) > 0 {
		if _, err := ml.Join(peers); err != nil {
			return nil, fmt.Errorf("join memberlist peers: %w", err)
		}
	}

	return &MemberlistDiscovery{ml: ml}, nil
}

// Members returns the current healthy mesh members.
func (m *MemberlistDiscovery) Members() []DiscoveryNode {
	members := m.ml.Members()
	out := make([]DiscoveryNode, 0, len(members))
	for _, member := range members {
		out = append(out, DiscoveryNode{Name: member.Name, Addr: member.Address()})
	}
	return out
}

// Shutdown leaves the memberlist mesh.
func (m *MemberlistDiscovery) Shutdown() error {
	return m.ml.Shutdown()
}
