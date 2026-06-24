package monitor

import (
	"bufio"
	"context"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/drawks/miniature-waddle/internal/config"
	"github.com/drawks/miniature-waddle/internal/state"
)

// HealthMonitor polls Valkey instances and proposes topology updates through consensus.
type HealthMonitor struct {
	backend  state.ConsensusBackend
	nodes    []config.ValkeyInstance
	cluster  string
	interval time.Duration
	logger   *slog.Logger
}

// NewHealthMonitor constructs the polling monitor.
func NewHealthMonitor(backend state.ConsensusBackend, nodes []config.ValkeyInstance, cluster string, interval time.Duration, logger *slog.Logger) *HealthMonitor {
	return &HealthMonitor{backend: backend, nodes: nodes, cluster: cluster, interval: interval, logger: logger}
}

// Run starts the periodic monitoring loop.
func (m *HealthMonitor) Run(ctx context.Context) error {
	ticker := time.NewTicker(m.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			if !m.backend.IsLeader() {
				continue
			}
			topology := m.poll(ctx)
			if err := m.backend.ApplyTopology(ctx, topology); err != nil {
				m.logger.Debug("apply topology", "err", err)
			}
		}
	}
}

func (m *HealthMonitor) poll(ctx context.Context) state.Topology {
	topo := state.Topology{ClusterName: m.cluster}
	for _, node := range m.nodes {
		healthy, offset := queryReplicationInfo(ctx, node.Addr)
		entry := state.ValkeyNode{Name: node.Name, Addr: node.Addr, Healthy: healthy, Offset: offset}
		switch strings.ToLower(node.Role) {
		case "master":
			topo.Master = entry
		default:
			topo.Replicas = append(topo.Replicas, entry)
		}
	}
	return topo
}

func queryReplicationInfo(ctx context.Context, addr string) (bool, int64) {
	dialer := net.Dialer{Timeout: 1 * time.Second}
	conn, err := dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		return false, 0
	}
	defer conn.Close()

	_ = conn.SetDeadline(time.Now().Add(1 * time.Second))
	if _, err := fmt.Fprintf(conn, "INFO REPLICATION\r\n"); err != nil {
		return false, 0
	}

	scanner := bufio.NewScanner(conn)
	var offset int64
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "master_repl_offset:") {
			v := strings.TrimPrefix(line, "master_repl_offset:")
			offset, _ = strconv.ParseInt(strings.TrimSpace(v), 10, 64)
		}
	}
	if err := scanner.Err(); err != nil {
		return false, 0
	}
	return true, offset
}
