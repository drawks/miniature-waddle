package config

import (
	"flag"
	"fmt"
	"os"
	"strings"
	"time"
)

// ValkeyInstance declares a monitored Valkey node.
type ValkeyInstance struct {
	Name string
	Addr string
	Role string
}

// Config captures daemon runtime settings.
type Config struct {
	GuardianID      string
	RaftBindAddr    string
	MemberlistAddr  string
	MemberlistPeers []string
	SentinelAddr    string
	ProxyAddr       string
	ClusterName     string
	MonitorInterval time.Duration
	ValkeyNodes     []ValkeyInstance
	LogLevel        string
}

// Load parses runtime configuration from flags and environment defaults.
func Load() (Config, error) {
	cfg := Config{}
	flag.StringVar(&cfg.GuardianID, "id", envOrDefault("GUARDIAN_ID", "guardian-1"), "guardian node id")
	flag.StringVar(&cfg.RaftBindAddr, "raft-addr", envOrDefault("RAFT_ADDR", "127.0.0.1:19000"), "raft bind address")
	flag.StringVar(&cfg.MemberlistAddr, "memberlist-addr", envOrDefault("MEMBERLIST_ADDR", "127.0.0.1:7946"), "memberlist bind address")
	peers := flag.String("memberlist-peers", envOrDefault("MEMBERLIST_PEERS", ""), "comma-separated memberlist peer addresses")
	flag.StringVar(&cfg.SentinelAddr, "sentinel-addr", envOrDefault("SENTINEL_ADDR", ":26379"), "sentinel listener address")
	flag.StringVar(&cfg.ProxyAddr, "proxy-addr", envOrDefault("PROXY_ADDR", ":6379"), "proxy listener address")
	flag.StringVar(&cfg.ClusterName, "cluster-name", envOrDefault("CLUSTER_NAME", "mymaster"), "sentinel master name")
	flag.DurationVar(&cfg.MonitorInterval, "monitor-interval", 2*time.Second, "health polling interval")
	flag.StringVar(&cfg.LogLevel, "log-level", envOrDefault("LOG_LEVEL", "info"), "log level")
	nodes := flag.String("valkey-nodes", envOrDefault("VALKEY_NODES", ""), "comma-separated name@addr@role entries")
	flag.Parse()

	if *peers != "" {
		cfg.MemberlistPeers = splitCSV(*peers)
	}

	if *nodes != "" {
		instances, err := parseValkeyNodes(*nodes)
		if err != nil {
			return Config{}, err
		}
		cfg.ValkeyNodes = instances
	}

	return cfg, nil
}

func parseValkeyNodes(raw string) ([]ValkeyInstance, error) {
	parts := splitCSV(raw)
	out := make([]ValkeyInstance, 0, len(parts))
	for _, part := range parts {
		fields := strings.Split(part, "@")
		if len(fields) != 3 {
			return nil, fmt.Errorf("invalid valkey node %q, expected name@addr@role", part)
		}
		out = append(out, ValkeyInstance{Name: fields[0], Addr: fields[1], Role: fields[2]})
	}
	return out, nil
}

func splitCSV(raw string) []string {
	items := strings.Split(raw, ",")
	out := items[:0]
	for _, item := range items {
		item = strings.TrimSpace(item)
		if item != "" {
			out = append(out, item)
		}
	}
	return out
}

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
