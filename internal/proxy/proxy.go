package proxy

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"sync"

	"github.com/drawks/miniature-waddle/internal/state"
)

// TopologyProvider gives read access to the latest replicated topology.
type TopologyProvider interface {
	GetTopology(ctx context.Context) (state.Topology, error)
}

// Server hosts the hybrid L4/L7 transparent Valkey proxy.
type Server struct {
	addr     string
	provider TopologyProvider
	selector ReplicaSelector
	logger   *slog.Logger
}

// NewServer builds a proxy server.
func NewServer(addr string, provider TopologyProvider, selector ReplicaSelector, logger *slog.Logger) *Server {
	return &Server{addr: addr, provider: provider, selector: selector, logger: logger}
}

// Run starts accepting client proxy connections.
func (s *Server) Run(ctx context.Context) error {
	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		return fmt.Errorf("listen proxy: %w", err)
	}
	defer ln.Close()

	var wg sync.WaitGroup
	go func() {
		<-ctx.Done()
		_ = ln.Close()
	}()

	for {
		conn, err := ln.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				break
			}
			if ctx.Err() != nil {
				break
			}
			s.logger.Debug("accept proxy connection", "err", err)
			continue
		}
		wg.Add(1)
		go func(c net.Conn) {
			defer wg.Done()
			if err := peekAndSplice(ctx, c, s.provider, s.selector, s.logger); err != nil {
				s.logger.Debug("proxy connection ended", "err", err)
			}
		}(conn)
	}

	wg.Wait()
	return nil
}
