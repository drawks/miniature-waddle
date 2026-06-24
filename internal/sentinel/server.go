package sentinel

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"

	"github.com/drawks/miniature-waddle/internal/state"
	"github.com/tidwall/redcon"
)

// TopologyProvider is the state contract used by sentinel control-plane.
type TopologyProvider interface {
	GetTopology(ctx context.Context) (state.Topology, error)
	SubscribeMasterChanges(ctx context.Context) <-chan state.MasterSwitchEvent
}

// Server exposes sentinel-compatible RESP commands.
type Server struct {
	addr     string
	provider TopologyProvider
	logger   *slog.Logger

	mu          sync.Mutex
	subscribers map[redcon.Conn]struct{}
}

// NewServer creates a sentinel API emulator server.
func NewServer(addr string, provider TopologyProvider, logger *slog.Logger) *Server {
	return &Server{
		addr:        addr,
		provider:    provider,
		logger:      logger,
		subscribers: make(map[redcon.Conn]struct{}),
	}
}

// Run starts the RESP server and broadcasts +switch-master events.
func (s *Server) Run(ctx context.Context) error {
	events := s.provider.SubscribeMasterChanges(ctx)
	go s.broadcastLoop(ctx, events)

	if err := redcon.ListenAndServe(s.addr, s.handleCommand(ctx), nil, s.onClosed); err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return fmt.Errorf("sentinel listen: %w", err)
	}
	return nil
}

func (s *Server) handleCommand(ctx context.Context) func(redcon.Conn, redcon.Command) {
	return func(conn redcon.Conn, cmd redcon.Command) {
		if len(cmd.Args) == 0 {
			conn.WriteError("ERR empty command")
			return
		}
		switch strings.ToUpper(string(cmd.Args[0])) {
		case "PING":
			conn.WriteString("PONG")
		case "SUBSCRIBE":
			s.handleSubscribe(conn, cmd.Args)
		case "SENTINEL":
			s.handleSentinel(ctx, conn, cmd.Args)
		default:
			conn.WriteError("ERR unknown command")
		}
	}
}

func (s *Server) handleSubscribe(conn redcon.Conn, args [][]byte) {
	if len(args) < 2 || !strings.EqualFold(string(args[1]), "+switch-master") {
		conn.WriteError("ERR only +switch-master is supported")
		return
	}
	s.mu.Lock()
	s.subscribers[conn] = struct{}{}
	s.mu.Unlock()

	conn.WriteArray(3)
	conn.WriteBulkString("subscribe")
	conn.WriteBulkString("+switch-master")
	conn.WriteInt(1)
}

func (s *Server) broadcastLoop(ctx context.Context, events <-chan state.MasterSwitchEvent) {
	for {
		select {
		case <-ctx.Done():
			return
		case ev, ok := <-events:
			if !ok {
				return
			}
			s.broadcastSwitch(ev)
		}
	}
}

func (s *Server) broadcastSwitch(event state.MasterSwitchEvent) {
	oldIP, oldPort := splitAddr(event.OldMaster)
	newIP, newPort := splitAddr(event.NewMaster)
	payload := fmt.Sprintf("%s %s %s %s %s", event.ClusterName, oldIP, oldPort, newIP, newPort)

	s.mu.Lock()
	defer s.mu.Unlock()
	for conn := range s.subscribers {
		conn.WriteArray(3)
		conn.WriteBulkString("message")
		conn.WriteBulkString("+switch-master")
		conn.WriteBulkString(payload)
	}
}

func (s *Server) onClosed(conn redcon.Conn, _ error) {
	s.mu.Lock()
	delete(s.subscribers, conn)
	s.mu.Unlock()
}
