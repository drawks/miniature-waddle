package state

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/hashicorp/raft"
)

// RaftBackend is a hashicorp/raft-backed ConsensusBackend implementation.
type RaftBackend struct {
	mu      sync.RWMutex
	logger  *slog.Logger
	raft    *raft.Raft
	fsm     *FSM
	subMu   sync.Mutex
	subs    map[int]chan MasterSwitchEvent
	nextSub int
}

// NewRaftBackend builds a single-process in-memory Raft backend for MVP use.
func NewRaftBackend(nodeID, bindAddr string, logger *slog.Logger) (*RaftBackend, error) {
	cfg := raft.DefaultConfig()
	cfg.LocalID = raft.ServerID(nodeID)

	fsm := NewFSM()
	logStore := raft.NewInmemStore()
	stableStore := raft.NewInmemStore()
	snapStore := raft.NewInmemSnapshotStore()
	addr, transport := raft.NewInmemTransport(raft.ServerAddress(bindAddr))

	r, err := raft.NewRaft(cfg, fsm, logStore, stableStore, snapStore, transport)
	if err != nil {
		return nil, fmt.Errorf("create raft: %w", err)
	}

	bootstrap := raft.Configuration{Servers: []raft.Server{{
		ID:      raft.ServerID(nodeID),
		Address: addr,
	}}}
	if err := r.BootstrapCluster(bootstrap).Error(); err != nil && err != raft.ErrCantBootstrap {
		return nil, fmt.Errorf("bootstrap raft cluster: %w", err)
	}

	return &RaftBackend{
		logger: logger,
		raft:   r,
		fsm:    fsm,
		subs:   make(map[int]chan MasterSwitchEvent),
	}, nil
}

// Start starts backend lifecycle hooks.
func (b *RaftBackend) Start(ctx context.Context) error {
	go func() {
		<-ctx.Done()
		if err := b.Stop(); err != nil {
			b.logger.Debug("raft stop", "err", err)
		}
	}()
	return nil
}

// Stop gracefully stops Raft.
func (b *RaftBackend) Stop() error {
	f := b.raft.Shutdown()
	if err := f.Error(); err != nil {
		return fmt.Errorf("shutdown raft: %w", err)
	}
	return nil
}

// ApplyTopology replicates topology via Raft and broadcasts master changes.
func (b *RaftBackend) ApplyTopology(ctx context.Context, topology Topology) error {
	if b.raft.State() != raft.Leader {
		return nil
	}
	prev := b.fsm.Topology()
	payload, err := encodeFSMCommand(topology)
	if err != nil {
		return err
	}

	future := b.raft.Apply(payload, 5*time.Second)
	if err := future.Error(); err != nil {
		return fmt.Errorf("apply topology: %w", err)
	}
	if prev.Master.Addr != topology.Master.Addr {
		b.publish(MasterSwitchEvent{
			ClusterName: topology.ClusterName,
			OldMaster:   prev.Master.Addr,
			NewMaster:   topology.Master.Addr,
		})
	}
	_ = ctx
	return nil
}

// GetTopology reads the latest applied topology.
func (b *RaftBackend) GetTopology(ctx context.Context) (Topology, error) {
	_ = ctx
	return b.fsm.Topology(), nil
}

// SubscribeMasterChanges subscribes to master switch notifications.
func (b *RaftBackend) SubscribeMasterChanges(ctx context.Context) <-chan MasterSwitchEvent {
	ch := make(chan MasterSwitchEvent, 8)
	b.subMu.Lock()
	id := b.nextSub
	b.nextSub++
	b.subs[id] = ch
	b.subMu.Unlock()

	go func() {
		<-ctx.Done()
		b.subMu.Lock()
		delete(b.subs, id)
		close(ch)
		b.subMu.Unlock()
	}()
	return ch
}

// IsLeader returns true when this node is the Raft leader.
func (b *RaftBackend) IsLeader() bool {
	return b.raft.State() == raft.Leader
}

// Leader returns the current leader address.
func (b *RaftBackend) Leader() string {
	return string(b.raft.Leader())
}

func (b *RaftBackend) publish(event MasterSwitchEvent) {
	b.subMu.Lock()
	defer b.subMu.Unlock()
	for _, ch := range b.subs {
		select {
		case ch <- event:
		default:
		}
	}
}
