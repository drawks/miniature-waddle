package state

import (
	"encoding/json"
	"fmt"
	"io"
	"sync"

	"github.com/hashicorp/raft"
)

type fsmCommand struct {
	Topology Topology `json:"topology"`
}

// FSM is the Raft finite state machine storing the latest topology snapshot.
type FSM struct {
	mu       sync.RWMutex
	topology Topology
}

// NewFSM constructs a zero-value topology state machine.
func NewFSM() *FSM {
	return &FSM{}
}

// Apply applies a serialized topology command.
func (f *FSM) Apply(log *raft.Log) any {
	var cmd fsmCommand
	if err := json.Unmarshal(log.Data, &cmd); err != nil {
		return fmt.Errorf("unmarshal raft command: %w", err)
	}

	f.mu.Lock()
	f.topology = cmd.Topology
	f.mu.Unlock()
	return nil
}

// Snapshot builds a consistent in-memory snapshot.
func (f *FSM) Snapshot() (raft.FSMSnapshot, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	copyState := f.topology
	return &fsmSnapshot{topology: copyState}, nil
}

// Restore restores state from an FSM snapshot.
func (f *FSM) Restore(rc io.ReadCloser) error {
	defer rc.Close()
	var topo Topology
	if err := json.NewDecoder(rc).Decode(&topo); err != nil {
		return fmt.Errorf("decode snapshot: %w", err)
	}
	f.mu.Lock()
	f.topology = topo
	f.mu.Unlock()
	return nil
}

// Topology returns the latest applied topology.
func (f *FSM) Topology() Topology {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.topology
}

type fsmSnapshot struct {
	topology Topology
}

func (s *fsmSnapshot) Persist(sink raft.SnapshotSink) error {
	if err := json.NewEncoder(sink).Encode(s.topology); err != nil {
		_ = sink.Cancel()
		return fmt.Errorf("encode snapshot: %w", err)
	}
	if err := sink.Close(); err != nil {
		return fmt.Errorf("close snapshot sink: %w", err)
	}
	return nil
}

func (s *fsmSnapshot) Release() {}

func encodeFSMCommand(topology Topology) ([]byte, error) {
	payload, err := json.Marshal(fsmCommand{Topology: topology})
	if err != nil {
		return nil, fmt.Errorf("marshal raft command: %w", err)
	}
	return payload, nil
}
