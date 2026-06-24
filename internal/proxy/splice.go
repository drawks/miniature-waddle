package proxy

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"time"
)

const (
	peekWindow   = 100 * time.Millisecond
	peekBufSize  = 2048
	copyBufSize  = 32 * 1024
	intentMaster = 0
	intentRead   = 1
)

var (
	peekPool = sync.Pool{New: func() any { return make([]byte, peekBufSize) }}
	copyPool = sync.Pool{New: func() any { return make([]byte, copyBufSize) }}

	readonlyToken  = []byte("READONLY")
	readwriteToken = []byte("READWRITE")
)

// ReplicaSelector picks a replica target for READONLY requests.
type ReplicaSelector interface {
	Select(replicas []BackendNode) (BackendNode, bool)
}

// RoundRobinSelector is the default MVP replica strategy.
type RoundRobinSelector struct {
	mu   sync.Mutex
	next int
}

// Select chooses the next healthy replica in round-robin order.
func (s *RoundRobinSelector) Select(replicas []BackendNode) (BackendNode, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(replicas) == 0 {
		return BackendNode{}, false
	}
	for i := 0; i < len(replicas); i++ {
		idx := (s.next + i) % len(replicas)
		if replicas[idx].Healthy {
			s.next = idx + 1
			return replicas[idx], true
		}
	}
	return BackendNode{}, false
}

// BackendNode is an addressable upstream target.
type BackendNode struct {
	Addr    string
	Healthy bool
}

func peekAndSplice(ctx context.Context, client net.Conn, provider TopologyProvider, selector ReplicaSelector, logger *slog.Logger) error {
	defer client.Close()

	buf := peekPool.Get().([]byte)
	defer peekPool.Put(buf)

	if err := client.SetReadDeadline(time.Now().Add(peekWindow)); err != nil {
		return fmt.Errorf("set peek deadline: %w", err)
	}

	n, readErr := client.Read(buf)
	if timeoutErr(readErr) {
		readErr = nil
		n = 0
	}
	intent := decideIntent(buf[:n])
	if readErr != nil && !errors.Is(readErr, io.EOF) {
		return fmt.Errorf("peek client bytes: %w", readErr)
	}

	topology, err := provider.GetTopology(ctx)
	if err != nil {
		return fmt.Errorf("read topology: %w", err)
	}
	targetAddr := topology.Master.Addr
	if intent == intentRead {
		replicas := make([]BackendNode, 0, len(topology.Replicas))
		for _, replica := range topology.Replicas {
			replicas = append(replicas, BackendNode{Addr: replica.Addr, Healthy: replica.Healthy})
		}
		if selected, ok := selector.Select(replicas); ok {
			targetAddr = selected.Addr
		}
	}
	if targetAddr == "" {
		return errors.New("no master configured")
	}

	backend, err := (&net.Dialer{Timeout: 2 * time.Second}).DialContext(ctx, "tcp", targetAddr)
	if err != nil {
		return fmt.Errorf("dial upstream %s: %w", targetAddr, err)
	}
	defer backend.Close()

	if n > 0 {
		if _, err := backend.Write(buf[:n]); err != nil {
			return fmt.Errorf("replay peek buffer: %w", err)
		}
	}
	if err := client.SetReadDeadline(time.Time{}); err != nil {
		return fmt.Errorf("clear client deadline: %w", err)
	}

	logger.Debug("proxy splicing", "target", targetAddr, "intent", intent)
	if err := splice(client, backend); err != nil && !isExpectedConnClose(err) {
		return fmt.Errorf("splice sockets: %w", err)
	}
	return nil
}

func splice(client, backend net.Conn) error {
	errCh := make(chan error, 2)
	go func() { errCh <- copyStream(backend, client) }()
	go func() { errCh <- copyStream(client, backend) }()

	err := <-errCh
	_ = client.Close()
	_ = backend.Close()
	<-errCh
	return err
}

func copyStream(dst, src net.Conn) error {
	buf := copyPool.Get().([]byte)
	defer copyPool.Put(buf)
	_, err := io.CopyBuffer(dst, src, buf)
	if tcp, ok := dst.(*net.TCPConn); ok {
		_ = tcp.CloseWrite()
	}
	return err
}

// OPTIMIZATION: the scanner intentionally avoids RESP decoding and string allocations.
// It performs bounded, case-insensitive token matching over the initial peek bytes.
// This keeps the proxy hot-path allocation-free and reduces GC pressure under load.
func decideIntent(payload []byte) int {
	lastReadonly := findLastTokenFold(payload, readonlyToken)
	lastReadwrite := findLastTokenFold(payload, readwriteToken)
	if lastReadonly > lastReadwrite {
		return intentRead
	}
	return intentMaster
}

func findLastTokenFold(payload, token []byte) int {
	if len(payload) < len(token) {
		return -1
	}
	last := -1
	for i := 0; i <= len(payload)-len(token); i++ {
		if bytes.EqualFold(payload[i:i+len(token)], token) {
			last = i
		}
	}
	return last
}

func timeoutErr(err error) bool {
	if err == nil {
		return false
	}
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}

func isExpectedConnClose(err error) bool {
	if err == nil || errors.Is(err, io.EOF) {
		return true
	}
	errStr := strings.ToLower(err.Error())
	return strings.Contains(errStr, "closed network connection") || strings.Contains(errStr, "connection reset by peer") || strings.Contains(errStr, "broken pipe")
}
