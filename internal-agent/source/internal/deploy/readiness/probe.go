package readiness

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"time"

	"io.translab/tantor-agent/internal/taskvalidate"
)

const probeSampleBytes = 1 << 20

type PeerProbe struct {
	HostID   string `json:"hostId"`
	SourceIP string `json:"sourceIp"`
	Roles    string `json:"roles"`
	Token    string `json:"token"`
}
type ProbeRequest struct {
	HostID            string    `json:"hostId"`
	TargetIP          string    `json:"targetIp"`
	TargetPort        string    `json:"targetPort"`
	Token             string    `json:"token"`
	ExpiresAt         time.Time `json:"expiresAt"`
	MeasureThroughput bool      `json:"measureThroughput,omitempty"`
}
type probeSession struct {
	listener net.Listener
	mu       sync.Mutex
	received map[string]bool
	expected map[string]PeerProbe
	rates    map[string]float64
	measure  bool
}

// Prove routes and optionally sample throughput using authenticated, bounded traffic.
func listenProbe(ctx context.Context, address string, probes []PeerProbe, measure ...bool) (*probeSession, error) {
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return nil, err
	}
	s := &probeSession{listener: listener, received: map[string]bool{}, expected: map[string]PeerProbe{}, rates: map[string]float64{}, measure: len(measure) != 0 && measure[0]}
	for _, probe := range probes {
		s.expected[probe.Token] = probe
	}
	go func() { <-ctx.Done(); _ = listener.Close() }()
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			// Bounded reads and no disk writes. Sequential handling limits resource use.
			_ = conn.SetDeadline(time.Now().Add(time.Second))
			_, _ = conn.Write([]byte("TANTOR-READINESS/1\n"))
			var message struct {
				Token  string `json:"token"`
				Sample bool   `json:"sample"`
			}
			if json.NewDecoder(io.LimitReader(conn, 256)).Decode(&message) == nil {
				expected, ok := s.expected[message.Token]
				remote, _, _ := net.SplitHostPort(conn.RemoteAddr().String())
				ok = ok && net.ParseIP(remote).Equal(net.ParseIP(expected.SourceIP))
				if ok {
					s.reply(conn, message.Token, message.Sample)
				}
			}
			_ = conn.Close()
		}
	}()
	return s, nil
}
func (s *probeSession) reply(conn net.Conn, token string, sample bool) {
	s.mu.Lock()
	received := s.received[token]
	s.mu.Unlock()
	var rate float64
	if s.measure && sample && !received {
		_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
		if _, err := io.WriteString(conn, "SAMPLE\n"); err != nil {
			return
		}
		start := time.Now()
		if _, err := io.CopyN(io.Discard, conn, probeSampleBytes); err != nil {
			return
		}
		rate = 1 / time.Since(start).Seconds()
	}
	s.mu.Lock()
	s.received[token] = true
	if rate > 0 {
		s.rates[token] = rate
	}
	s.mu.Unlock()
	_, _ = io.WriteString(conn, "READY\n")
}

// Require one sample for every expected broker peer, taking the slowest path.
func (s *probeSession) brokerThroughput() (float64, bool) {
	if s == nil {
		return 0, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var min float64
	for token, peer := range s.expected {
		if !strings.Contains(","+peer.Roles+",", ",BROKER,") {
			continue
		}
		rate := s.rates[token]
		if rate <= 0 {
			return 0, false
		}
		if min == 0 || rate < min {
			min = rate
		}
	}
	return min, min > 0
}

func (s *probeSession) count(role string) int {
	if s == nil {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for token := range s.received {
		for _, r := range strings.Split(s.expected[token].Roles, ",") {
			if role == r {
				n++
				break
			}
		}
	}
	return n
}
func (s *probeSession) wait(ctx context.Context) {
	if s == nil || len(s.expected) == 0 {
		return
	}
	timeout := time.NewTimer(20 * time.Second)
	defer timeout.Stop()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		s.mu.Lock()
		done := len(s.received) == len(s.expected)
		s.mu.Unlock()
		if done {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-timeout.C:
			return
		case <-ticker.C:
		}
	}
}

func Probe(ctx context.Context, raw, hostID string) error {
	var r ProbeRequest
	if json.Unmarshal([]byte(raw), &r) != nil || r.HostID != hostID || net.ParseIP(r.TargetIP) == nil || len(r.Token) != 36 || !r.ExpiresAt.After(time.Now()) {
		return fmt.Errorf("invalid or expired peer probe")
	}
	if _, err := taskvalidate.Port(r.TargetPort); err != nil {
		return err
	}
	end := r.ExpiresAt
	if limit := time.Now().Add(60 * time.Second); end.After(limit) {
		end = limit
	}
	ctx, cancel := context.WithDeadline(ctx, end)
	defer cancel()
	var sample []byte
	if r.MeasureThroughput {
		sample = make([]byte, probeSampleBytes)
		if _, err := rand.Read(sample); err != nil {
			return fmt.Errorf("cannot initialize throughput sample: %w", err)
		}
	}
	for {
		conn, err := (&net.Dialer{Timeout: time.Second}).DialContext(ctx, "tcp", net.JoinHostPort(r.TargetIP, r.TargetPort))
		if err == nil {
			_ = conn.SetDeadline(time.Now().Add(time.Second))
			var greeting [19]byte
			_, readErr := io.ReadFull(conn, greeting[:])
			if readErr != nil || string(greeting[:]) != "TANTOR-READINESS/1\n" {
				_ = conn.Close()
				select {
				case <-ctx.Done():
					return fmt.Errorf("candidate probe endpoint unavailable")
				case <-time.After(500 * time.Millisecond):
				}
				continue
			}
			err = exchangeProbe(conn, r.Token, sample)
			_ = conn.Close()
			if err == nil {
				return nil
			}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("candidate route probe did not complete")
		case <-time.After(500 * time.Millisecond):
		}
	}
}

func exchangeProbe(conn net.Conn, token string, sample []byte) error {
	if err := json.NewEncoder(conn).Encode(struct {
		Token  string `json:"token"`
		Sample bool   `json:"sample,omitempty"`
	}{token, sample != nil}); err != nil {
		return err
	}
	var response [6]byte
	if _, err := io.ReadFull(conn, response[:]); err != nil {
		return err
	}
	if string(response[:]) == "SAMPLE" && sample != nil {
		_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
		if _, err := io.ReadFull(conn, make([]byte, 1)); err != nil {
			return err
		}
		if _, err := conn.Write(sample); err != nil {
			return err
		}
		if _, err := io.ReadFull(conn, response[:]); err != nil {
			return err
		}
	}
	if string(response[:]) != "READY\n" {
		return fmt.Errorf("unexpected peer probe response")
	}
	return nil
}
