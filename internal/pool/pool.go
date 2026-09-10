package pool

import (
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/iKennas/pg-pooler/internal/protocol"
)

var ErrPoolExhausted = errors.New("connection pool exhausted")

// Conn is a pooled backend connection handle.
type Conn struct {
	id     int
	raw    net.Conn
	inUse  atomic.Bool
	closed atomic.Bool
}

// ID returns the connection identifier.
func (c *Conn) ID() int { return c.id }

// Raw returns the underlying network connection.
func (c *Conn) Raw() net.Conn { return c.raw }

// Acquire marks the connection in use.
func (c *Conn) Acquire() {
	c.inUse.Store(true)
}

// Release marks the connection available.
func (c *Conn) Release() {
	c.inUse.Store(false)
}

// InUse reports whether the connection is checked out.
func (c *Conn) InUse() bool { return c.inUse.Load() }

// Close shuts down the backend connection.
func (c *Conn) Close() error {
	if c.closed.Swap(true) {
		return nil
	}
	return c.raw.Close()
}

// Pool multiplexes a fixed set of backend PostgreSQL connections.
type Pool struct {
	mu      sync.Mutex
	mode    protocol.Mode
	max     int
	wait    time.Duration
	conns   []*Conn
	nextID  int
	created int
}

// Config configures a connection pool.
type Config struct {
	Mode        protocol.Mode
	MaxConns    int
	WaitTimeout time.Duration
	Dial        func() (net.Conn, error)
}

// New creates a pool with up to maxConns backend slots.
func New(cfg Config) *Pool {
	max := cfg.MaxConns
	if max <= 0 {
		max = 4
	}
	wait := cfg.WaitTimeout
	if wait <= 0 {
		wait = 2 * time.Second
	}
	mode := cfg.Mode
	if mode == "" {
		mode = protocol.ModeTransaction
	}
	return &Pool{
		mode: mode,
		max:  max,
		wait: wait,
	}
}

// Mode returns the pool multiplexing mode.
func (p *Pool) Mode() protocol.Mode { return p.mode }

// MaxConns returns the pool capacity.
func (p *Pool) MaxConns() int { return p.max }

// Len returns live backend connections.
func (p *Pool) Len() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.conns)
}

// Acquire obtains a backend connection according to pool mode.
// In transaction mode, idle connections are preferred; in session mode a
// dedicated slot is held until ReleaseSession is called.
func (p *Pool) Acquire(dial func() (net.Conn, error)) (*Conn, error) {
	deadline := time.Now().Add(p.wait)
	for {
		p.mu.Lock()
		// Reuse idle connection.
		for _, c := range p.conns {
			if !c.InUse() && !c.closed.Load() {
				c.Acquire()
				p.mu.Unlock()
				return c, nil
			}
		}
		// Grow pool if under cap.
		if len(p.conns) < p.max {
			raw, err := dial()
			if err != nil {
				p.mu.Unlock()
				return nil, err
			}
			p.nextID++
			c := &Conn{id: p.nextID, raw: raw}
			c.Acquire()
			p.conns = append(p.conns, c)
			p.created++
			p.mu.Unlock()
			return c, nil
		}
		p.mu.Unlock()

		if time.Now().After(deadline) {
			return nil, ErrPoolExhausted
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// Release returns a connection to the pool (transaction mode).
func (p *Pool) Release(c *Conn) {
	if p.mode == protocol.ModeSession {
		return
	}
	c.Release()
}

// ReleaseSession ends a session-mode checkout.
func (p *Pool) ReleaseSession(c *Conn) {
	c.Release()
}

// CloseAll closes every backend connection.
func (p *Pool) CloseAll() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, c := range p.conns {
		_ = c.Close()
	}
	p.conns = nil
}

// Stats returns pool utilization counters.
func (p *Pool) Stats() (total, inUse, created int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	total = len(p.conns)
	created = p.created
	for _, c := range p.conns {
		if c.InUse() {
			inUse++
		}
	}
	return
}
