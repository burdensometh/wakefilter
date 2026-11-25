package wire

import (
	"context"
	"errors"
	"io"
	"math"
	"net"
	"net/http"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

type Role string

const (
	DataRole          Role = "data"
	ControlRole       Role = "control"
	connectionHistory      = 128
)

var (
	errMissingConnection = errors.New("connection has not been observed")
	errExpiredConnection = errors.New("connection is outside retained history")
)

type connKey struct{}

type connection struct {
	net.Conn
	book         *connections
	id           uint64
	role         Role
	opened       time.Time
	changed      time.Time
	state        http.ConnState
	requests     uint64
	subscription uint64
	reader       uint64
	streaming    bool
	bytesRead    atomic.Uint64
	bytesWritten atomic.Uint64
	reads        atomic.Uint64
	writes       atomic.Uint64
	readErrors   atomic.Uint64
	writeErrors  atomic.Uint64
	closeOnce    sync.Once
	closeError   error
}

type ConnectionView struct {
	ID           uint64    `json:"connection"`
	Role         Role      `json:"role"`
	Local        string    `json:"local"`
	Remote       string    `json:"remote"`
	State        string    `json:"state"`
	OpenedAt     time.Time `json:"opened_at"`
	StateAt      time.Time `json:"state_at"`
	Requests     uint64    `json:"active_transitions"`
	Subscription uint64    `json:"last_subscription,omitempty"`
	Reader       uint64    `json:"last_reader,omitempty"`
	Streaming    bool      `json:"streaming"`
	Reads        uint64    `json:"read_calls"`
	Writes       uint64    `json:"write_calls"`
	ReadBytes    uint64    `json:"read_bytes"`
	WriteBytes   uint64    `json:"write_bytes"`
	ReadErrors   uint64    `json:"read_errors"`
	WriteErrors  uint64    `json:"write_errors"`
}

type ConnectionList struct {
	After          uint64           `json:"next_after"`
	More           bool             `json:"more"`
	Latest         uint64           `json:"latest"`
	DataActive     int              `json:"data_active"`
	ControlActive  int              `json:"control_active"`
	DataRefused    uint64           `json:"data_refused"`
	ControlRefused uint64           `json:"control_refused"`
	Connections    []ConnectionView `json:"connections"`
}

type connections struct {
	mu             sync.Mutex
	dataLimit      int
	controlLimit   int
	dataCount      int
	controlCount   int
	dataRefused    uint64
	controlRefused uint64
	last           uint64
	active         map[uint64]*connection
	closed         map[uint64]ConnectionView
	ring           [connectionHistory]uint64
	next           int
	dataRead       atomic.Uint64
	dataWritten    atomic.Uint64
}

func newConnections(streams int) *connections {
	return &connections{
		dataLimit:    streams + 96,
		controlLimit: 48,
		active:       make(map[uint64]*connection),
		closed:       make(map[uint64]ConnectionView),
	}
}

type trackedListener struct {
	net.Listener
	role Role
	book *connections
}

func (listener *trackedListener) Accept() (net.Conn, error) {
	for {
		conn, err := listener.Listener.Accept()
		if err != nil {
			return nil, err
		}
		tracked := listener.book.admit(conn, listener.role)
		if tracked != nil {
			return tracked, nil
		}
		_ = conn.Close()
	}
}

func (a *API) Listen(role Role, plain net.Listener) net.Listener {
	return &trackedListener{Listener: plain, role: role, book: a.connections}
}

func (a *API) ConnContext(ctx context.Context, raw net.Conn) context.Context {
	if tracked, ok := raw.(*connection); ok {
		return context.WithValue(ctx, connKey{}, tracked)
	}
	return ctx
}

func (a *API) ConnState(raw net.Conn, state http.ConnState) {
	if tracked, ok := raw.(*connection); ok {
		tracked.book.state(tracked, state)
	}
}

func (b *connections) admit(plain net.Conn, role Role) *connection {
	b.mu.Lock()
	defer b.mu.Unlock()
	count, limit, refused := &b.controlCount, b.controlLimit, &b.controlRefused
	if role == DataRole {
		count, limit, refused = &b.dataCount, b.dataLimit, &b.dataRefused
	}
	if *count >= limit || b.last == math.MaxUint64 {
		*refused++
		return nil
	}
	*count++
	b.last++
	now := time.Now().UTC()
	conn := &connection{
		Conn:    plain,
		book:    b,
		id:      b.last,
		role:    role,
		opened:  now,
		changed: now,
		state:   http.StateNew,
	}
	b.active[conn.id] = conn
	return conn
}

func (b *connections) state(conn *connection, state http.ConnState) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.active[conn.id] != conn || state == conn.state {
		return
	}
	conn.state = state
	conn.changed = time.Now().UTC()
	if state == http.StateActive {
		conn.requests++
	}
}

func (b *connections) stream(conn *connection, subscription, reader uint64, active bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.active[conn.id] != conn {
		return
	}
	conn.subscription = subscription
	conn.reader = reader
	conn.streaming = active
}

func (b *connections) close(conn *connection) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if conn.role == DataRole {
		b.dataCount--
	} else {
		b.controlCount--
	}
	conn.state = http.StateClosed
	conn.changed = time.Now().UTC()
	conn.streaming = false
	delete(b.active, conn.id)
	if evicted := b.ring[b.next]; evicted != 0 {
		delete(b.closed, evicted)
	}
	b.ring[b.next] = conn.id
	b.next = (b.next + 1) % len(b.ring)
	b.closed[conn.id] = conn.view()
}

func (c *connection) Read(buf []byte) (int, error) {
	n, err := c.Conn.Read(buf)
	c.reads.Add(1)
	c.bytesRead.Add(uint64(n))
	if c.role == DataRole {
		c.book.dataRead.Add(uint64(n))
	}
	if err != nil && err != io.EOF {
		c.readErrors.Add(1)
	}
	return n, err
}

func (c *connection) Write(buf []byte) (int, error) {
	n, err := c.Conn.Write(buf)
	c.writes.Add(1)
	c.bytesWritten.Add(uint64(n))
	if c.role == DataRole {
		c.book.dataWritten.Add(uint64(n))
	}
	if err != nil {
		c.writeErrors.Add(1)
	}
	return n, err
}

func (c *connection) Close() error {
	c.closeOnce.Do(func() {
		c.closeError = c.Conn.Close()
		c.book.close(c)
	})
	return c.closeError
}

func (c *connection) view() ConnectionView {
	result := ConnectionView{
		ID:           c.id,
		Role:         c.role,
		Local:        c.LocalAddr().String(),
		Remote:       c.RemoteAddr().String(),
		State:        c.state.String(),
		OpenedAt:     c.opened,
		StateAt:      c.changed,
		Requests:     c.requests,
		Subscription: c.subscription,
		Reader:       c.reader,
		Streaming:    c.streaming,
		Reads:        c.reads.Load(),
		Writes:       c.writes.Load(),
		ReadBytes:    c.bytesRead.Load(),
		WriteBytes:   c.bytesWritten.Load(),
		ReadErrors:   c.readErrors.Load(),
		WriteErrors:  c.writeErrors.Load(),
	}
	return result
}

func (b *connections) get(id uint64) (ConnectionView, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if conn := b.active[id]; conn != nil {
		return conn.view(), nil
	}
	if view, ok := b.closed[id]; ok {
		return view, nil
	}
	if id > b.last {
		return ConnectionView{}, errMissingConnection
	}
	return ConnectionView{}, errExpiredConnection
}

type connectionQuery struct {
	after      uint64
	role       Role
	limit      int
	activeOnly bool
}

func (b *connections) list(query connectionQuery) ConnectionList {
	b.mu.Lock()
	defer b.mu.Unlock()
	result := ConnectionList{
		After:          query.after,
		Latest:         b.last,
		DataActive:     b.dataCount,
		ControlActive:  b.controlCount,
		DataRefused:    b.dataRefused,
		ControlRefused: b.controlRefused,
		Connections:    make([]ConnectionView, 0),
	}
	for id, conn := range b.active {
		if id > query.after && (query.role == "" || conn.role == query.role) {
			result.Connections = append(result.Connections, conn.view())
		}
	}
	if !query.activeOnly {
		for id, view := range b.closed {
			if id > query.after && (query.role == "" || view.Role == query.role) {
				result.Connections = append(result.Connections, view)
			}
		}
	}
	sort.Slice(result.Connections, func(i, j int) bool { return result.Connections[i].ID < result.Connections[j].ID })
	if len(result.Connections) > query.limit {
		result.More = true
		result.Connections = result.Connections[:query.limit]
	}
	if n := len(result.Connections); n > 0 {
		result.After = result.Connections[n-1].ID
	}
	return result
}
