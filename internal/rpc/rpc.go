// Package rpc implements length-prefixed request/response framing over TCP.
//
//	request:  int32 size | int16 apiKey | int32 correlationID | body
//	response: int32 size | int32 correlationID | body
//
// size counts the bytes after the size field. Each connection handles one
// request at a time, in order; a client that wants concurrency opens more
// connections (Pool does this). A handler may return nil to send no response
// (used for acks=0 produce requests).
package rpc

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"

	"github.com/MouryaReddy5/distributed-log/internal/protocol"
)

// MaxFrame bounds a single frame.
const MaxFrame = 128 << 20

// Handler processes one request body and returns the response body.
type Handler func(api int16, body []byte) []byte

// Server accepts connections and dispatches frames to a Handler.
type Server struct {
	handler Handler
	ln      net.Listener
	mu      sync.Mutex
	conns   map[net.Conn]struct{}
	closed  bool
	wg      sync.WaitGroup
}

// Listen starts a server on addr ("127.0.0.1:0" picks a free port).
func Listen(addr string, h Handler) (*Server, error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	s := &Server{handler: h, ln: ln, conns: map[net.Conn]struct{}{}}
	s.wg.Add(1)
	go s.acceptLoop()
	return s, nil
}

// Addr returns the listening address.
func (s *Server) Addr() string { return s.ln.Addr().String() }

func (s *Server) acceptLoop() {
	defer s.wg.Done()
	for {
		c, err := s.ln.Accept()
		if err != nil {
			return
		}
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			c.Close()
			return
		}
		s.conns[c] = struct{}{}
		s.wg.Add(1)
		s.mu.Unlock()
		go s.serveConn(c)
	}
}

func (s *Server) serveConn(c net.Conn) {
	defer s.wg.Done()
	defer func() {
		c.Close()
		s.mu.Lock()
		delete(s.conns, c)
		s.mu.Unlock()
	}()
	if tc, ok := c.(*net.TCPConn); ok {
		tc.SetNoDelay(true)
	}
	r := bufio.NewReaderSize(c, 64<<10)
	w := bufio.NewWriterSize(c, 64<<10)
	var hdr [4]byte
	for {
		if _, err := io.ReadFull(r, hdr[:]); err != nil {
			return
		}
		n := int(binary.BigEndian.Uint32(hdr[:]))
		if n < 6 || n > MaxFrame {
			return
		}
		frame := make([]byte, n)
		if _, err := io.ReadFull(r, frame); err != nil {
			return
		}
		api := int16(binary.BigEndian.Uint16(frame[0:]))
		corr := frame[2:6]
		resp := s.handler(api, frame[6:])
		if resp == nil {
			continue
		}
		var out [8]byte
		binary.BigEndian.PutUint32(out[0:], uint32(len(resp)+4))
		copy(out[4:], corr)
		w.Write(out[:])
		w.Write(resp)
		if err := w.Flush(); err != nil {
			return
		}
	}
}

// Close stops accepting, closes every connection and waits for connection
// goroutines to exit. Handlers that block (long polls) must be unblocked by
// the caller before or during Close.
func (s *Server) Close() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	s.ln.Close()
	for c := range s.conns {
		c.Close()
	}
	s.mu.Unlock()
	s.wg.Wait()
}

// ErrConnBroken is returned when a connection failed mid-request.
var ErrConnBroken = errors.New("rpc: connection broken")

// Conn is a client connection. It is safe for concurrent use but serialises calls.
type Conn struct {
	mu     sync.Mutex
	c      net.Conn
	r      *bufio.Reader
	addr   string
	corr   int32
	broken bool
}

// Dial connects to addr.
func Dial(addr string, timeout time.Duration) (*Conn, error) {
	c, err := net.DialTimeout("tcp", addr, timeout)
	if err != nil {
		return nil, err
	}
	if tc, ok := c.(*net.TCPConn); ok {
		tc.SetNoDelay(true)
	}
	return &Conn{c: c, r: bufio.NewReaderSize(c, 64<<10), addr: addr}, nil
}

// Close closes the connection.
func (c *Conn) Close() error { return c.c.Close() }

// Broken reports whether the connection hit an I/O error.
func (c *Conn) Broken() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.broken
}

func (c *Conn) send(api int16, body []byte) (int32, error) {
	c.corr++
	buf := make([]byte, 10+len(body))
	binary.BigEndian.PutUint32(buf[0:], uint32(6+len(body)))
	binary.BigEndian.PutUint16(buf[4:], uint16(api))
	binary.BigEndian.PutUint32(buf[6:], uint32(c.corr))
	copy(buf[10:], body)
	_, err := c.c.Write(buf)
	return c.corr, err
}

// Call sends a request and waits for the response, which is decoded into resp.
func (c *Conn) Call(api int16, req, resp protocol.Message, timeout time.Duration) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.broken {
		return ErrConnBroken
	}
	c.c.SetDeadline(time.Now().Add(timeout))
	corr, err := c.send(api, protocol.Marshal(req))
	if err != nil {
		c.fail()
		return err
	}
	var hdr [8]byte
	if _, err := io.ReadFull(c.r, hdr[:]); err != nil {
		c.fail()
		return err
	}
	n := int(binary.BigEndian.Uint32(hdr[:]))
	if n < 4 || n > MaxFrame {
		c.fail()
		return fmt.Errorf("rpc: bad response size %d", n)
	}
	if got := int32(binary.BigEndian.Uint32(hdr[4:])); got != corr {
		c.fail()
		return fmt.Errorf("rpc: correlation id %d, want %d", got, corr)
	}
	body := make([]byte, n-4)
	if _, err := io.ReadFull(c.r, body); err != nil {
		c.fail()
		return err
	}
	return protocol.Unmarshal(body, resp)
}

// Send writes a request that has no response.
func (c *Conn) Send(api int16, req protocol.Message, timeout time.Duration) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.broken {
		return ErrConnBroken
	}
	c.c.SetDeadline(time.Now().Add(timeout))
	if _, err := c.send(api, protocol.Marshal(req)); err != nil {
		c.fail()
		return err
	}
	return nil
}

func (c *Conn) fail() {
	c.broken = true
	c.c.Close()
}

// Pool keeps idle connections per address.
type Pool struct {
	mu          sync.Mutex
	idle        map[string][]*Conn
	closed      bool
	DialTimeout time.Duration
	MaxIdle     int
}

// NewPool returns an empty pool.
func NewPool() *Pool {
	return &Pool{idle: map[string][]*Conn{}, DialTimeout: 2 * time.Second, MaxIdle: 32}
}

func (p *Pool) get(addr string) (*Conn, error) {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil, errors.New("rpc: pool closed")
	}
	if l := p.idle[addr]; len(l) > 0 {
		c := l[len(l)-1]
		p.idle[addr] = l[:len(l)-1]
		p.mu.Unlock()
		return c, nil
	}
	p.mu.Unlock()
	return Dial(addr, p.DialTimeout)
}

func (p *Pool) put(c *Conn) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed || c.Broken() || len(p.idle[c.addr]) >= p.MaxIdle {
		c.Close()
		return
	}
	p.idle[c.addr] = append(p.idle[c.addr], c)
}

// Call performs a request on a pooled connection to addr.
func (p *Pool) Call(addr string, api int16, req, resp protocol.Message, timeout time.Duration) error {
	c, err := p.get(addr)
	if err != nil {
		return err
	}
	err = c.Call(api, req, resp, timeout)
	p.put(c)
	return err
}

// Send performs a no-response request on a pooled connection to addr.
func (p *Pool) Send(addr string, api int16, req protocol.Message, timeout time.Duration) error {
	c, err := p.get(addr)
	if err != nil {
		return err
	}
	err = c.Send(api, req, timeout)
	p.put(c)
	return err
}

// CloseAddr drops idle connections to addr (after it failed).
func (p *Pool) CloseAddr(addr string) {
	p.mu.Lock()
	l := p.idle[addr]
	delete(p.idle, addr)
	p.mu.Unlock()
	for _, c := range l {
		c.Close()
	}
}

// Close closes all idle connections; later calls fail.
func (p *Pool) Close() {
	p.mu.Lock()
	p.closed = true
	all := p.idle
	p.idle = map[string][]*Conn{}
	p.mu.Unlock()
	for _, l := range all {
		for _, c := range l {
			c.Close()
		}
	}
}
