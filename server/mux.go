package server

import (
	"context"
	"crypto/tls"
	"io"
	"net"
	"os"
	"strings"
	"sync"
	"time"
)

// parseEndpoint splits an etcd URL or host:port into net.Listen/Dial network and address.
func parseEndpoint(raw string) (network, addr string) {
	s := strings.TrimSpace(raw)
	switch {
	case strings.HasPrefix(s, "unixs://"):
		return "unix", strings.TrimPrefix(s, "unixs://")
	case strings.HasPrefix(s, "unix://"):
		return "unix", strings.TrimPrefix(s, "unix://")
	case strings.HasPrefix(s, "https://"):
		return "tcp", strings.TrimPrefix(s, "https://")
	case strings.HasPrefix(s, "http://"):
		return "tcp", strings.TrimPrefix(s, "http://")
	default:
		return "tcp", s
	}
}

// listenEndpoint listens on a TCP or Unix domain socket endpoint.
func listenEndpoint(raw string) (net.Listener, error) {
	network, addr := parseEndpoint(raw)
	if network == "unix" {
		_ = os.Remove(addr)
	}
	var lc net.ListenConfig
	return lc.Listen(context.Background(), network, addr)
}

// chanListener delivers accepted connections from a channel to grpc.Server or http.Server.
type chanListener struct {
	addr   net.Addr
	ch     chan net.Conn
	done   chan struct{}
	closed sync.Once
}

func newChanListener(addr net.Addr) *chanListener {
	return &chanListener{
		addr: addr,
		ch:   make(chan net.Conn, 128),
		done: make(chan struct{}),
	}
}

func (l *chanListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.ch:
		return c, nil
	case <-l.done:
		return nil, net.ErrClosed
	}
}

func (l *chanListener) Close() error {
	l.closed.Do(func() { close(l.done) })
	return nil
}

func (l *chanListener) Addr() net.Addr { return l.addr }

func (l *chanListener) send(c net.Conn) {
	select {
	case l.ch <- c:
	case <-l.done:
		_ = c.Close()
	}
}

// peekConn replays a small peeked prefix before delegating to the underlying net.Conn.
type peekConn struct {
	net.Conn
	prefix []byte
}

func (p *peekConn) Read(b []byte) (int, error) {
	if len(p.prefix) > 0 {
		n := copy(b, p.prefix)
		p.prefix = p.prefix[n:]
		return n, nil
	}
	return p.Conn.Read(b)
}

// clientMux splits HTTP/2 (gRPC) and HTTP/1.1 (/version, /health, /metrics) on the same
// client listener (plaintext or TLS) without forcing gRPC through net/http's slower ServeHTTP.
type clientMux struct {
	base    net.Listener
	grpcLis *chanListener
	httpLis *chanListener
	done    chan struct{}
	closed  sync.Once
}

func newClientMux(base net.Listener, tlsCfg *tls.Config) *clientMux {
	lis := base
	if tlsCfg != nil {
		cloned := tlsCfg.Clone()
		hasH2, hasH1 := false, false
		for _, p := range cloned.NextProtos {
			if p == "h2" {
				hasH2 = true
			} else if p == "http/1.1" {
				hasH1 = true
			}
		}
		if !hasH2 {
			cloned.NextProtos = append([]string{"h2"}, cloned.NextProtos...)
		}
		if !hasH1 {
			cloned.NextProtos = append(cloned.NextProtos, "http/1.1")
		}
		lis = tls.NewListener(base, cloned)
	}
	m := &clientMux{
		base:    lis,
		grpcLis: newChanListener(base.Addr()),
		httpLis: newChanListener(base.Addr()),
		done:    make(chan struct{}),
	}
	go m.serve()
	return m
}

func (m *clientMux) serve() {
	for {
		conn, err := m.base.Accept()
		if err != nil {
			_ = m.Close()
			return
		}
		go m.dispatch(conn)
	}
}

func (m *clientMux) dispatch(conn net.Conn) {
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	var head [4]byte
	n, err := io.ReadFull(conn, head[:])
	if err != nil && n == 0 {
		_ = conn.Close()
		return
	}
	_ = conn.SetReadDeadline(time.Time{})
	pc := &peekConn{Conn: conn, prefix: head[:n]}
	// HTTP/2 connection preface starts with "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".
	if n == 4 && head[0] == 'P' && head[1] == 'R' && head[2] == 'I' && head[3] == ' ' {
		m.grpcLis.send(pc)
		return
	}
	m.httpLis.send(pc)
}

func (m *clientMux) Close() error {
	var err error
	m.closed.Do(func() {
		close(m.done)
		err = m.base.Close()
		_ = m.grpcLis.Close()
		_ = m.httpLis.Close()
	})
	return err
}
