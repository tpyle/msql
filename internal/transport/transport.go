// Package transport provides the single TCP listener every node exposes.
// Each connection starts with a handshake that authenticates both ends with
// a shared secret and selects a stream type, so Raft replication and the
// internal RPC protocol share one port. TLS is layered underneath when
// configured.
package transport

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hashicorp/raft"
)

// Stream types selectable during the handshake.
const (
	// StreamRaft carries Raft replication traffic.
	StreamRaft byte = 1
	// StreamRPC carries the internal request/response protocol.
	StreamRPC byte = 2
)

const (
	protocolVersion byte = 4
	nonceSize            = 32
	macSize              = sha256.Size
	statusOK        byte = 0
	// statusWrongCluster tells the dialing side that it authenticated but
	// belongs to a different cluster.
	statusWrongCluster byte = 2
	// helloSize is the length of the first message of the handshake.
	helloSize = 6 + len(ClusterID{}) + nonceSize
)

var magic = [4]byte{'M', 'S', 'Q', 'L'}

// ErrAuth is returned when the peer does not hold the same shared secret.
var ErrAuth = errors.New("transport: peer authentication failed")

// ErrWrongCluster is returned when the peer belongs to a different cluster,
// or when only one of the two ends knows which cluster it belongs to and
// the connection is for replication.
var ErrWrongCluster = errors.New("transport: peer belongs to a different cluster")

// ClusterID identifies a cluster. The zero value means that the node does
// not know of an identity: it has not joined a cluster yet, or its cluster
// was created before clusters had one.
type ClusterID [16]byte

// IsZero reports whether the ID is unset.
func (id ClusterID) IsZero() bool { return id == ClusterID{} }

// String returns the ID in hexadecimal, or an empty string when unset.
func (id ClusterID) String() string {
	if id.IsZero() {
		return ""
	}
	return hex.EncodeToString(id[:])
}

// ParseClusterID is the inverse of ClusterID.String.
func ParseClusterID(s string) (ClusterID, error) {
	var id ClusterID
	if s == "" {
		return id, nil
	}
	b, err := hex.DecodeString(s)
	if err != nil || len(b) != len(id) {
		return id, fmt.Errorf("transport: %q is not a cluster ID", s)
	}
	copy(id[:], b)
	return id, nil
}

// NewClusterID returns a random cluster ID.
func NewClusterID() (ClusterID, error) {
	var id ClusterID
	for id.IsZero() {
		if _, err := rand.Read(id[:]); err != nil {
			return id, err
		}
	}
	return id, nil
}

// compatible reports whether two nodes with the given cluster IDs may
// talk over a stream of the given type. Nodes of different clusters never
// may. When only one of them has an ID, replication is refused, because
// that would let a node with state of its own be drawn into a cluster it
// does not belong to; requests are allowed, because a new node has to ask
// a cluster for its ID before it can join.
func compatible(stream byte, a, b ClusterID) bool {
	switch {
	case a == b:
		return true
	case a.IsZero() || b.IsZero():
		return stream == StreamRPC
	default:
		return false
	}
}

// ErrClosed is returned once the transport is closed.
var ErrClosed = errors.New("transport: closed")

// Config configures a Transport.
type Config struct {
	// BindAddr is the host:port to listen on. Port 0 picks a free port.
	BindAddr string
	// AdvertiseAddr is the host:port other nodes use to reach this node.
	// When empty it is derived from the bound address.
	AdvertiseAddr string
	// TLS, when set, wraps every connection in TLS. The same configuration
	// is used for accepting and for dialing.
	TLS *tls.Config
	// Secret is the shared secret both ends of a connection must hold.
	Secret []byte
	// ClusterID is the identity of the node's cluster when it starts. It
	// can be set later with SetClusterID.
	ClusterID ClusterID
	// HandshakeTimeout bounds the handshake. Zero means 10 seconds.
	HandshakeTimeout time.Duration
	// InterfaceAddrs lists the local interface addresses and is used to
	// pick an advertise address when binding to all interfaces. Nil means
	// net.InterfaceAddrs.
	InterfaceAddrs func() ([]net.Addr, error)
}

// Transport owns the listener and dials peers.
type Transport struct {
	cfg       Config
	ln        net.Listener
	advertise string
	raftCh    chan net.Conn
	closeCh   chan struct{}
	closeOnce sync.Once
	wg        sync.WaitGroup

	mu    sync.Mutex
	conns map[net.Conn]struct{}

	cluster atomic.Pointer[ClusterID]
}

// ClusterID returns the cluster identity presented to peers.
func (t *Transport) ClusterID() ClusterID { return *t.cluster.Load() }

// SetClusterID changes the cluster identity presented to peers. It applies
// to connections made from then on.
func (t *Transport) SetClusterID(id ClusterID) { t.cluster.Store(&id) }

// Listen binds the listener. Connections are not accepted until Serve is
// called.
func Listen(cfg Config) (*Transport, error) {
	if cfg.HandshakeTimeout <= 0 {
		cfg.HandshakeTimeout = 10 * time.Second
	}
	if cfg.InterfaceAddrs == nil {
		cfg.InterfaceAddrs = net.InterfaceAddrs
	}
	ln, err := net.Listen("tcp", cfg.BindAddr)
	if err != nil {
		return nil, fmt.Errorf("transport: listen on %q: %w", cfg.BindAddr, err)
	}
	advertise, err := resolveAdvertise(ln.Addr(), cfg.AdvertiseAddr, cfg.InterfaceAddrs)
	if err != nil {
		_ = ln.Close()
		return nil, err
	}
	t := &Transport{
		cfg:       cfg,
		ln:        ln,
		advertise: advertise,
		raftCh:    make(chan net.Conn),
		closeCh:   make(chan struct{}),
		conns:     make(map[net.Conn]struct{}),
	}
	t.SetClusterID(cfg.ClusterID)
	return t, nil
}

// resolveAdvertise picks the address peers should dial. An explicit
// advertise address wins; a missing port is filled in from the bound port.
// When bound to all interfaces the first non-loopback IPv4 address is used,
// falling back to loopback.
func resolveAdvertise(bound net.Addr, advertise string, ifaces func() ([]net.Addr, error)) (string, error) {
	tcp, ok := bound.(*net.TCPAddr)
	if !ok {
		return "", fmt.Errorf("transport: unexpected listener address %v", bound)
	}
	port := strconv.Itoa(tcp.Port)
	if advertise != "" {
		host, p, err := net.SplitHostPort(advertise)
		if err != nil {
			// No port given: reuse the bound port.
			return net.JoinHostPort(advertise, port), nil
		}
		if host == "" {
			return "", fmt.Errorf("transport: advertise address %q has no host", advertise)
		}
		return net.JoinHostPort(host, p), nil
	}
	if !tcp.IP.IsUnspecified() {
		return tcp.String(), nil
	}
	addrs, err := ifaces()
	if err != nil {
		return "", fmt.Errorf("transport: list interface addresses: %w", err)
	}
	for _, a := range addrs {
		ipn, ok := a.(*net.IPNet)
		if !ok || ipn.IP.IsLoopback() || ipn.IP.To4() == nil || ipn.IP.IsLinkLocalUnicast() {
			continue
		}
		return net.JoinHostPort(ipn.IP.String(), port), nil
	}
	return net.JoinHostPort("127.0.0.1", port), nil
}

// AdvertiseFor returns the address a node listening on bind would give its
// peers, without listening. bind must name a fixed port, because the
// address has to be the one the node will have when it starts.
func AdvertiseFor(bind, advertise string) (string, error) {
	tcp, err := net.ResolveTCPAddr("tcp", bind)
	if err != nil {
		return "", fmt.Errorf("transport: bind address %q: %w", bind, err)
	}
	if tcp.Port == 0 {
		return "", fmt.Errorf("transport: bind address %q needs a fixed port", bind)
	}
	if tcp.IP == nil {
		tcp.IP = net.IPv4zero
	}
	return resolveAdvertise(tcp, advertise, net.InterfaceAddrs)
}

// Addr returns the address other nodes should use to reach this node.
func (t *Transport) Addr() string { return t.advertise }

// Serve starts accepting connections. RPC streams are handed to rpc, each
// on its own goroutine; the handler owns the connection but Close also
// closes it. Raft streams are delivered through RaftLayer.
func (t *Transport) Serve(rpc func(net.Conn)) {
	t.wg.Add(1)
	go func() {
		defer t.wg.Done()
		for {
			conn, err := t.ln.Accept()
			if err != nil {
				select {
				case <-t.closeCh:
					return
				default:
				}
				var ne net.Error
				if errors.As(err, &ne) && ne.Timeout() {
					continue
				}
				if errors.Is(err, net.ErrClosed) {
					return
				}
				time.Sleep(10 * time.Millisecond)
				continue
			}
			t.wg.Add(1)
			go func() {
				defer t.wg.Done()
				t.accept(conn, rpc)
			}()
		}
	}()
}

func (t *Transport) accept(conn net.Conn, rpc func(net.Conn)) {
	if t.cfg.TLS != nil {
		conn = tls.Server(conn, t.cfg.TLS)
	}
	_ = conn.SetDeadline(time.Now().Add(t.cfg.HandshakeTimeout))
	stream, err := serverHandshake(conn, t.cfg.Secret, t.ClusterID())
	if err != nil {
		_ = conn.Close()
		return
	}
	_ = conn.SetDeadline(time.Time{})
	switch stream {
	case StreamRaft:
		select {
		case t.raftCh <- conn:
		case <-t.closeCh:
			_ = conn.Close()
		}
	case StreamRPC:
		if !t.track(conn) {
			_ = conn.Close()
			return
		}
		defer t.untrack(conn)
		rpc(conn)
	default:
		_ = conn.Close()
	}
}

func (t *Transport) track(conn net.Conn) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	select {
	case <-t.closeCh:
		return false
	default:
	}
	t.conns[conn] = struct{}{}
	return true
}

func (t *Transport) untrack(conn net.Conn) {
	t.mu.Lock()
	delete(t.conns, conn)
	t.mu.Unlock()
	_ = conn.Close()
}

// Dial opens an authenticated stream of the given type to addr.
func (t *Transport) Dial(ctx context.Context, addr string, stream byte) (net.Conn, error) {
	select {
	case <-t.closeCh:
		return nil, ErrClosed
	default:
	}
	ctx, cancel := context.WithTimeout(ctx, t.cfg.HandshakeTimeout)
	defer cancel()
	var d net.Dialer
	conn, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	if t.cfg.TLS != nil {
		cfg := t.cfg.TLS
		if cfg.ServerName == "" && !cfg.InsecureSkipVerify {
			cfg = cfg.Clone()
			if host, _, err := net.SplitHostPort(addr); err == nil {
				cfg.ServerName = host
			}
		}
		conn = tls.Client(conn, cfg)
	}
	deadline, _ := ctx.Deadline()
	_ = conn.SetDeadline(deadline)
	// A caller that gives up must not wait for a peer that accepted the
	// connection and then stays silent.
	stop := context.AfterFunc(ctx, func() { _ = conn.SetDeadline(time.Unix(1, 0)) })
	err = clientHandshake(conn, t.cfg.Secret, stream, t.ClusterID())
	if !stop() || err != nil {
		_ = conn.Close()
		if err == nil {
			err = ctx.Err()
		}
		return nil, fmt.Errorf("transport: handshake with %s: %w", addr, err)
	}
	_ = conn.SetDeadline(time.Time{})
	return conn, nil
}

// Close stops the listener and closes every RPC connection it accepted.
func (t *Transport) Close() error {
	var err error
	t.closeOnce.Do(func() {
		close(t.closeCh)
		err = t.ln.Close()
		t.mu.Lock()
		for c := range t.conns {
			_ = c.Close()
		}
		t.mu.Unlock()
		t.wg.Wait()
	})
	return err
}

func mac(secret []byte, label byte, parts ...[]byte) []byte {
	h := hmac.New(sha256.New, secret)
	h.Write([]byte{label})
	for _, p := range parts {
		h.Write(p)
	}
	return h.Sum(nil)
}

// clientHandshake runs the dialing side of the handshake:
//
//	client -> server: magic, version, stream type, client cluster ID, client nonce
//	server -> client: server nonce, server cluster ID, HMAC(secret, 's', client nonce, server cluster ID)
//	client -> server: HMAC(secret, 'c', server nonce, stream type, client cluster ID)
//	server -> client: status byte
//
// Each side proves knowledge of the secret over a nonce chosen by the
// other, and the proof covers the cluster ID it claims. Either side ends
// the handshake with ErrWrongCluster when the IDs do not go together.
func clientHandshake(conn io.ReadWriter, secret []byte, stream byte, id ClusterID) error {
	hello := make([]byte, 0, helloSize)
	hello = append(hello, magic[:]...)
	hello = append(hello, protocolVersion, stream)
	hello = append(hello, id[:]...)
	nonce := make([]byte, nonceSize)
	if _, err := rand.Read(nonce); err != nil {
		return err
	}
	hello = append(hello, nonce...)
	if _, err := conn.Write(hello); err != nil {
		return err
	}
	reply := make([]byte, nonceSize+len(id)+macSize)
	if _, err := io.ReadFull(conn, reply); err != nil {
		return err
	}
	serverNonce, serverID, proof := reply[:nonceSize], ClusterID(reply[nonceSize:nonceSize+len(id)]), reply[nonceSize+len(id):]
	if !hmac.Equal(proof, mac(secret, 's', nonce, serverID[:])) {
		return ErrAuth
	}
	if !compatible(stream, id, serverID) {
		return ErrWrongCluster
	}
	if _, err := conn.Write(mac(secret, 'c', serverNonce, []byte{stream}, id[:])); err != nil {
		return err
	}
	var status [1]byte
	if _, err := io.ReadFull(conn, status[:]); err != nil {
		return err
	}
	switch status[0] {
	case statusOK:
		return nil
	case statusWrongCluster:
		return ErrWrongCluster
	default:
		return ErrAuth
	}
}

// serverHandshake runs the accepting side of the handshake and returns the
// requested stream type.
func serverHandshake(conn io.ReadWriter, secret []byte, id ClusterID) (byte, error) {
	hello := make([]byte, helloSize)
	if _, err := io.ReadFull(conn, hello); err != nil {
		return 0, err
	}
	if [4]byte(hello[:4]) != magic || hello[4] != protocolVersion {
		return 0, errors.New("transport: unknown protocol")
	}
	stream := hello[5]
	clientID := ClusterID(hello[6 : 6+len(id)])
	clientNonce := hello[6+len(id):]
	nonce := make([]byte, nonceSize)
	if _, err := rand.Read(nonce); err != nil {
		return 0, err
	}
	reply := append(append(append([]byte{}, nonce...), id[:]...), mac(secret, 's', clientNonce, id[:])...)
	if _, err := conn.Write(reply); err != nil {
		return 0, err
	}
	proof := make([]byte, macSize)
	if _, err := io.ReadFull(conn, proof); err != nil {
		return 0, err
	}
	if !hmac.Equal(proof, mac(secret, 'c', nonce, []byte{stream}, clientID[:])) {
		return 0, ErrAuth
	}
	if !compatible(stream, id, clientID) {
		_, _ = conn.Write([]byte{statusWrongCluster})
		return 0, ErrWrongCluster
	}
	if _, err := conn.Write([]byte{statusOK}); err != nil {
		return 0, err
	}
	return stream, nil
}

// RaftLayer returns the raft.StreamLayer backed by this transport.
func (t *Transport) RaftLayer() raft.StreamLayer { return &raftLayer{t: t} }

type raftLayer struct{ t *Transport }

// Accept implements net.Listener.
func (l *raftLayer) Accept() (net.Conn, error) {
	select {
	case conn := <-l.t.raftCh:
		return conn, nil
	case <-l.t.closeCh:
		return nil, ErrClosed
	}
}

// Close implements net.Listener. The listener is owned by the Transport.
func (l *raftLayer) Close() error { return nil }

// Addr implements net.Listener and reports the advertised address.
func (l *raftLayer) Addr() net.Addr { return advertiseAddr(l.t.advertise) }

// Dial implements raft.StreamLayer.
func (l *raftLayer) Dial(address raft.ServerAddress, timeout time.Duration) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return l.t.Dial(ctx, string(address), StreamRaft)
}

type advertiseAddr string

func (a advertiseAddr) Network() string { return "tcp" }
func (a advertiseAddr) String() string  { return string(a) }
