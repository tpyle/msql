package transport

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"io"
	"math/big"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/raft"
)

func listen(t *testing.T, cfg Config) *Transport {
	t.Helper()
	if cfg.BindAddr == "" {
		cfg.BindAddr = "127.0.0.1:0"
	}
	tr, err := Listen(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tr.Close() })
	return tr
}

// echo is an RPC handler that copies input back to the peer.
func echo(c net.Conn) { _, _ = io.Copy(c, c) }

func roundTrip(t *testing.T, conn net.Conn, msg string) {
	t.Helper()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := conn.Write([]byte(msg)); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, len(msg))
	if _, err := io.ReadFull(conn, buf); err != nil {
		t.Fatal(err)
	}
	if string(buf) != msg {
		t.Fatalf("got %q want %q", buf, msg)
	}
}

func TestRPCAndRaftStreams(t *testing.T) {
	srv := listen(t, Config{Secret: []byte("s3cret")})
	srv.Serve(echo)
	cli := listen(t, Config{Secret: []byte("s3cret")})

	conn, err := cli.Dial(context.Background(), srv.Addr(), StreamRPC)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	roundTrip(t, conn, "hello rpc")

	layer := srv.RaftLayer()
	if layer.Addr().String() != srv.Addr() || layer.Addr().Network() != "tcp" {
		t.Fatalf("layer addr: %v", layer.Addr())
	}
	accepted := make(chan net.Conn, 1)
	go func() {
		c, err := layer.Accept()
		if err == nil {
			accepted <- c
		}
	}()
	rc, err := cli.RaftLayer().Dial("bad address", time.Second)
	if err == nil {
		_ = rc.Close()
		t.Fatal("expected dial error")
	}
	rc, err = cli.RaftLayer().Dial(raftAddr(srv), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rc.Close() }()
	select {
	case sc := <-accepted:
		go echo(sc)
		defer func() { _ = sc.Close() }()
	case <-time.After(5 * time.Second):
		t.Fatal("raft stream was not delivered")
	}
	roundTrip(t, rc, "hello raft")
	if err := layer.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestWrongSecret(t *testing.T) {
	srv := listen(t, Config{Secret: []byte("right")})
	srv.Serve(echo)
	cli := listen(t, Config{Secret: []byte("wrong")})
	_, err := cli.Dial(context.Background(), srv.Addr(), StreamRPC)
	if !errors.Is(err, ErrAuth) {
		t.Fatalf("expected ErrAuth, got %v", err)
	}
}

func TestServerRejectsBadClients(t *testing.T) {
	secret := []byte("k")
	// Client that verifies nothing and sends a bad proof.
	var c2s, s2c bytes.Buffer
	c2s.Write(magic[:])
	c2s.Write([]byte{protocolVersion, StreamRPC})
	c2s.Write(make([]byte, len(ClusterID{})+nonceSize))
	c2s.Write(make([]byte, macSize))
	if _, err := serverHandshake(rw{&c2s, &s2c}, secret, ClusterID{}); !errors.Is(err, ErrAuth) {
		t.Fatalf("expected ErrAuth, got %v", err)
	}
	// Wrong magic.
	c2s.Reset()
	c2s.Write(make([]byte, helloSize))
	if _, err := serverHandshake(rw{&c2s, &s2c}, secret, ClusterID{}); err == nil {
		t.Fatal("expected protocol error")
	}
	// Truncated hello.
	c2s.Reset()
	c2s.Write([]byte("MS"))
	if _, err := serverHandshake(rw{&c2s, &s2c}, secret, ClusterID{}); err == nil {
		t.Fatal("expected read error")
	}
}

func TestClientRejectsBadStatus(t *testing.T) {
	// A server that knows the secret but answers with a failure status.
	a, b := net.Pipe()
	defer func() { _ = a.Close() }()
	defer func() { _ = b.Close() }()
	secret := []byte("k")
	go func() {
		var none ClusterID
		hello := make([]byte, helloSize)
		_, _ = io.ReadFull(b, hello)
		reply := append(make([]byte, nonceSize), none[:]...)
		_, _ = b.Write(append(reply, mac(secret, 's', hello[6+len(none):], none[:])...))
		_, _ = io.ReadFull(b, make([]byte, macSize))
		_, _ = b.Write([]byte{1})
	}()
	if err := clientHandshake(a, secret, StreamRPC, ClusterID{}); !errors.Is(err, ErrAuth) {
		t.Fatalf("expected ErrAuth, got %v", err)
	}
}

type rw struct {
	io.Reader
	io.Writer
}

func TestUnknownStreamIsClosed(t *testing.T) {
	srv := listen(t, Config{})
	srv.Serve(echo)
	cli := listen(t, Config{})
	conn, err := cli.Dial(context.Background(), srv.Addr(), 99)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := conn.Read(make([]byte, 1)); err == nil {
		t.Fatal("expected the server to close the connection")
	}
}

func TestCloseClosesAcceptedConns(t *testing.T) {
	srv := listen(t, Config{})
	srv.Serve(echo)
	cli := listen(t, Config{})
	conn, err := cli.Dial(context.Background(), srv.Addr(), StreamRPC)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	roundTrip(t, conn, "x")
	if err := srv.Close(); err != nil {
		t.Fatal(err)
	}
	_ = srv.Close() // idempotent
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := conn.Read(make([]byte, 1)); err == nil {
		t.Fatal("expected closed connection")
	}
	if _, err := srv.Dial(context.Background(), cli.Addr(), StreamRPC); !errors.Is(err, ErrClosed) {
		t.Fatalf("got %v", err)
	}
	if _, err := srv.RaftLayer().Accept(); !errors.Is(err, ErrClosed) {
		t.Fatalf("got %v", err)
	}
}

func TestDialErrors(t *testing.T) {
	cli := listen(t, Config{HandshakeTimeout: 200 * time.Millisecond})
	// Nothing listens on a closed port.
	dead, _ := net.Listen("tcp", "127.0.0.1:0")
	addr := dead.Addr().String()
	_ = dead.Close()
	if _, err := cli.Dial(context.Background(), addr, StreamRPC); err == nil {
		t.Fatal("expected dial error")
	}
	// A server that never answers the handshake.
	silent, _ := net.Listen("tcp", "127.0.0.1:0")
	defer func() { _ = silent.Close() }()
	if _, err := cli.Dial(context.Background(), silent.Addr().String(), StreamRPC); err == nil {
		t.Fatal("expected handshake timeout")
	}
	if _, err := Listen(Config{BindAddr: "not an address"}); err == nil {
		t.Fatal("expected listen error")
	}
}

func TestTLS(t *testing.T) {
	cfg := selfSigned(t)
	srv := listen(t, Config{TLS: cfg, Secret: []byte("k")})
	srv.Serve(echo)
	cli := listen(t, Config{TLS: cfg, Secret: []byte("k")})
	conn, err := cli.Dial(context.Background(), srv.Addr(), StreamRPC)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	roundTrip(t, conn, "over tls")

	// A plaintext client cannot complete the handshake.
	plain := listen(t, Config{Secret: []byte("k"), HandshakeTimeout: time.Second})
	if _, err := plain.Dial(context.Background(), srv.Addr(), StreamRPC); err == nil {
		t.Fatal("expected failure without TLS")
	}
}

func TestConcurrentDials(t *testing.T) {
	srv := listen(t, Config{Secret: []byte("k")})
	srv.Serve(echo)
	cli := listen(t, Config{Secret: []byte("k")})
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			conn, err := cli.Dial(context.Background(), srv.Addr(), StreamRPC)
			if err != nil {
				t.Error(err)
				return
			}
			defer func() { _ = conn.Close() }()
			roundTrip(t, conn, "ping")
		}()
	}
	wg.Wait()
}

func TestResolveAdvertise(t *testing.T) {
	ifaces := func(addrs ...string) func() ([]net.Addr, error) {
		return func() ([]net.Addr, error) {
			var out []net.Addr
			for _, a := range addrs {
				ip, n, err := net.ParseCIDR(a)
				if err != nil {
					return nil, err
				}
				n.IP = ip
				out = append(out, n)
			}
			return out, nil
		}
	}
	specific := &net.TCPAddr{IP: net.ParseIP("10.0.0.5"), Port: 7000}
	any4 := &net.TCPAddr{IP: net.IPv4zero, Port: 7000}
	cases := []struct {
		name      string
		bound     net.Addr
		advertise string
		ifaces    func() ([]net.Addr, error)
		want      string
		wantErr   bool
	}{
		{"explicit", any4, "db.example:9000", nil, "db.example:9000", false},
		{"explicit without port", any4, "db.example", nil, "db.example:7000", false},
		{"explicit without host", any4, ":9000", nil, "", true},
		{"bound to specific", specific, "", nil, "10.0.0.5:7000", false},
		{"unspecified picks private", any4, "", ifaces("127.0.0.1/8", "169.254.1.1/16", "fe80::1/64", "192.168.1.9/24"), "192.168.1.9:7000", false},
		{"unspecified falls back to loopback", any4, "", ifaces("127.0.0.1/8"), "127.0.0.1:7000", false},
		{"interface error", any4, "", func() ([]net.Addr, error) { return nil, errors.New("boom") }, "", true},
		{"not tcp", &net.UnixAddr{Name: "x"}, "", nil, "", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := resolveAdvertise(tc.bound, tc.advertise, tc.ifaces)
			if (err != nil) != tc.wantErr || got != tc.want {
				t.Fatalf("got %q, %v", got, err)
			}
		})
	}
}

func raftAddr(t *Transport) raft.ServerAddress { return raft.ServerAddress(t.Addr()) }

// selfSigned builds a TLS configuration usable by both ends of a loopback
// connection.
func selfSigned(t *testing.T) *tls.Config {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "msql-test"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	return &tls.Config{
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}},
		RootCAs:      pool,
		ClientCAs:    pool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
		MinVersion:   tls.VersionTLS13,
	}
}

func TestAdvertiseFor(t *testing.T) {
	tests := []struct {
		bind, advertise, want, wantErr string
	}{
		{bind: "127.0.0.1:7000", want: "127.0.0.1:7000"},
		{bind: "127.0.0.1:7000", advertise: "db.example:9000", want: "db.example:9000"},
		{bind: ":7000", advertise: "db.example", want: "db.example:7000"},
		{bind: "0.0.0.0:7000", advertise: "10.1.2.3", want: "10.1.2.3:7000"},
		{bind: "127.0.0.1:0", wantErr: "fixed port"},
		{bind: "nonsense", wantErr: "bind address"},
		{bind: "127.0.0.1:7000", advertise: ":9000", wantErr: "no host"},
	}
	for _, tc := range tests {
		got, err := AdvertiseFor(tc.bind, tc.advertise)
		switch {
		case tc.wantErr != "":
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("AdvertiseFor(%q, %q): got %q, %v", tc.bind, tc.advertise, got, err)
			}
		case err != nil || got != tc.want:
			t.Errorf("AdvertiseFor(%q, %q) = %q, %v; want %q", tc.bind, tc.advertise, got, err, tc.want)
		}
	}
	// Without an advertise address a wildcard bind resolves to some
	// concrete address with the bound port.
	got, err := AdvertiseFor(":7000", "")
	if err != nil || !strings.HasSuffix(got, ":7000") || strings.HasPrefix(got, ":") || strings.HasPrefix(got, "0.0.0.0") {
		t.Errorf("got %q, %v", got, err)
	}
}

// TestDialCancelDuringHandshake checks that cancelling the context ends a
// dial to a peer that accepts the connection and then says nothing.
func TestDialCancelDuringHandshake(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	accepted := make(chan net.Conn, 1)
	go func() {
		if conn, err := ln.Accept(); err == nil {
			accepted <- conn
		}
	}()
	defer func() {
		select {
		case conn := <-accepted:
			_ = conn.Close()
		default:
		}
	}()
	cli := listen(t, Config{Secret: []byte("s3cret")})
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(50*time.Millisecond, cancel)
	began := time.Now()
	conn, err := cli.Dial(ctx, ln.Addr().String(), StreamRPC)
	if err == nil {
		_ = conn.Close()
		t.Fatal("the dial must fail")
	}
	if d := time.Since(began); d > 2*time.Second {
		t.Fatalf("the dial returned after %s", d)
	}
}

func TestClusterIDText(t *testing.T) {
	var none ClusterID
	if !none.IsZero() || none.String() != "" {
		t.Fatalf("zero ID: %q", none.String())
	}
	id, err := NewClusterID()
	if err != nil || id.IsZero() || len(id.String()) != 32 {
		t.Fatalf("got %q, %v", id, err)
	}
	other, _ := NewClusterID()
	if other == id {
		t.Fatal("two new IDs are equal")
	}
	back, err := ParseClusterID(id.String())
	if err != nil || back != id {
		t.Fatalf("got %q, %v", back, err)
	}
	if back, err := ParseClusterID(""); err != nil || !back.IsZero() {
		t.Fatalf("got %q, %v", back, err)
	}
	for _, bad := range []string{"xyz", "abcd", id.String() + "00"} {
		if _, err := ParseClusterID(bad); err == nil {
			t.Errorf("%q must not parse", bad)
		}
	}
}

func TestCompatible(t *testing.T) {
	var none ClusterID
	a, b := ClusterID{1}, ClusterID{2}
	tests := []struct {
		name   string
		stream byte
		x, y   ClusterID
		want   bool
	}{
		{"same, raft", StreamRaft, a, a, true},
		{"same, rpc", StreamRPC, a, a, true},
		{"neither set, raft", StreamRaft, none, none, true},
		{"neither set, rpc", StreamRPC, none, none, true},
		{"different, raft", StreamRaft, a, b, false},
		{"different, rpc", StreamRPC, a, b, false},
		{"one set, raft", StreamRaft, a, none, false},
		{"one set, rpc", StreamRPC, a, none, true},
	}
	for _, tc := range tests {
		if got := compatible(tc.stream, tc.x, tc.y); got != tc.want {
			t.Errorf("%s: got %v", tc.name, got)
		}
		if got := compatible(tc.stream, tc.y, tc.x); got != tc.want {
			t.Errorf("%s, reversed: got %v", tc.name, got)
		}
	}
}

// TestClusterIDHandshake dials between transports with every combination
// of identities and checks who is let in.
func TestClusterIDHandshake(t *testing.T) {
	var none ClusterID
	a, b := ClusterID{1}, ClusterID{2}
	secret := []byte("s3cret")
	tests := []struct {
		name             string
		client, server   ClusterID
		stream           byte
		wantWrongCluster bool
	}{
		{"same cluster, raft", a, a, StreamRaft, false},
		{"same cluster, rpc", a, a, StreamRPC, false},
		{"no identities, raft", none, none, StreamRaft, false},
		{"different clusters, raft", a, b, StreamRaft, true},
		{"different clusters, rpc", a, b, StreamRPC, true},
		{"newcomer asks a cluster", none, a, StreamRPC, false},
		{"cluster asks a newcomer", a, none, StreamRPC, false},
		{"node without identity replicates to a cluster", none, a, StreamRaft, true},
		{"cluster replicates to a node without identity", a, none, StreamRaft, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			srv := listen(t, Config{Secret: secret, ClusterID: tc.server})
			srv.Serve(echo)
			cli := listen(t, Config{Secret: secret})
			cli.SetClusterID(tc.client)
			if cli.ClusterID() != tc.client {
				t.Fatal("the identity was not stored")
			}
			conn, err := cli.Dial(context.Background(), srv.Addr(), tc.stream)
			if err == nil {
				_ = conn.Close()
			}
			if got := errors.Is(err, ErrWrongCluster); got != tc.wantWrongCluster || (err != nil && !got) {
				t.Fatalf("got %v", err)
			}
		})
	}
	// The wrong secret is reported as such whatever the identities are.
	srv := listen(t, Config{Secret: secret, ClusterID: a})
	srv.Serve(echo)
	cli := listen(t, Config{Secret: []byte("other"), ClusterID: b})
	if _, err := cli.Dial(context.Background(), srv.Addr(), StreamRPC); !errors.Is(err, ErrAuth) {
		t.Fatalf("got %v", err)
	}
}

// TestServerReportsWrongCluster checks the accepting side on its own: a
// client that ignores the server's identity is still turned away, and a
// client cannot claim an identity it did not prove.
func TestServerReportsWrongCluster(t *testing.T) {
	secret := []byte("k")
	mine, theirs := ClusterID{1}, ClusterID{2}
	run := func(claimed, proven ClusterID) (byte, error) {
		a, b := net.Pipe()
		defer func() { _ = a.Close() }()
		defer func() { _ = b.Close() }()
		status := make(chan byte, 1)
		go func() {
			hello := append(append([]byte{}, magic[:]...), protocolVersion, StreamRaft)
			hello = append(hello, claimed[:]...)
			hello = append(hello, make([]byte, nonceSize)...)
			_, _ = a.Write(hello)
			reply := make([]byte, nonceSize+len(mine)+macSize)
			_, _ = io.ReadFull(a, reply)
			_, _ = a.Write(mac(secret, 'c', reply[:nonceSize], []byte{StreamRaft}, proven[:]))
			var st [1]byte
			if _, err := io.ReadFull(a, st[:]); err != nil {
				st[0] = 0xff
			}
			status <- st[0]
		}()
		_, err := serverHandshake(b, secret, mine)
		_ = b.Close()
		return <-status, err
	}
	if st, err := run(theirs, theirs); !errors.Is(err, ErrWrongCluster) || st != statusWrongCluster {
		t.Fatalf("got status %d, %v", st, err)
	}
	if st, err := run(mine, theirs); !errors.Is(err, ErrAuth) || st == statusOK {
		t.Fatalf("a claimed identity must be proven: status %d, %v", st, err)
	}
	if st, err := run(mine, mine); err != nil || st != statusOK {
		t.Fatalf("got status %d, %v", st, err)
	}
}
