package cluster

import (
	"context"
	"encoding/gob"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tpyle/msql/internal/command"
	"github.com/tpyle/msql/internal/transport"
)

// op identifies an internal RPC.
type op uint8

const (
	// opExecute applies a batch; only the leader accepts it.
	opExecute op = iota + 1
	// opQuery runs a linearizable read on the leader.
	opQuery
	// opBegin opens an interactive transaction bound to the connection.
	opBegin
	// opTxExec runs a statement in the connection's transaction.
	opTxExec
	// opTxQuery runs a query in the connection's transaction.
	opTxQuery
	// opCommit commits the connection's transaction.
	opCommit
	// opRollback rolls the connection's transaction back.
	opRollback
	// opJoin adds a server to the cluster.
	opJoin
	// opRemove removes a server from the cluster.
	opRemove
	// opTransfer hands leadership to another voter.
	opTransfer
	// opIdentify returns the identity of the node's cluster. Every node
	// answers it, not only the leader.
	opIdentify
)

// request is the message sent from one node to another. A connection
// carries one request at a time, each answered by exactly one reply.
type request struct {
	Op    op
	Batch *command.Batch
	Stmt  command.Statement
	// ID, Addr and Voter describe the server for opJoin, opRemove and
	// opTransfer.
	ID    string
	Addr  string
	Voter bool
	// ClusterID is the identity of the cluster the sender of an opJoin
	// takes itself to be a member of.
	ClusterID string
}

// reply answers a request.
type reply struct {
	Err    *command.Error
	Resp   *command.Response
	Rows   *command.Rows
	Result command.Result
	// Index is the Raft log index the caller should wait for locally to
	// observe the effect of the request.
	Index uint64
	// ClusterID answers opIdentify.
	ClusterID string
}

func errReply(err error) *reply { return &reply{Err: command.AsError(err)} }

// dialer opens RPC streams to other nodes.
type dialer interface {
	Dial(ctx context.Context, addr string, stream byte) (net.Conn, error)
}

// peerConn is a client connection to another node.
type peerConn struct {
	addr string
	conn net.Conn
	enc  *gob.Encoder
	dec  *gob.Decoder

	// idleDone is closed when the idle watcher has stopped, and dead is set
	// by the watcher when it saw the peer close the connection.
	idleDone chan struct{}
	dead     atomic.Bool
}

// watchIdle starts watching an idle connection for closure by the peer.
// The protocol is strictly request/response, so an idle connection never
// receives data: a read only returns when the connection breaks. Knowing
// this before the connection is reused avoids sending a write into a dead
// connection, whose outcome would then have to be reported as unknown.
func (p *peerConn) watchIdle() {
	p.idleDone = make(chan struct{})
	go func() {
		defer close(p.idleDone)
		var b [1]byte
		n, err := p.conn.Read(b[:])
		var ne net.Error
		if n > 0 || !errors.As(err, &ne) || !ne.Timeout() {
			p.dead.Store(true)
		}
	}()
}

// stopIdle stops the idle watcher and reports whether the connection is
// still usable.
func (p *peerConn) stopIdle() bool {
	_ = p.conn.SetReadDeadline(time.Unix(1, 0))
	<-p.idleDone
	_ = p.conn.SetReadDeadline(time.Time{})
	return !p.dead.Load()
}

// call sends req and waits for the reply. sent reports whether the request
// may have reached the peer, in which case a failure leaves its outcome
// unknown. A connection that returned an error must be closed.
func (p *peerConn) call(ctx context.Context, req *request) (rep *reply, sent bool, err error) {
	stop := context.AfterFunc(ctx, func() { _ = p.conn.SetDeadline(time.Unix(1, 0)) })
	defer stop()
	if err := p.enc.Encode(req); err != nil {
		return nil, false, ctxErr(ctx, err)
	}
	rep = new(reply)
	if err := p.dec.Decode(rep); err != nil {
		return nil, true, ctxErr(ctx, err)
	}
	return rep, true, nil
}

func ctxErr(ctx context.Context, err error) error {
	if cerr := ctx.Err(); cerr != nil {
		return cerr
	}
	return err
}

func (p *peerConn) close() { _ = p.conn.Close() }

// connPool keeps idle client connections per peer address.
type connPool struct {
	dialer dialer

	mu     sync.Mutex
	idle   map[string][]*peerConn
	closed bool
}

// maxIdlePerPeer bounds the idle connections kept per address.
const maxIdlePerPeer = 4

func newConnPool(d dialer) *connPool {
	return &connPool{dialer: d, idle: make(map[string][]*peerConn)}
}

// get returns an idle connection to addr or dials a new one.
func (p *connPool) get(ctx context.Context, addr string) (*peerConn, error) {
	for {
		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			return nil, errClosed
		}
		list := p.idle[addr]
		if len(list) == 0 {
			p.mu.Unlock()
			break
		}
		pc := list[len(list)-1]
		p.idle[addr] = list[:len(list)-1]
		p.mu.Unlock()
		if pc.stopIdle() {
			return pc, nil
		}
		pc.close()
	}
	conn, err := p.dialer.Dial(ctx, addr, transport.StreamRPC)
	if err != nil {
		return nil, err
	}
	return &peerConn{addr: addr, conn: conn, enc: gob.NewEncoder(conn), dec: gob.NewDecoder(conn)}, nil
}

// put returns a healthy connection to the pool.
func (p *connPool) put(pc *peerConn) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed || len(p.idle[pc.addr]) >= maxIdlePerPeer {
		pc.close()
		return
	}
	pc.watchIdle()
	p.idle[pc.addr] = append(p.idle[pc.addr], pc)
}

// discard closes a failed connection together with the idle connections to
// the same peer, which are likely broken too.
func (p *connPool) discard(pc *peerConn) {
	pc.close()
	p.mu.Lock()
	list := p.idle[pc.addr]
	delete(p.idle, pc.addr)
	p.mu.Unlock()
	for _, c := range list {
		c.close()
	}
}

func (p *connPool) close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.closed = true
	for _, list := range p.idle {
		for _, c := range list {
			c.close()
		}
	}
	p.idle = nil
}

// callAddr sends a single request to a specific node.
func (c *Cluster) callAddr(ctx context.Context, addr string, req *request) (rep *reply, sent bool, err error) {
	pc, err := c.pool.get(ctx, addr)
	if err != nil {
		return nil, false, err
	}
	rep, sent, err = pc.call(ctx, req)
	if err != nil {
		c.pool.discard(pc)
		return nil, sent, err
	}
	c.pool.put(pc)
	return rep, true, nil
}

// handleConn serves the requests of one inbound RPC connection. A
// transaction opened on the connection is rolled back when it closes.
func (c *Cluster) handleConn(conn net.Conn) {
	dec := gob.NewDecoder(conn)
	enc := gob.NewEncoder(conn)
	var tx *leaderTx
	defer func() {
		if tx != nil {
			tx.Rollback()
		}
	}()
	noTx := command.Errorf(command.ErrTxDone, "no transaction is open on this connection")
	for {
		var req request
		if err := dec.Decode(&req); err != nil {
			return
		}
		var rep *reply
		switch req.Op {
		case opBegin:
			if tx != nil {
				tx.Rollback()
				tx = nil
			}
			ctx, cancel := context.WithTimeout(c.ctx, c.cfg.ApplyTimeout)
			var err *command.Error
			tx, err = c.beginLeaderTx(ctx)
			cancel()
			rep = &reply{Err: err}
		case opTxExec, opTxQuery, opCommit, opRollback:
			if tx == nil {
				rep = &reply{Err: noTx}
				break
			}
			ctx, cancel := context.WithTimeout(c.ctx, c.cfg.TxTimeout)
			rep = new(reply)
			switch req.Op {
			case opTxExec:
				rep.Result, rep.Err = tx.exec(ctx, req.Stmt)
			case opTxQuery:
				rep.Rows, rep.Err = tx.query(ctx, req.Stmt)
			case opCommit:
				rep.Index, rep.Err = tx.commit()
				tx = nil
			case opRollback:
				tx.Rollback()
				tx = nil
			}
			cancel()
		default:
			ctx, cancel := context.WithTimeout(c.ctx, c.cfg.ApplyTimeout)
			rep = c.serve(ctx, &req)
			cancel()
		}
		if err := enc.Encode(rep); err != nil {
			return
		}
	}
}
