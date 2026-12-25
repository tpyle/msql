// Package fsm adapts the local database to the Raft finite state machine
// interface: committed log entries are decoded into statement batches and
// applied, and snapshots carry a full copy of the database.
package fsm

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"

	"github.com/hashicorp/raft"

	"github.com/tpyle/msql/internal/command"
)

// Store is the part of the local database the FSM drives.
type Store interface {
	// Apply executes a batch atomically.
	Apply(batch *command.Batch) *command.Response
	// ApplyAll executes batches in order, each atomically.
	ApplyAll(batches []*command.Batch) []*command.Response
	// Snapshot writes a copy of the database to a new file at path.
	Snapshot(path string) error
	// Restore replaces the database with the copy read from r.
	Restore(r io.Reader) error
}

// snapshotMagic starts every snapshot stream. It is followed by the 8 byte
// big endian index of the last applied batch and then the database copy.
var snapshotMagic = [4]byte{'M', 'S', 'Q', 'S'}

// FSM implements raft.FSM on top of a Store and tracks the index of the
// last batch applied to it.
type FSM struct {
	store  Store
	tmpDir string
	seq    atomic.Uint64

	// applied is written with mu held, so that waiters cannot miss a wake,
	// and read without it.
	applied atomic.Uint64
	mu      sync.Mutex
	wake    chan struct{}
}

// New returns an FSM that applies batches to store and stages snapshot
// files in tmpDir.
func New(store Store, tmpDir string) *FSM {
	return &FSM{store: store, tmpDir: tmpDir, wake: make(chan struct{})}
}

// Apply implements raft.FSM. The returned value is always a
// *command.Response.
func (f *FSM) Apply(l *raft.Log) any {
	var resp *command.Response
	batch, err := command.DecodeBatch(l.Data)
	if err != nil {
		resp = &command.Response{Err: command.AsError(err)}
	} else {
		resp = f.store.Apply(batch)
	}
	resp.Index = l.Index
	f.setApplied(l.Index)
	return resp
}

// ApplyBatch implements raft.BatchingFSM: Raft hands over all entries that
// were committed together, and the store applies them at a lower cost than
// one at a time. The value returned for a command is a *command.Response.
// The applied index advances once, after the whole batch.
func (f *FSM) ApplyBatch(logs []*raft.Log) []any {
	out := make([]any, len(logs))
	if len(logs) == 0 {
		return out
	}
	resps := make([]*command.Response, len(logs))
	batches := make([]*command.Batch, 0, len(logs))
	at := make([]int, 0, len(logs))
	for i, l := range logs {
		if l.Type != raft.LogCommand {
			continue
		}
		batch, err := command.DecodeBatch(l.Data)
		if err != nil {
			resps[i] = &command.Response{Err: command.AsError(err)}
			continue
		}
		batches = append(batches, batch)
		at = append(at, i)
	}
	for k, resp := range f.store.ApplyAll(batches) {
		resps[at[k]] = resp
	}
	for i, resp := range resps {
		if resp != nil {
			resp.Index = logs[i].Index
			out[i] = resp
		}
	}
	f.setApplied(logs[len(logs)-1].Index)
	return out
}

func (f *FSM) setApplied(index uint64) {
	f.mu.Lock()
	if index > f.applied.Load() {
		f.applied.Store(index)
	}
	close(f.wake)
	f.wake = make(chan struct{})
	f.mu.Unlock()
}

// AppliedIndex returns the log index of the last batch applied to the
// database.
func (f *FSM) AppliedIndex() uint64 { return f.applied.Load() }

// WaitApplied blocks until the batch at the given log index has been
// applied locally or ctx is done.
func (f *FSM) WaitApplied(ctx context.Context, index uint64) error {
	for {
		if f.applied.Load() >= index {
			return nil
		}
		f.mu.Lock()
		applied, wake := f.applied.Load(), f.wake
		f.mu.Unlock()
		if applied >= index {
			return nil
		}
		select {
		case <-wake:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// Snapshot implements raft.FSM. The database is copied before Snapshot
// returns, so the copy matches the applied index exactly.
func (f *FSM) Snapshot() (raft.FSMSnapshot, error) {
	if err := os.MkdirAll(f.tmpDir, 0o700); err != nil {
		return nil, err
	}
	path := filepath.Join(f.tmpDir, fmt.Sprintf("snapshot-%d-%d.tmp", os.Getpid(), f.seq.Add(1)))
	_ = os.Remove(path)
	if err := f.store.Snapshot(path); err != nil {
		return nil, err
	}
	return &snapshot{path: path, index: f.AppliedIndex()}, nil
}

// Restore implements raft.FSM.
func (f *FSM) Restore(rc io.ReadCloser) error {
	defer func() { _ = rc.Close() }()
	var header [12]byte
	if _, err := io.ReadFull(rc, header[:]); err != nil {
		return fmt.Errorf("read snapshot header: %w", err)
	}
	if [4]byte(header[:4]) != snapshotMagic {
		return errors.New("snapshot has an unknown format")
	}
	if err := f.store.Restore(rc); err != nil {
		return err
	}
	f.mu.Lock()
	f.applied.Store(binary.BigEndian.Uint64(header[4:]))
	close(f.wake)
	f.wake = make(chan struct{})
	f.mu.Unlock()
	return nil
}

// snapshot is a staged database copy waiting to be persisted.
type snapshot struct {
	path  string
	index uint64
}

// Persist implements raft.FSMSnapshot.
func (s *snapshot) Persist(sink raft.SnapshotSink) error {
	err := s.write(sink)
	if err != nil {
		_ = sink.Cancel()
		return err
	}
	return sink.Close()
}

func (s *snapshot) write(w io.Writer) error {
	var header [12]byte
	copy(header[:4], snapshotMagic[:])
	binary.BigEndian.PutUint64(header[4:], s.index)
	if _, err := w.Write(header[:]); err != nil {
		return err
	}
	f, err := os.Open(s.path)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	_, err = io.Copy(w, f)
	return err
}

// Release implements raft.FSMSnapshot.
func (s *snapshot) Release() { _ = os.Remove(s.path) }
