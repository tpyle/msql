package fsm

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/raft"

	"github.com/tpyle/msql/internal/command"
	"github.com/tpyle/msql/internal/store"
)

// fakeStore records calls and lets tests inject failures.
type fakeStore struct {
	mu          sync.Mutex
	applied     []*command.Batch
	content     []byte
	snapshotErr error
	restoreErr  error
}

func (s *fakeStore) Apply(b *command.Batch) *command.Response {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.applied = append(s.applied, b)
	return &command.Response{Results: make([]command.StatementResult, len(b.Statements))}
}

func (s *fakeStore) Snapshot(path string) error {
	if s.snapshotErr != nil {
		return s.snapshotErr
	}
	return os.WriteFile(path, s.content, 0o600)
}

func (s *fakeStore) Restore(r io.Reader) error {
	if s.restoreErr != nil {
		return s.restoreErr
	}
	data, err := io.ReadAll(r)
	s.content = data
	return err
}

// sink is an in-memory raft.SnapshotSink.
type sink struct {
	bytes.Buffer
	closed, cancelled bool
	failWrite         bool
}

func (s *sink) ID() string    { return "test" }
func (s *sink) Close() error  { s.closed = true; return nil }
func (s *sink) Cancel() error { s.cancelled = true; return nil }
func (s *sink) Write(p []byte) (int, error) {
	if s.failWrite {
		return 0, errors.New("disk full")
	}
	return s.Buffer.Write(p)
}

func logEntry(t *testing.T, index uint64, sql string) *raft.Log {
	t.Helper()
	data, err := command.EncodeBatch(&command.Batch{Statements: []command.Statement{{SQL: sql}}})
	if err != nil {
		t.Fatal(err)
	}
	return &raft.Log{Index: index, Type: raft.LogCommand, Data: data}
}

func TestApply(t *testing.T) {
	fs := &fakeStore{}
	f := New(fs, t.TempDir())
	resp := f.Apply(logEntry(t, 7, "INSERT")).(*command.Response)
	if resp.Err != nil || resp.Index != 7 || len(resp.Results) != 1 {
		t.Fatalf("resp: %+v", resp)
	}
	if len(fs.applied) != 1 || fs.applied[0].Statements[0].SQL != "INSERT" {
		t.Fatalf("applied: %+v", fs.applied)
	}
	if f.AppliedIndex() != 7 {
		t.Fatalf("applied index: %d", f.AppliedIndex())
	}

	resp = f.Apply(&raft.Log{Index: 8, Data: []byte{0xff}}).(*command.Response)
	if resp.Err == nil || resp.Index != 8 {
		t.Fatalf("expected decode error, got %+v", resp)
	}
	if f.AppliedIndex() != 8 {
		t.Fatal("a malformed entry still advances the applied index")
	}
}

func TestWaitApplied(t *testing.T) {
	f := New(&fakeStore{}, t.TempDir())
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := f.WaitApplied(ctx, 1); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v", err)
	}
	done := make(chan error, 1)
	go func() { done <- f.WaitApplied(context.Background(), 3) }()
	for i := uint64(1); i <= 3; i++ {
		f.Apply(logEntry(t, i, "x"))
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("waiter was not woken")
	}
	if err := f.WaitApplied(context.Background(), 2); err != nil {
		t.Fatal(err)
	}
}

func TestSnapshotRestore(t *testing.T) {
	src := &fakeStore{content: []byte("database bytes")}
	f := New(src, t.TempDir())
	f.Apply(logEntry(t, 42, "x"))

	snap, err := f.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	out := &sink{}
	if err := snap.Persist(out); err != nil {
		t.Fatal(err)
	}
	if !out.closed || out.cancelled {
		t.Fatalf("sink state: closed=%v cancelled=%v", out.closed, out.cancelled)
	}
	path := snap.(*snapshot).path
	snap.Release()
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatal("release must delete the staged file")
	}

	dst := &fakeStore{}
	g := New(dst, t.TempDir())
	if err := g.Restore(io.NopCloser(bytes.NewReader(out.Bytes()))); err != nil {
		t.Fatal(err)
	}
	if string(dst.content) != "database bytes" {
		t.Fatalf("content: %q", dst.content)
	}
	if g.AppliedIndex() != 42 {
		t.Fatalf("applied index after restore: %d", g.AppliedIndex())
	}
}

func TestSnapshotErrors(t *testing.T) {
	f := New(&fakeStore{snapshotErr: errors.New("nope")}, t.TempDir())
	if _, err := f.Snapshot(); err == nil {
		t.Fatal("expected error")
	}

	f = New(&fakeStore{}, t.TempDir())
	snap, err := f.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	bad := &sink{failWrite: true}
	if err := snap.Persist(bad); err == nil || !bad.cancelled {
		t.Fatalf("expected cancelled sink, err=%v", err)
	}
	snap.Release()
	if err := snap.Persist(&sink{}); err == nil {
		t.Fatal("persist after release must fail")
	}
}

func TestRestoreErrors(t *testing.T) {
	f := New(&fakeStore{restoreErr: errors.New("nope")}, t.TempDir())
	for name, data := range map[string][]byte{
		"short":     {1, 2},
		"bad magic": bytes.Repeat([]byte{9}, 12),
		"store":     append(append([]byte{}, snapshotMagic[:]...), make([]byte, 8)...),
	} {
		if err := f.Restore(io.NopCloser(bytes.NewReader(data))); err == nil {
			t.Fatalf("%s: expected error", name)
		}
	}
}

// TestWithRealStore runs a snapshot through the SQLite store.
func TestWithRealStore(t *testing.T) {
	open := func() (*store.Store, *FSM) {
		s, err := store.Open(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Close() })
		return s, New(s, t.TempDir())
	}
	_, f := open()
	for i, sql := range []string{"CREATE TABLE t(v TEXT)", "INSERT INTO t VALUES('a')"} {
		if resp := f.Apply(logEntry(t, uint64(i+1), sql)).(*command.Response); resp.Err != nil {
			t.Fatal(resp.Err)
		}
	}
	snap, err := f.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Release()
	out := &sink{}
	if err := snap.Persist(out); err != nil {
		t.Fatal(err)
	}

	s2, g := open()
	if err := g.Restore(io.NopCloser(bytes.NewReader(out.Bytes()))); err != nil {
		t.Fatal(err)
	}
	rows, err := s2.Query(context.Background(), command.Statement{SQL: "SELECT v FROM t"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	row := make([]any, 1)
	if err := rows.Next(row); err != nil || row[0] != "a" {
		t.Fatalf("row: %v %v", row, err)
	}
}
