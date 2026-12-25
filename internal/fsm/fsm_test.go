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

func (s *fakeStore) ApplyAll(batches []*command.Batch) []*command.Response {
	out := make([]*command.Response, len(batches))
	for i, b := range batches {
		out[i] = s.Apply(b)
	}
	return out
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

func TestApplyBatch(t *testing.T) {
	fs := &fakeStore{}
	f := New(fs, t.TempDir())
	if got := f.ApplyBatch(nil); len(got) != 0 {
		t.Fatalf("empty batch: %v", got)
	}
	logs := []*raft.Log{
		logEntry(t, 5, "A"),
		{Index: 6, Type: raft.LogConfiguration, Data: []byte("membership")},
		{Index: 7, Type: raft.LogCommand, Data: []byte{0xff, 1, 2}},
		logEntry(t, 8, "B"),
		{Index: 9, Type: raft.LogConfiguration},
	}
	out := f.ApplyBatch(logs)
	if len(out) != len(logs) {
		t.Fatalf("got %d responses", len(out))
	}
	for _, i := range []int{0, 3} {
		resp := out[i].(*command.Response)
		if resp.Err != nil || resp.Index != logs[i].Index || len(resp.Results) != 1 {
			t.Fatalf("response %d: %+v", i, resp)
		}
	}
	if out[1] != nil || out[4] != nil {
		t.Fatalf("membership changes have no response: %v %v", out[1], out[4])
	}
	if resp := out[2].(*command.Response); resp.Err == nil || resp.Index != 7 {
		t.Fatalf("undecodable entry: %+v", resp)
	}
	if len(fs.applied) != 2 || fs.applied[0].Statements[0].SQL != "A" || fs.applied[1].Statements[0].SQL != "B" {
		t.Fatalf("applied: %+v", fs.applied)
	}
	// The index covers the whole batch, including its last entry.
	if f.AppliedIndex() != 9 {
		t.Fatalf("applied index %d", f.AppliedIndex())
	}
	if err := f.WaitApplied(context.Background(), 9); err != nil {
		t.Fatal(err)
	}
}

func TestApplyBatchWithRealStore(t *testing.T) {
	s, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	f := New(s, t.TempDir())
	var _ raft.BatchingFSM = f
	out := f.ApplyBatch([]*raft.Log{
		logEntry(t, 1, "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT UNIQUE)"),
		logEntry(t, 2, "INSERT INTO t(v) VALUES('a')"),
		logEntry(t, 3, "INSERT INTO t(v) VALUES('a')"),
		logEntry(t, 4, "INSERT INTO t(v) VALUES('b')"),
	})
	for i, wantErr := range []bool{false, false, true, false} {
		resp := out[i].(*command.Response)
		if (resp.Err != nil) != wantErr || resp.Index != uint64(i+1) {
			t.Fatalf("response %d: %+v (%v)", i, resp, resp.Err)
		}
	}
	if id := out[3].(*command.Response).Results[0].Result.LastInsertID; id != 2 {
		t.Fatalf("last insert id %d", id)
	}
}
