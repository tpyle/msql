package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tpyle/msql"
)

func startNode(t testing.TB, id string, extra ...msql.Option) *msql.Node {
	t.Helper()
	opts := append([]msql.Option{
		msql.WithNodeID(id),
		msql.WithInMemory(),
		msql.WithBindAddr("127.0.0.1:0"),
		msql.WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil))),
		msql.WithHeartbeatTimeout(150 * time.Millisecond),
		msql.WithElectionTimeout(150 * time.Millisecond),
		msql.WithMigrations(schema...),
	}, extra...)
	node, err := msql.Open(opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = node.Close() })
	return node
}

func newAPI(node *msql.Node) http.Handler {
	clock := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	api := &API{DB: node.DB(), Node: node, Now: func() time.Time { return clock }}
	return api.Handler()
}

// call performs a request against the handler and decodes the JSON reply
// into out when out is not nil.
func call(t testing.TB, h http.Handler, method, path, body string, out any) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if out != nil {
		if err := json.Unmarshal(rec.Body.Bytes(), out); err != nil {
			t.Fatalf("%s %s: decode %q: %v", method, path, rec.Body.String(), err)
		}
	}
	return rec
}

func TestCRUD(t *testing.T) {
	h := newAPI(startNode(t, "solo", msql.WithBootstrap()))

	var created Todo
	rec := call(t, h, "POST", "/todos", `{"title": "  write docs  "}`, &created)
	if rec.Code != http.StatusCreated || created.ID != 1 || created.Title != "write docs" || created.Done {
		t.Fatalf("create: %d %+v", rec.Code, created)
	}
	if rec.Header().Get("Location") != "/todos/1" {
		t.Fatalf("location: %q", rec.Header().Get("Location"))
	}
	if created.CreatedAt != "2026-12-24T12:00:00Z" || created.UpdatedAt != created.CreatedAt {
		t.Fatalf("timestamps: %+v", created)
	}
	call(t, h, "POST", "/todos", `{"title": "second", "done": true}`, nil)

	var got Todo
	if rec := call(t, h, "GET", "/todos/1", "", &got); rec.Code != http.StatusOK || got != created {
		t.Fatalf("read: %d %+v", rec.Code, got)
	}
	if rec := call(t, h, "GET", "/todos/1?consistent=1", "", &got); rec.Code != http.StatusOK || got != created {
		t.Fatalf("consistent read: %d %+v", rec.Code, got)
	}

	var list []Todo
	if rec := call(t, h, "GET", "/todos", "", &list); rec.Code != http.StatusOK || len(list) != 2 || !list[1].Done {
		t.Fatalf("list: %d %+v", rec.Code, list)
	}

	var updated Todo
	rec = call(t, h, "PUT", "/todos/1", `{"title": "write more docs", "done": true}`, &updated)
	if rec.Code != http.StatusOK || updated.Title != "write more docs" || !updated.Done || updated.ID != 1 {
		t.Fatalf("update: %d %+v", rec.Code, updated)
	}

	if rec := call(t, h, "DELETE", "/todos/1", "", nil); rec.Code != http.StatusNoContent {
		t.Fatalf("delete: %d", rec.Code)
	}
	if rec := call(t, h, "GET", "/todos/1", "", nil); rec.Code != http.StatusNotFound {
		t.Fatalf("read deleted: %d", rec.Code)
	}
	if rec := call(t, h, "GET", "/todos", "", &list); rec.Code != http.StatusOK || len(list) != 1 {
		t.Fatalf("list after delete: %d %+v", rec.Code, list)
	}
	// Deleted IDs are not reused.
	var third Todo
	call(t, h, "POST", "/todos", `{"title": "third"}`, &third)
	if third.ID != 3 {
		t.Fatalf("id reused: %+v", third)
	}
}

func TestEmptyListIsArray(t *testing.T) {
	h := newAPI(startNode(t, "solo", msql.WithBootstrap()))
	rec := call(t, h, "GET", "/todos", "", nil)
	if strings.TrimSpace(rec.Body.String()) != "[]" {
		t.Fatalf("body: %q", rec.Body.String())
	}
}

func TestBadRequests(t *testing.T) {
	h := newAPI(startNode(t, "solo", msql.WithBootstrap()))
	cases := []struct {
		method, path, body string
		want               int
	}{
		{"POST", "/todos", `not json`, http.StatusBadRequest},
		{"POST", "/todos", `{"title": "   "}`, http.StatusBadRequest},
		{"POST", "/todos", `{"title": "x", "extra": 1}`, http.StatusBadRequest},
		{"GET", "/todos/abc", "", http.StatusBadRequest},
		{"GET", "/todos/99", "", http.StatusNotFound},
		{"PUT", "/todos/abc", `{"title": "x"}`, http.StatusBadRequest},
		{"PUT", "/todos/99", `{"title": ""}`, http.StatusBadRequest},
		{"PUT", "/todos/99", `{"title": "x"}`, http.StatusNotFound},
		{"DELETE", "/todos/abc", "", http.StatusBadRequest},
		{"DELETE", "/todos/99", "", http.StatusNotFound},
		{"PATCH", "/todos/1", "", http.StatusMethodNotAllowed},
	}
	for _, tc := range cases {
		var body map[string]string
		rec := call(t, h, tc.method, tc.path, tc.body, nil)
		if rec.Code != tc.want {
			t.Errorf("%s %s %q: got %d want %d", tc.method, tc.path, tc.body, rec.Code, tc.want)
		}
		if tc.want != http.StatusMethodNotAllowed {
			if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil || body["error"] == "" {
				t.Errorf("%s %s: expected a JSON error, got %q", tc.method, tc.path, rec.Body.String())
			}
		}
	}
}

func TestSharedAcrossInstances(t *testing.T) {
	first := startNode(t, "a", msql.WithBootstrap())
	second := startNode(t, "b", msql.WithJoin(first.Addr()))
	ha, hb := newAPI(first), newAPI(second)

	var created Todo
	call(t, hb, "POST", "/todos", `{"title": "from b"}`, &created)
	// The other instance sees it with a consistent read.
	var got Todo
	if rec := call(t, ha, "GET", fmt.Sprintf("/todos/%d?consistent=1", created.ID), "", &got); rec.Code != http.StatusOK || got != created {
		t.Fatalf("read on a: %d %+v", rec.Code, got)
	}
	call(t, ha, "PUT", fmt.Sprintf("/todos/%d", created.ID), `{"title": "from a", "done": true}`, nil)
	var list []Todo
	call(t, hb, "GET", "/todos?consistent=1", "", &list)
	if len(list) != 1 || list[0].Title != "from a" || !list[0].Done {
		t.Fatalf("list on b: %+v", list)
	}

	var info struct {
		Node    string
		Leader  string
		Members []msql.Member
	}
	if rec := call(t, hb, "GET", "/cluster", "", &info); rec.Code != http.StatusOK || info.Node != "b" || info.Leader == "" || len(info.Members) != 2 {
		t.Fatalf("cluster: %d %+v", rec.Code, info)
	}
	if rec := call(t, hb, "GET", "/healthz", "", nil); rec.Code != http.StatusOK {
		t.Fatalf("healthz: %d", rec.Code)
	}
}

func TestConcurrentCreates(t *testing.T) {
	first := startNode(t, "a", msql.WithBootstrap())
	second := startNode(t, "b", msql.WithJoin(first.Addr()))
	handlers := []http.Handler{newAPI(first), newAPI(second)}
	const n = 40
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rec := call(t, handlers[i%2], "POST", "/todos", fmt.Sprintf(`{"title": "t%d"}`, i), nil)
			if rec.Code != http.StatusCreated {
				t.Errorf("create %d: %d %s", i, rec.Code, rec.Body.String())
			}
		}()
	}
	wg.Wait()
	var list []Todo
	call(t, handlers[0], "GET", "/todos?consistent=1", "", &list)
	if len(list) != n {
		t.Fatalf("got %d todos", len(list))
	}
	seen := map[int64]bool{}
	for _, todo := range list {
		if seen[todo.ID] {
			t.Fatalf("duplicate id %d", todo.ID)
		}
		seen[todo.ID] = true
	}
}

// fakeCluster lets tests control what the API sees of the cluster.
type fakeCluster struct {
	leader string
	err    error
}

func (f fakeCluster) ID() string               { return "fake" }
func (f fakeCluster) Leader() (string, string) { return f.leader, "" }
func (f fakeCluster) Members() ([]msql.Member, error) {
	return nil, f.err
}

func TestHealthAndErrorMapping(t *testing.T) {
	api := &API{Node: fakeCluster{err: msql.ErrNoLeader}, Now: time.Now}
	h := api.Handler()
	if rec := call(t, h, "GET", "/healthz", "", nil); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("healthz without leader: %d", rec.Code)
	}
	if rec := call(t, h, "GET", "/cluster", "", nil); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("cluster without leader: %d", rec.Code)
	}
	for err, want := range map[error]int{
		msql.ErrTimeout:        http.StatusServiceUnavailable,
		msql.ErrLeadershipLost: http.StatusServiceUnavailable,
		msql.ErrResultUnknown:  http.StatusServiceUnavailable,
		msql.ErrClosed:         http.StatusServiceUnavailable,
		errors.New("boom"):     http.StatusInternalServerError,
	} {
		rec := httptest.NewRecorder()
		writeDBError(rec, fmt.Errorf("wrapped: %w", err))
		if rec.Code != want {
			t.Errorf("%v: got %d want %d", err, rec.Code, want)
		}
	}
}

func TestOptionsFromEnvironment(t *testing.T) {
	values := map[string]string{
		"NODE_ID": "x", "DATA_DIR": t.TempDir(), "BIND_ADDR": "127.0.0.1:0",
		"BOOTSTRAP": "TRUE", "JOIN": " 127.0.0.1:1 , ,127.0.0.1:2 ", "SHARED_SECRET": "s",
		"ADVERTISE_ADDR": "127.0.0.1",
	}
	getenv := func(key, fallback string) string {
		if v, ok := values[key]; ok {
			return v
		}
		return fallback
	}
	opts := append(options(getenv),
		msql.WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil))),
		msql.WithHeartbeatTimeout(150*time.Millisecond), msql.WithElectionTimeout(150*time.Millisecond))
	node, err := msql.Open(opts...)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = node.Close() }()
	if node.ID() != "x" || !strings.HasPrefix(node.Addr(), "127.0.0.1:") {
		t.Fatalf("node: %s %s", node.ID(), node.Addr())
	}
	// The schema migration ran.
	if _, err := node.DB().Exec("INSERT INTO todos(title, created_at, updated_at) VALUES('a', 'b', 'c')"); err != nil {
		t.Fatal(err)
	}
}

func TestEnvFallback(t *testing.T) {
	t.Setenv("CRUD_TEST_VALUE", "set")
	if env("CRUD_TEST_VALUE", "x") != "set" || env("CRUD_TEST_MISSING", "x") != "x" {
		t.Fatal("env lookup")
	}
}

func TestHealthcheckCommand(t *testing.T) {
	status := http.StatusOK
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/healthz" {
			t.Errorf("unexpected path %s", r.URL.Path)
		}
		w.WriteHeader(status)
	}))
	defer srv.Close()
	_, port, _ := net.SplitHostPort(srv.Listener.Addr().String())
	if err := healthcheck(":" + port); err != nil {
		t.Fatal(err)
	}
	status = http.StatusServiceUnavailable
	if err := healthcheck(":" + port); err == nil {
		t.Fatal("expected an error for an unhealthy instance")
	}
	if err := healthcheck("no-port"); err == nil {
		t.Fatal("expected an error for a bad address")
	}
	srv.Close()
	if err := healthcheck(":" + port); err == nil {
		t.Fatal("expected an error when nothing listens")
	}
}

func BenchmarkCreate(b *testing.B) {
	h := newAPI(startNode(b, "solo", msql.WithBootstrap()))
	body := []byte(`{"title": "benchmark"}`)
	for b.Loop() {
		req := httptest.NewRequest("POST", "/todos", bytes.NewReader(body))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusCreated {
			b.Fatal(rec.Body.String())
		}
	}
}
