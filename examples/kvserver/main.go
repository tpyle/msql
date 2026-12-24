// Command kvserver is a small replicated key-value HTTP service. Run
// several instances to form a cluster:
//
//	kvserver -id a -data /tmp/kv-a -raft 127.0.0.1:7001 -http 127.0.0.1:8001 -bootstrap
//	kvserver -id b -data /tmp/kv-b -raft 127.0.0.1:7002 -http 127.0.0.1:8002 -join 127.0.0.1:7001
//	kvserver -id c -data /tmp/kv-c -raft 127.0.0.1:7003 -http 127.0.0.1:8003 -join 127.0.0.1:7001
//
// Then write through one instance and read through another:
//
//	curl -X PUT -d world http://127.0.0.1:8002/kv/hello
//	curl http://127.0.0.1:8003/kv/hello
//	curl http://127.0.0.1:8001/members
//
// Stop an instance with Ctrl-C to shut it down while it stays a member
// (restart it with the same flags), or send SIGTERM to make it leave the
// cluster permanently.
package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/tpyle/msql"
)

func main() {
	var (
		id        = flag.String("id", "", "unique node ID")
		dataDir   = flag.String("data", "", "data directory")
		raftAddr  = flag.String("raft", "127.0.0.1:7001", "address for cluster traffic")
		httpAddr  = flag.String("http", "127.0.0.1:8001", "address for the HTTP API")
		join      = flag.String("join", "", "comma separated addresses of existing members")
		bootstrap = flag.Bool("bootstrap", false, "form a new cluster")
		secret    = flag.String("secret", "", "shared cluster secret")
	)
	flag.Parse()

	opts := []msql.Option{
		msql.WithNodeID(*id),
		msql.WithDataDir(*dataDir),
		msql.WithBindAddr(*raftAddr),
		msql.WithSharedSecret(*secret),
		msql.WithMigrations(msql.Migration{
			Version: 1, Name: "create kv",
			SQL: "CREATE TABLE kv(key TEXT PRIMARY KEY, value TEXT NOT NULL, updated_at TEXT NOT NULL)",
		}),
	}
	if *bootstrap {
		opts = append(opts, msql.WithBootstrap())
	}
	if *join != "" {
		opts = append(opts, msql.WithJoin(strings.Split(*join, ",")...))
	}
	node, err := msql.Open(opts...)
	if err != nil {
		log.Fatal(err)
	}

	srv := &http.Server{Addr: *httpAddr, Handler: newHandler(node), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatal(err)
		}
	}()
	log.Printf("node %s serving HTTP on %s, cluster traffic on %s", node.ID(), *httpAddr, node.Addr())

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
	got := <-sig
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	_ = srv.Shutdown(ctx)
	if got == syscall.SIGTERM {
		log.Print("leaving the cluster")
		err = node.Leave(ctx)
	} else {
		log.Print("shutting down, staying a member")
		err = node.Close()
	}
	if err != nil {
		log.Fatal(err)
	}
}

func newHandler(node *msql.Node) http.Handler {
	db := node.DB()
	mux := http.NewServeMux()

	mux.HandleFunc("GET /kv/{key}", func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		// ?consistent=1 asks for a linearizable read.
		if r.URL.Query().Get("consistent") != "" {
			ctx = msql.WithConsistency(ctx, msql.ReadLinearizable)
		}
		var value string
		err := db.QueryRowContext(ctx, "SELECT value FROM kv WHERE key = ?", r.PathValue("key")).Scan(&value)
		switch {
		case errors.Is(err, sql.ErrNoRows):
			http.NotFound(w, r)
		case err != nil:
			fail(w, err)
		default:
			_, _ = io.WriteString(w, value)
		}
	})

	mux.HandleFunc("PUT /kv/{key}", func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		// The timestamp is computed here and passed as a parameter:
		// replicated writes must not call datetime('now') themselves.
		now := time.Now().UTC().Format(time.RFC3339)
		_, err = db.ExecContext(r.Context(),
			`INSERT INTO kv(key, value, updated_at) VALUES(?, ?, ?)
			 ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at`,
			r.PathValue("key"), string(body), now)
		if err != nil {
			fail(w, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})

	mux.HandleFunc("DELETE /kv/{key}", func(w http.ResponseWriter, r *http.Request) {
		if _, err := db.ExecContext(r.Context(), "DELETE FROM kv WHERE key = ?", r.PathValue("key")); err != nil {
			fail(w, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})

	mux.HandleFunc("GET /members", func(w http.ResponseWriter, _ *http.Request) {
		members, err := node.Members()
		if err != nil {
			fail(w, err)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(members)
	})
	return mux
}

func fail(w http.ResponseWriter, err error) {
	status := http.StatusInternalServerError
	if errors.Is(err, msql.ErrNoLeader) || errors.Is(err, msql.ErrTimeout) {
		status = http.StatusServiceUnavailable
	}
	http.Error(w, err.Error(), status)
}
