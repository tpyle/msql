// Command crud is a small replicated to-do list service: a JSON REST API
// backed by msql. Each instance is one cluster node; a request sent to any
// instance reads and writes the same data.
//
// It is configured through environment variables so it can run unchanged in
// containers; see the docker-compose.yml next to this file.
//
//	NODE_ID         unique node ID (default: host name)
//	DATA_DIR        data directory (default: /data)
//	BIND_ADDR       address for cluster traffic (default: :7000)
//	ADVERTISE_ADDR  address other nodes dial (default: derived from BIND_ADDR)
//	HTTP_ADDR       address of the REST API (default: :8080)
//	BOOTSTRAP       "true" on the one node that creates the cluster
//	JOIN            comma separated addresses of cluster members
//	SHARED_SECRET   secret shared by all nodes
//
// Running "crud healthcheck" queries the local instance and exits non-zero
// when it is not healthy, which serves as the container health check.
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/tpyle/msql"
)

// schema is the list of migrations every instance applies at startup.
var schema = []msql.Migration{{
	Version: 1,
	Name:    "create todos",
	SQL: `CREATE TABLE todos(
		id         INTEGER PRIMARY KEY AUTOINCREMENT,
		title      TEXT NOT NULL,
		done       BOOLEAN NOT NULL DEFAULT 0,
		created_at TEXT NOT NULL,
		updated_at TEXT NOT NULL
	)`,
}}

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

// options translates the environment into msql options.
func options(getenv func(key, fallback string) string) []msql.Option {
	opts := []msql.Option{
		msql.WithDataDir(getenv("DATA_DIR", "/data")),
		msql.WithBindAddr(getenv("BIND_ADDR", ":7000")),
		msql.WithSharedSecret(getenv("SHARED_SECRET", "")),
		msql.WithMigrations(schema...),
	}
	if id := getenv("NODE_ID", ""); id != "" {
		opts = append(opts, msql.WithNodeID(id))
	}
	if addr := getenv("ADVERTISE_ADDR", ""); addr != "" {
		opts = append(opts, msql.WithAdvertiseAddr(addr))
	}
	if strings.EqualFold(getenv("BOOTSTRAP", ""), "true") {
		opts = append(opts, msql.WithBootstrap())
	}
	if join := getenv("JOIN", ""); join != "" {
		var addrs []string
		for _, a := range strings.Split(join, ",") {
			if a = strings.TrimSpace(a); a != "" {
				addrs = append(addrs, a)
			}
		}
		opts = append(opts, msql.WithJoin(addrs...))
	}
	return opts
}

// healthcheck asks the local instance whether it is healthy.
func healthcheck(httpAddr string) error {
	_, port, err := net.SplitHostPort(httpAddr)
	if err != nil {
		return err
	}
	client := &http.Client{Timeout: 3 * time.Second}
	resp, err := client.Get("http://" + net.JoinHostPort("127.0.0.1", port) + "/healthz")
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("unhealthy: %s", resp.Status)
	}
	return nil
}

func main() {
	httpAddr := env("HTTP_ADDR", ":8080")
	if len(os.Args) > 1 && os.Args[1] == "healthcheck" {
		if err := healthcheck(httpAddr); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}

	node, err := msql.Open(options(env)...)
	if err != nil {
		log.Fatal(err)
	}

	api := &API{DB: node.DB(), Node: node, Now: time.Now}
	srv := &http.Server{Addr: httpAddr, Handler: api.Handler(), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatal(err)
		}
	}()
	log.Printf("node %s: REST API on %s, cluster traffic on %s", node.ID(), httpAddr, node.Addr())

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
	<-sig

	// The container keeps its volume, so the node stays a cluster member
	// and resumes when the container starts again.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = srv.Shutdown(ctx)
	if err := node.Close(); err != nil {
		log.Fatal(err)
	}
}
