package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/tpyle/msql"
)

// Todo is one entry of the to-do list.
type Todo struct {
	ID        int64  `json:"id"`
	Title     string `json:"title"`
	Done      bool   `json:"done"`
	CreatedAt string `json:"created_at"`
	UpdatedAt string `json:"updated_at"`
}

// todoInput is the body accepted when creating or replacing a Todo.
type todoInput struct {
	Title string `json:"title"`
	Done  bool   `json:"done"`
}

// Cluster reports cluster state. *msql.Node implements it.
type Cluster interface {
	ID() string
	Leader() (id, addr string)
	Members() ([]msql.Member, error)
}

// API serves the REST interface.
//
//	POST   /todos        create      {"title": "...", "done": false}
//	GET    /todos        list
//	GET    /todos/{id}   read
//	PUT    /todos/{id}   replace     {"title": "...", "done": true}
//	DELETE /todos/{id}   delete
//	GET    /cluster      this node's view of the cluster
//	GET    /healthz      200 when the node sees a leader
//
// Reads are served from the local replica. Add ?consistent=1 to a GET to
// make it reflect every write acknowledged anywhere in the cluster.
type API struct {
	DB   *sql.DB
	Node Cluster
	// Now supplies timestamps. Replicated writes must not use SQL
	// functions such as datetime('now'), so the time is taken here and
	// passed as a parameter.
	Now func() time.Time
}

const todoColumns = "id, title, done, created_at, updated_at"

// Handler returns the HTTP handler of the API.
func (a *API) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /todos", a.create)
	mux.HandleFunc("GET /todos", a.list)
	mux.HandleFunc("GET /todos/{id}", a.read)
	mux.HandleFunc("PUT /todos/{id}", a.update)
	mux.HandleFunc("DELETE /todos/{id}", a.delete)
	mux.HandleFunc("GET /cluster", a.cluster)
	mux.HandleFunc("GET /healthz", a.health)
	return mux
}

func (a *API) timestamp() string { return a.Now().UTC().Format(time.RFC3339) }

// readContext applies the consistency requested by the client.
func readContext(r *http.Request) context.Context {
	if r.URL.Query().Get("consistent") != "" {
		return msql.WithConsistency(r.Context(), msql.ReadLinearizable)
	}
	return r.Context()
}

type scanner interface{ Scan(dest ...any) error }

func scanTodo(s scanner) (Todo, error) {
	var t Todo
	err := s.Scan(&t.ID, &t.Title, &t.Done, &t.CreatedAt, &t.UpdatedAt)
	return t, err
}

func decodeInput(w http.ResponseWriter, r *http.Request) (todoInput, bool) {
	var in todoInput
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&in); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
		return in, false
	}
	in.Title = strings.TrimSpace(in.Title)
	if in.Title == "" {
		writeError(w, http.StatusBadRequest, "title is required")
		return in, false
	}
	return in, true
}

func pathID(w http.ResponseWriter, r *http.Request) (int64, bool) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		writeError(w, http.StatusBadRequest, "id must be an integer")
		return 0, false
	}
	return id, true
}

func (a *API) create(w http.ResponseWriter, r *http.Request) {
	in, ok := decodeInput(w, r)
	if !ok {
		return
	}
	now := a.timestamp()
	// RETURNING makes this a write that yields rows; msql replicates it
	// like any other write.
	todo, err := scanTodo(a.DB.QueryRowContext(r.Context(),
		"INSERT INTO todos(title, done, created_at, updated_at) VALUES(?, ?, ?, ?) RETURNING "+todoColumns,
		in.Title, in.Done, now, now))
	if err != nil {
		writeDBError(w, err)
		return
	}
	w.Header().Set("Location", "/todos/"+strconv.FormatInt(todo.ID, 10))
	writeJSON(w, http.StatusCreated, todo)
}

func (a *API) list(w http.ResponseWriter, r *http.Request) {
	rows, err := a.DB.QueryContext(readContext(r), "SELECT "+todoColumns+" FROM todos ORDER BY id")
	if err != nil {
		writeDBError(w, err)
		return
	}
	defer func() { _ = rows.Close() }()
	todos := []Todo{}
	for rows.Next() {
		t, err := scanTodo(rows)
		if err != nil {
			writeDBError(w, err)
			return
		}
		todos = append(todos, t)
	}
	if err := rows.Err(); err != nil {
		writeDBError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, todos)
}

func (a *API) read(w http.ResponseWriter, r *http.Request) {
	id, ok := pathID(w, r)
	if !ok {
		return
	}
	todo, err := scanTodo(a.DB.QueryRowContext(readContext(r), "SELECT "+todoColumns+" FROM todos WHERE id = ?", id))
	if err != nil {
		writeDBError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, todo)
}

func (a *API) update(w http.ResponseWriter, r *http.Request) {
	id, ok := pathID(w, r)
	if !ok {
		return
	}
	in, ok := decodeInput(w, r)
	if !ok {
		return
	}
	todo, err := scanTodo(a.DB.QueryRowContext(r.Context(),
		"UPDATE todos SET title = ?, done = ?, updated_at = ? WHERE id = ? RETURNING "+todoColumns,
		in.Title, in.Done, a.timestamp(), id))
	if err != nil {
		writeDBError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, todo)
}

func (a *API) delete(w http.ResponseWriter, r *http.Request) {
	id, ok := pathID(w, r)
	if !ok {
		return
	}
	res, err := a.DB.ExecContext(r.Context(), "DELETE FROM todos WHERE id = ?", id)
	if err != nil {
		writeDBError(w, err)
		return
	}
	if n, _ := res.RowsAffected(); n == 0 {
		writeError(w, http.StatusNotFound, "not found")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (a *API) cluster(w http.ResponseWriter, _ *http.Request) {
	members, err := a.Node.Members()
	if err != nil {
		writeDBError(w, err)
		return
	}
	leaderID, _ := a.Node.Leader()
	writeJSON(w, http.StatusOK, map[string]any{
		"node":    a.Node.ID(),
		"leader":  leaderID,
		"members": members,
	})
}

func (a *API) health(w http.ResponseWriter, _ *http.Request) {
	if id, _ := a.Node.Leader(); id == "" {
		writeError(w, http.StatusServiceUnavailable, "no leader")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

// writeDBError maps database errors to HTTP statuses. Errors that mean the
// cluster is temporarily unable to serve the request become 503 so clients
// and load balancers retry.
func writeDBError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, sql.ErrNoRows):
		writeError(w, http.StatusNotFound, "not found")
	case errors.Is(err, msql.ErrNoLeader), errors.Is(err, msql.ErrTimeout),
		errors.Is(err, msql.ErrLeadershipLost), errors.Is(err, msql.ErrResultUnknown),
		errors.Is(err, msql.ErrClosed):
		writeError(w, http.StatusServiceUnavailable, err.Error())
	default:
		writeError(w, http.StatusInternalServerError, err.Error())
	}
}
