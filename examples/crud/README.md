# crud: a replicated to-do list service

A JSON REST API whose data is stored in msql. Docker Compose runs three
instances; each is a node of the same cluster, so a request to any instance
sees the same to-do list.

## Run

From this directory:

```
docker compose up --build -d
docker compose ps          # all three become "healthy" after a few seconds
```

The instances listen on `localhost:8081`, `8082` and `8083`.

```
# create on one instance
curl -X POST -d '{"title": "try msql"}' http://localhost:8081/todos

# list on another
curl 'http://localhost:8083/todos?consistent=1'

# update and delete through any
curl -X PUT -d '{"title": "try msql", "done": true}' http://localhost:8082/todos/1
curl -X DELETE http://localhost:8083/todos/1

# cluster view
curl http://localhost:8082/cluster
```

## API

| Method and path | Action |
|---|---|
| `POST /todos` | Create. Body: `{"title": "...", "done": false}` |
| `GET /todos` | List |
| `GET /todos/{id}` | Read |
| `PUT /todos/{id}` | Replace. Body as for create |
| `DELETE /todos/{id}` | Delete |
| `GET /cluster` | Node ID, leader and members as this node sees them |
| `GET /healthz` | 200 when the node sees a leader |

`GET` requests read the instance's local replica, which can be a moment
behind a write made through another instance. Add `?consistent=1` for a
read that reflects every acknowledged write.

## Try the failure cases

```
# find the leader, stop it, keep writing through another instance
curl -s http://localhost:8082/cluster
docker compose stop node1
curl -X POST -d '{"title": "written during failover"}' http://localhost:8082/todos

# bring it back; it catches up by itself
docker compose start node1
curl http://localhost:8081/todos
```

With two of three instances stopped there is no majority: writes and
`?consistent=1` reads return 503 until a second instance is back, while
plain reads keep working.

`docker compose down` followed by `docker compose up -d` keeps all data,
because each instance stores its state in a named volume. `docker compose
down -v` deletes the volumes and with them the cluster.

## How it is wired

- `docker-compose.yml`: `node1` has `BOOTSTRAP=true` and creates the cluster
  on first start. All nodes get the same `JOIN` list. Both settings are
  ignored once a node has state in its volume, so the file needs no changes
  between first start and restarts.
- Nodes advertise their Compose service name (`node1:7000`), which stays
  valid when a container gets a new IP address.
- `SHARED_SECRET` comes from the `MSQL_SECRET` environment variable. Set it
  (for example in a `.env` file) before using this for more than a local
  trial; the fallback value in the compose file is public.
- `Dockerfile`: the binary is built without CGO and copied into an empty
  (`scratch`) image that runs as an unprivileged user. The health check
  runs the binary itself (`crud healthcheck`) since the image has no shell.
- `main.go` reads the environment and starts the node; `api.go` is the
  HTTP layer and uses nothing but `database/sql`. The schema is an msql
  migration. Timestamps are generated in Go and passed as parameters,
  because replicated writes may not call `datetime('now')`.

## Adding an instance

Add a `node4` service following the pattern of `node2` (own `NODE_ID`,
`ADVERTISE_ADDR`, port and volume) and run `docker compose up -d`. It joins
through the existing members. To remove an instance for good, evict it from
the cluster as well as deleting its container; see the wiki page on
clustering.

## Tests

```
go test -race ./examples/crud
```
