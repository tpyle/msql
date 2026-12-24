# Running in a Kubernetes StatefulSet

msql has no Kubernetes-specific code. Everything needed to run it in a
StatefulSet can be done by the application, or by a small library layered
on top, using the public API. This page lists what such a layer has to take
care of.

[kmsql](https://github.com/tpyle/kmsql) is such a library: it implements
everything on this page behind one `Open` and one `Shutdown` call. Read on
if you want to build the integration yourself or understand what kmsql
does.

## What msql provides

| Need | API |
|---|---|
| Shut down but stay a member (restart, reschedule) | `Node.Close` |
| Shut down and give up membership (scale-down) | `Node.Leave` |
| Evict a member that is gone | `Node.Remove` |
| Current membership | `Node.Members` |
| Run cluster maintenance on one node only | `Node.IsLeader` |
| Find peers through a headless service | `discovery.DNS` |

## Requirements

### Identity

The node ID must be stable per pod. The pod name (`myapp-2`) is ideal and is
what msql uses by default, since it is the pod's host name. The ordinal at
the end is what the shutdown logic below relies on.

### Storage

Mount a PersistentVolumeClaim from `volumeClaimTemplates` at the directory
given to `WithDataDir`. Do not use `WithInMemory` for voting members.

Either setting of `persistentVolumeClaimRetentionPolicy.whenScaled` works. A
pod that left during a scale-down and later returns with its old volume is
added to the cluster again and catches up; with `Delete` it returns empty
and joins like a new member.

### Addresses

Advertise a stable DNS name, not the pod IP:

```go
msql.WithBindAddr(":7000"),
msql.WithAdvertiseAddr(podName + "." + headlessService + "." + namespace + ".svc.cluster.local:7000"),
```

By default msql advertises the pod's IP address. A rescheduled pod gets a
new IP. One pod changing address is handled, but if all pods restart at
once, every member is only known under an address that no longer exists and
the cluster cannot form a majority to learn the new ones.

The headless service must publish addresses of pods that are not ready
(`publishNotReadyAddresses: true`). Pods need to reach each other in order
to become ready in the first place.

### Forming the cluster

- Ordinal 0 gets `WithBootstrap`. No other pod does.
- All pods get `WithDiscovery(discovery.DNS(headlessService, 7000))`.

Both are ignored by pods that already have state, so the same configuration
serves first start and every restart.

One case needs care: if pod 0 loses its volume while the other pods keep
running, it starts without state and `WithBootstrap` makes it create a
second cluster. A layer that wants to survive this must let pod 0 try to
join first and bootstrap only when it has evidence that no cluster exists,
for example that no other pod of the StatefulSet is ready. Waiting a fixed
time is not sufficient evidence: after a pod is replaced, cluster DNS can
serve its old address, or none, for tens of seconds, and the leader cannot
reach the new pod until then.

### Start order and readiness

Use `podManagementPolicy: Parallel`.

With the default `OrderedReady`, Kubernetes starts pod 1 only after pod 0 is
ready. After a full stop, pod 0 alone has no majority and no leader. If its
readiness probe requires a leader, which is the sensible probe, it never
becomes ready and no other pod is started.

A good readiness probe reports ready when the node sees a leader
(`Node.Leader` returns an address). A liveness probe should not depend on
the leader: a node without a majority is healthy, just waiting.

### Shutdown: leave or close

Kubernetes sends the same `SIGTERM` for scale-downs, rolling updates and
evictions. To tell them apart, read the StatefulSet when the signal arrives:

- pod ordinal `>= spec.replicas`: the pod is being scaled away, call
  `Node.Leave`;
- otherwise: call `Node.Close`.

Kubernetes lowers `spec.replicas` before it deletes pods, so the comparison
is reliable. If the API request fails, call `Close`: a member that wrongly
stays can be removed later, one that wrongly leaves has to rejoin.

This needs a service account allowed to `get` the pod's own StatefulSet.

Consider treating `spec.replicas == 0` as a restart rather than a scale-down
(call `Close`), so that scaling to zero for maintenance keeps the membership
intact.

### Shutdown time

`Leave` hands over leadership if needed and then waits for the removal to be
committed. Normally that takes well under a second, but it can take as long
as an election plus `WithApplyTimeout` when the cluster is busy electing.

- Set `terminationGracePeriodSeconds` to cover draining in-flight requests
  plus the leave: at least the apply timeout (10 seconds by default) on top
  of the application's own drain time. The Kubernetes default of 30 seconds
  is enough for the defaults.
- Pass `Leave` a context that expires a few seconds before the grace period
  ends. `Leave` shuts the node down cleanly even if the removal did not
  complete, which is better than being killed.

### Members that never said goodbye

A pod that is killed hard during a scale-down (out of memory, node failure,
grace period exceeded) stays in the member list and keeps counting towards
the majority. Run a reconcile loop that, on the leader only, compares
`Node.Members` with the StatefulSet and calls `Node.Remove` for members
whose ordinal is `>= spec.replicas`.

Never remove a member whose ordinal is below `spec.replicas`: it is expected
back, and removing voters that are merely restarting can cost the majority.

### Scaling

- Scale voters down by fewer than half of the members at a time unless the
  leave logic above is in place. Removing a majority of pods without them
  leaving stops all writes.
- With `Parallel` pod management, all surplus pods are terminated at once.
  Their leaves are processed one after another by the leader, so allow more
  shutdown time when removing several pods in one step.

### Disruptions and rollouts

- A PodDisruptionBudget with `maxUnavailable: 1` keeps node drains from
  taking out a majority.
- Rolling updates restart one pod at a time, highest ordinal first, and wait
  for readiness in between, which keeps a majority available provided the
  readiness probe is the one described above.

### Security

Provide the value for `WithSharedSecret` from a Secret, and add
`WithTLSConfig` when the pod network is not trusted. See
[Operations](Operations.md).
