# distgvx

A distributed application kernel: a "hypervisor" that is not a hypervisor.

`distgvx` runs **unmodified Linux binaries** as a pool of processes across
machines. Each node runs one long-lived gvx sandbox (gVisor, user-space Linux
kernel, no hardware virtualisation), and every distributed process is an exec
inside that sandbox. The coordinator keeps one process table, one PID space and
one filesystem contract:

* **One view of the filesystem.** Every node mounts the same shared paths at the
  same absolute paths, and every sandbox binds them at those paths unchanged:
  `/nix` read-only, `/home` and `/workspace` read-write.
* **One PID space.** The coordinator allocates a cluster PID for each process
  (`distgvx ps`, `distgvx kill`, `distgvx logs` all use it). The cluster PID is
  also in `$DISTGVX_PID` inside the process.
* **Processes, not containers.** `distgvx run -- /bin/prog args` places one
  process on the node with the fewest running processes.

`docs/RESEARCH.md` explains the papers behind these choices (Sprite, Plan 9,
MOSIX, Kerrighed, gVisor studies) and why the shared filesystem is NFSv4.2.

## Build

Nix (recommended):

```sh
nix build .#distgvx          # ./result/bin/distgvx
nix develop                  # go, gopls, golangci-lint, ...
```

Go 1.27.5 or newer:

```sh
go build -o distgvx ./cmd/distgvx
```

## Run a local two-node cluster

```sh
./scripts/dev-cluster.sh up
./scripts/dev-cluster.sh demo
./scripts/dev-cluster.sh down
```

The script starts a coordinator on `127.0.0.1:7777` and two nodes. It needs no
root. The backend defaults to `auto`, so gvx picks one. If the sandbox does not
start, pass `DISTGVX_BACKEND=kvm` (needs `/dev/kvm`) or `host` (no isolation).

Or by hand:

```sh
# terminal 1
distgvx serve -listen 127.0.0.1:7777 -token devtoken

# terminal 2 (a node, gvx sandbox, shares existing /nix read-only)
distgvx node -coordinator http://127.0.0.1:7777 -token devtoken -name n1

# terminal 3
export DISTGVX_TOKEN=devtoken
distgvx run -- /bin/sh -c 'echo "cluster pid $DISTGVX_PID on $DISTGVX_NODE"'
distgvx ps
distgvx nodes
distgvx cluster
distgvx inspect "$DISTGVX_PID"   # one process, as JSON
```

## NixOS

The flake exposes `nixosModules.default`. One machine is the coordinator and
also the NFS server for `/nix` (read-only) and the writable shares; every other
machine is a node.

Coordinator (`head`):

```nix
{
  imports = [ distgvx.nixosModules.default ];
  services.distgvx = {
    enable = true;
    role = "coordinator";
    listen = "0.0.0.0:7777";
    token = "change-me";
    nfsServer.enable = true;          # exports /nix ro, /srv/home rw, /srv/workspace rw
  };
}
```

Node (`worker1`):

```nix
{
  imports = [ distgvx.nixosModules.default ];
  services.distgvx = {
    enable = true;
    role = "node";
    coordinatorUrl = "http://head:7777";
    token = "change-me";
    shares.nix = { enable = true; server = "head"; };        # /nix ro, local_lock=all, fsc
    shares.writable = [
      { server = "head"; export = "/srv/home"; mountpoint = "/home"; }
      { server = "head"; export = "/srv/workspace"; mountpoint = "/workspace"; }
    ];
    node.shares = [ "/nix:ro" "/home:rw" "/workspace:rw" ];  # bind into the sandbox
  };
}
```

Why NFSv4.2 for both kinds of share:

* `/nix` is content-addressed and append-only, so a **read-only** export is
  always coherent without a coherence protocol. `local_lock=all` is set because
  Nix takes advisory locks on store paths, and `fsc` + `cachefilesd` keep reads
  near-local (the gVisor cost study shows file opens are the expensive call).
* Writable shares use NFS close-to-open consistency. Do not put a database on
  them; use a local directory for that.

## Layout

| Path | What it is |
| --- | --- |
| `cmd/distgvx` | one binary: `serve` (coordinator), `node` (agent), client commands |
| `internal/coord` | process table, cluster PID allocation, placement, log rings, HTTP API |
| `internal/agent` | registration, long-poll of jobs, exec, log batching, heartbeats |
| `internal/agent/runtime.go` | gvx sandbox runtime (default) and host runtime (dev only) |
| `internal/api` | wire types |
| `nix/module.nix` | NixOS module: services, NFS mounts, `/nix` read-only share |
| `patches/gvx/` | patch series on top of gvx (see `patches/gvx/README.md`) |
| `docs/RESEARCH.md` | literature review and design decisions |
| `docs/ARCHITECTURE.md` | component design, limits, and the PID projection plan |

## Limits (read this)

* **The cluster PID is not `getpid()` inside the guest.** It is the control-plane
  PID, `$DISTGVX_PID`, and the key for `distgvx ps/kill/logs`. The guest's
  `/proc` still shows Sentry-local PIDs. The fix is a gvx Sentry patch
  (`patches/gvx/README.md`, 0001).
* One sandbox per node. Shares and the image are fixed when the node starts; a
  new share needs a node restart. All processes on a node share one rootfs.
* The coordinator keeps the process table and logs in memory (1 MiB log ring per
  process). A coordinator restart loses history; running processes keep running.
* `distgvx node -runtime=host` runs processes directly on the host. It is for
  development on machines where gvx cannot run. It gives **no isolation**.
* `distgvx run` sends stdout and stderr only. The guest process gets an empty
  stdin, so interactive programs and pipes into a process do not work yet.
* Not implemented yet: checkpoint/restore, live migration, a shared read-write
  rootfs overlay, multi-coordinator failover.
