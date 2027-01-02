# distgvx

A distributed application kernel: a "hypervisor" that is not a hypervisor.

`distgvx` runs **unmodified Linux binaries** as a pool of processes across
machines. A node runs one or more long-lived gvx sandboxes, called
**containers** (gVisor, user-space Linux kernel, no hardware virtualisation),
and every distributed process is an exec inside one of them. The coordinator
keeps one process table, one PID space and one filesystem contract:

* **One view of the filesystem.** Every node mounts the same shared paths at the
  same absolute paths, and every sandbox binds them at those paths unchanged:
  `/nix` read-only, `/home` and `/workspace` read-write.
* **One PID space.** The coordinator allocates a cluster PID for each process
  (`distgvx ps`, `distgvx kill`, `distgvx logs` all use it). The cluster PID is
  the process PID inside its sandbox too: `getpid()`, `/proc`, `kill` and
  `wait4` agree with it. `$DISTGVX_PID` also carries it.
* **Containers are sandboxes, processes are the unit.** A container has its own
  image, rootfs, PID namespace and network namespace, so two containers on one
  machine are somewhat separated. `distgvx run -container NAME -- /bin/prog`
  places one process in a container. Placement goes to the container with the
  fewest running processes.
* **One process tree.** All processes are children of the cluster, not of a
  shell on one machine.

`docs/RESEARCH.md` explains the papers behind these choices (Sprite, Plan 9,
MOSIX, Kerrighed, gVisor studies) and why the shared filesystem is NFSv4.2.

## Build

Nix (recommended):

```sh
nix build .#distgvx          # ./result/bin/distgvx
nix develop                  # go, gopls, golangci-lint, ...
nix flake check              # build, distgvx tests and the gvx patch tests
```

Go 1.27.5 or newer:

```sh
go build -o distgvx ./cmd/distgvx
go test ./...                # this does not run the gvx patch tests
```

### Architectures

| Host | Coordinator and CLI | gvx sandbox | How to run a node |
| --- | --- | --- | --- |
| x86-64 Linux (amd64) | yes | yes (kvm, systrap) | `distgvx node` |
| arm64 Linux | yes | yes (kvm, systrap) | `distgvx node` |
| Apple Silicon macOS (arm64) | yes | yes (hvf) | `distgvx node` |
| riscv64 Linux | yes | no | `distgvx node -runtime=host` |
| riscv32 | no | no | not possible: Go has no Linux/riscv32 port |

### macOS (Apple Silicon)

gvx supports macOS arm64 through Apple Hypervisor.framework (`hvf`). Intel
Macs are not supported for the sandbox; they can use `-runtime=host` without
isolation. The Nix package signs the binary with the hypervisor entitlement.
A plain `go build` works too: gvx signs a temporary copy of itself on first
start when the binary has no entitlement.

```sh
nix build .#distgvx          # ./result/bin/distgvx, signed for hvf
./scripts/dev-cluster.sh up  # auto backend selects hvf
```

If the image pull fails because a Docker credential helper is broken (for
example the Docker app is not running), the node retries the pull without
credentials for anonymous images.

With nix-darwin, import the flake module:

```nix
{
  inputs.distgvx.url = "github:gfire-sigs/distgvx";
  # ...
  modules = [
    inputs.distgvx.darwinModules.default
    {
      services.distgvx = {
        enable = true;
        role = "node";
        coordinatorUrl = "http://head:7777";
        tokenFile = "/var/db/distgvx/token";
        node.shares = [ "/nix:ro" ];   # /nix is the local Nix store on macOS
      };
    }
  ];
}
```

The module installs launchd daemons `distgvx-coordinator` and `distgvx-node`
and can mount NFS shares with `mount_nfs` at activation time.

For riscv64, build the cross package (Linux only):

```sh
nix build .#distgvx-riscv64
```

gvx runs guest code only for amd64 and arm64, and its host lockdown is
per-process. On riscv64 the binary is complete, but a node must use
`-runtime=host`, which gives no isolation. A 32-bit RISC-V machine cannot run
the binary, because Go does not support the `linux/riscv32` target.

The riscv64 build was run with `qemu-riscv64`: `version` and `-h` work, and the
riscv64 coordinator served an amd64 node and a process on it. It was not run on
RISC-V hardware.

## Run a local two-node cluster

```sh
./scripts/dev-cluster.sh up
./scripts/dev-cluster.sh demo
./scripts/dev-cluster.sh down
```

The script starts a coordinator on `127.0.0.1:7777` and three containers: node
`n1` with container `default` and container `extra`, and node `n2` with
container `default`. It needs no root. The backend defaults to `auto`: the
node tries `kvm` (needs `/dev/kvm`) and then `systrap` (needs no device), and
prints which one it uses. Force one with `DISTGVX_BACKEND=kvm` or `systrap`, or
use `host` for no isolation. Both backends run the musl image `alpine:3.20`; the
`-backend=systrap` case needs patch 0003, which the Nix build ships. If the
guest init still dies with signal 11 at startup, the backend cannot run that
image on the host: try `-backend=kvm` or a glibc image such as
`-image debian:stable-slim`.

Or by hand:

```sh
# terminal 1
distgvx serve -listen 127.0.0.1:7777 -token devtoken

# terminal 2 (a node, gvx sandbox, shares existing /nix read-only)
distgvx node -coordinator http://127.0.0.1:7777 -token devtoken -name n1

# terminal 3 (a second, separate container on the same machine)
distgvx node -coordinator http://127.0.0.1:7777 -token devtoken -name n1 \
  -container extra -image ubuntu:24.04 -default-shares=false \
  -state-dir /var/tmp/distgvx-extra -meta-dir /var/tmp/distgvx-meta-extra /nix:ro

# terminal 4
export DISTGVX_TOKEN=devtoken
distgvx run -- /bin/sh -c 'echo "cluster pid $DISTGVX_PID on $DISTGVX_NODE/$DISTGVX_CONTAINER"'
distgvx run -container extra -- /bin/sh -c 'echo "in the extra container"'
printf 'hello\n' | distgvx run -i -- /bin/sh -c 'cat'
distgvx ps
distgvx nodes
distgvx cluster
distgvx inspect 1001             # one process, as JSON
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
    openFirewall = true;
    tls.certFile = "/var/lib/distgvx/cert.pem";   # without tls the token is sent in plain text
    tls.keyFile = "/var/lib/distgvx/key.pem";
    nfsServer.enable = true;          # exports /nix ro, /srv/home rw, /srv/workspace rw
    nfsServer.clients = [ "10.0.0.0/24" ];        # only the nodes: they are root on the shares
  };
}
```

The coordinator writes a new token to `/var/lib/distgvx/token` on its first
start. Copy that file to the same path on every node, readable only by root. For
a certificate of your own, without a public CA:

```sh
openssl req -x509 -newkey rsa:2048 -nodes -days 3650 -subj /CN=head \
  -addext subjectAltName=DNS:head -keyout key.pem -out cert.pem
```

Node (`worker1`):

```nix
{
  imports = [ distgvx.nixosModules.default ];
  services.distgvx = {
    enable = true;
    role = "node";
    coordinatorUrl = "https://head:7777";
    tls.caFile = "/var/lib/distgvx/cert.pem";     # a copy of the coordinator's cert.pem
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

## Upgrading from 0.1

* Upgrade all machines together: the API version is now 2 and is enforced.
* NixOS: set `nfsServer.clients`; the exports are no longer open to everybody.
  The default `tokenFile` moved from `/run/distgvx/token`, which a reboot
  deletes, to `/var/lib/distgvx/token`. Copy the token on the nodes.
* Two agents with one name and container no longer share the work: the second
  one waits until the first is gone.
* The metadata of a read-write share moves to a subdirectory of `-meta-dir`. The
  agent does this itself when there is one such share.

## Layout

| Path | What it is |
| --- | --- |
| `cmd/distgvx` | one binary: `serve` (coordinator), `node` (agent), client commands |
| `internal/coord` | process table, cluster PID allocation, placement over containers, log rings, HTTP API |
| `internal/agent` | registration, long-poll of jobs, exec, log batching, heartbeats |
| `internal/agent/runtime.go` | gvx sandbox runtime (default) and host runtime (dev only) |
| `internal/api` | wire types |
| `nix/module.nix` | NixOS module: services, NFS mounts, `/nix` read-only share |
| `nix/vm-test.nix` | boots the NixOS module in two VMs (part of `nix flake check`, needs KVM) |
| `nix/darwin-module.nix` | nix-darwin module: launchd services, NFS mounts for macOS |
| `patches/gvx/` | patch series on top of gvx (see `patches/gvx/README.md`) |
| `docs/RESEARCH.md` | literature review and design decisions |
| `docs/ARCHITECTURE.md` | component design, limits, and the PID projection plan |

## Limits (read this)

* **The cluster PID needs the patched gvx.** `nix build .#distgvx` includes
  patch `patches/gvx/0001`, so `getpid()` returns the cluster PID. A plain
  `go build` uses the gvx module version and the guest keeps local PIDs;
  `$DISTGVX_PID` still carries the cluster PID there. Patch `0002` also orders
  `logs`: without it, stdout and stderr can interleave out of order.
* One container per node agent. A machine that needs two containers starts two
  agents with different `-container`, `-state-dir` and `-meta-dir`. Shares and
  the image are fixed when the agent starts; a new share needs a restart.
  Containers share the host filesystem mounts but not the rootfs, the PID
  namespace or the network namespace. Each agent has its own `-max-procs`.
* The coordinator keeps the process table and logs in memory (1 MiB log ring per
  process), and only the last 1024 finished processes. After a restart the nodes
  report what they still run, so `ps`, `kill`, `logs`, `run` and the exit status
  go on working for those processes. Their earlier output and the finished
  processes are gone from the table.
* Cluster PIDs go around between 1001 and 65535, as on one machine. Start the
  coordinator with `-pid-file` to continue after a restart; the NixOS and
  nix-darwin modules do.
* All machines need the same API version. A mismatch gives a clear error. Plain
  `curl` needs the headers `X-Distgvx-Token` and `X-Distgvx-Api-Version: 2`.
* `distgvx node -runtime=host` runs processes directly on the host. It is for
  development on machines where gvx cannot run. It gives **no isolation**.
* `distgvx run -i` sends stdin until EOF, up to 1 MiB, then closes it. There is
  no live stream, so a TTY program cannot read after that input ends. Bigger
  input belongs in a shared file.
* stdout and stderr come from two channels, so their records can reach the
  agent out of order. gvx patch `0002` numbers every write, and the agent puts
  the records back in write order. This needs the patched gvx, so
  `nix build .#distgvx` keeps the order and a plain `go build` does not.
  `-runtime=host` keeps no order either, because the two host pipes are read
  separately.
* Not implemented yet: checkpoint/restore, live migration, a shared read-write
  rootfs overlay, multi-coordinator failover.
