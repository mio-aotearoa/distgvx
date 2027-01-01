# Architecture

`distgvx` is three things in one binary:

```
        distgvx run /bin/tool          distgvx ps / kill / logs
                    |                             |
                    +-------------+---------------+
                                  |
                        [ coordinator (serve) ]
                     process table, PID allocator,
                     placement, log rings, token auth
                          |                   |
                    long poll            long poll
                          |                   |
                    [ n1/default ]      [ n2/default ]
                     one gvx sandbox     one gvx sandbox
                     /nix ro, /home rw   /nix ro, /home rw
                          |                   |
                    exec /bin/tool      exec /bin/tool

             [ n1/extra ]  another container on machine n1
```

## 1. What it is, and what it is not

It is a control plane over user-space kernels. It is not a hypervisor: there is
no virtual machine, no KVM device, no root, no kernel module and no daemon per
sandbox. The isolation boundary is the gVisor Sentry (a Go Linux kernel) plus
the host lockdown (seccomp and Landlock on Linux).

It is not Kubernetes: the unit is a **process**, not a pod, and there is no
declarative reconciliation. One `run` is one process, tracked until it exits.

## 2. Process model

* A node agent is one **container**: one sandbox for its whole life. The sandbox
  has a keepalive PID 1 (`/bin/sh -c 'while :; do sleep 3600; done'`) and every
  distributed process is an `exec.start` RPC into that live Sentry.
* A machine can run several containers. Each container has its own image,
  rootfs, PID namespace, network namespace and `-max-procs`; all of them bind
  the same shared paths. So containers are somewhat separated, and the
  filesystem view is still one.
* Sandbox startup (~1 s) is paid once per container, not once per process. gvx
  applies the host lockdown inside the process, so one process cannot host two
  sandboxes: one agent process per container is the safe unit.
* The registry key of a container is `node/container`, for example
  `n1/extra`. `ps` and `nodes` show both fields; `run -node n1/extra` targets
  one container and `run -node n1` targets any container of machine n1.
* The coordinator places a process and allocates its cluster PID. The node
  reports the guest PID, output and exit status back.
* Placement is "fewest running processes, round robin on ties", over all
  healthy containers, with `-node` and `-container` overrides. The coordinator
  holds the whole table, as Sprite's centralized idle-host database did; the
  survey notes that this scales to hundreds of machines.

## 3. Coordinator

State, all in one mutex-guarded struct (`internal/coord`):

| State | Bounds |
| --- | --- |
| nodes | one entry per container: `name/container` key, backend, sandbox ID, image, shares, last heartbeat |
| processes | argv, env, dir, user, node, container, guest PID, state, exit code or signal; the last 1024 finished ones are kept |
| logs | 1 MiB ring per process, records tagged stdout, stderr or system |
| jobs | one buffered channel per node (128), plus one long poll |

Rules:

* A PID is allocated once, by the coordinator, and never reused. It is the
  cluster's home node identity for that process, in the Sprite sense.
* A container older than 20 s without a heartbeat is not a placement candidate.
* A signal is a job: the coordinator queues it for the node that owns the
  process, and the node delivers it with `proc.signal` (guest PID) — the host
  never signals a guest. A signal for a process that has not started yet waits
  on the node and is delivered after the start.
* Placement load is the larger of the last heartbeat count and the unfinished
  processes in the table, so a burst of starts spreads out at once.
* The first terminal state of a process is final. Late or repeated reports do
  not change it.
* Every request except `/healthz` needs `X-Distgvx-Token`.

## 4. Node agent

Order matters, because gvx applies an irreversible host lockdown inside
`gvx.New`:

1. Resolve the coordinator address once, and build an HTTP client that always
   dials that resolved address. After lockdown the agent cannot read the
   resolver configuration, so a late DNS lookup would fail.
2. Check that every share exists and is writable if it is `rw`.
3. Create the state directory, the layer cache directory and the control
   listener (loopback TCP, with a token file).
4. Read the control token into memory.
5. `gvx.New` (locks down the process, opens mounts and image layers).
6. `ServeControl` and `Run` in goroutines, then dial the loopback control
   endpoint with the token from memory. Each agent process makes exactly one
   sandbox, because the lockdown is process-wide and irreversible.
7. Register, heartbeat every 5 s, long poll for jobs, run each job with a
   concurrency limit (`-max-procs`). A process over the limit stays `pending`.

If the sandbox stops, the agent exits with an error, so the service manager can
start a new one.

After step 5 the agent opens no files. Logs are batched in memory and sent over
HTTP; nothing is written to the node's disk.

## 4a. Containers and stdin

`run -i` reads the local stdin to EOF, at most 1 MiB, and sends it with the
start request. The node writes it to the guest stdin channel and closes the
channel, so the guest reads EOF when the input ends. Input bigger than 1 MiB
belongs in a shared file.

stdout and stderr are captured from two separate channels. Bytes from one
stream keep their order, but when a program writes to both, the two channels
reach the agent in any order. gvx patch `0002` fixes this: `exec.start` takes
`sequenced_output`, and every write then carries a header with a sequence
number that counts both streams (`gvx.SequencedOutputFrame`). The agent sorts
the records by that number before it sends them (`internal/agent/output_seq.go`,
`logSink.LogSeq`). A missing number waits `reorderWait` (250 ms) and is then
skipped, so one lost record cannot hold the rest. If the record still arrives
after that, it is sent late, out of order, and not dropped.

The stream tag stays: each record is still `stdout` or `stderr`. An unpatched
gvx sends plain bytes, and the agent then passes them on unchanged, so the order
of a mix of both streams is not kept. `-runtime=host` also keeps no order: the
two host pipes are read by two goroutines, and Go gives no shared order.

## 5. Unified filesystem contract

The contract is the **path**, not the bytes:

* Every node mounts the shared filesystems at the same absolute paths.
* Every sandbox binds those host paths at the same absolute paths, unchanged.
* `/nix` is read-only everywhere. `/home` and `/workspace` are read-write.
* A path that is not a share is **node-local** and is not part of the contract.
  Do not put shared state in `/tmp` or `/var/tmp`.

Read-write binds need a writable metadata directory for gvx hostfs
(`.gvx_meta`, `.gvx_meta.lock`). The agent passes `-meta-dir`; the NixOS module
creates it. gvx refuses two shares with one metadata directory, so with several
read-write shares each one gets a subdirectory of `-meta-dir`, named after its
path; a single share uses `-meta-dir` itself. A read-write share whose parent is
not writable by the agent user is refused, because hostfs would fail at mount
time.

The choice of NFSv4.2, and the rejected alternatives, are in
`docs/RESEARCH.md` Section 7. Consistency rules we rely on:

* `/nix`: no coherence needed. Store paths are immutable and content-addressed,
  and the export is read-only. That is why `/nix` is the easy half of the
  problem, and why Nix makes the SSI filesystem story much simpler than Sprite's
  shared writable files.
* Writable shares: NFS close-to-open. Concurrent writers to the same file get
  server-serialised writes, not POSIX locks across nodes.

## 6. Failure model

| Failure | Behaviour |
| --- | --- |
| Node dies | Its processes are gone. After the 20 s heartbeat window the coordinator stops placing on the node, fails its `running` and `pending` processes with an error, and drops jobs still queued for it. Cluster PIDs are not reused, so `ps` is unambiguous. |
| Coordinator dies | Running processes keep running; no new PID can be issued, so `run` fails. On restart the table is empty. The nodes see that they are unknown, register again and report their highest PID, and new PIDs start above it. Output and exit reports of the old processes are refused. A process that starts before every node is back can get a PID that an old process on a missing node still has. |
| Node misses a job (queue full) | The queue is bounded so one slow node cannot stall the coordinator. The process is failed at once with `node queue is full`. |
| Client disconnects | The process keeps running. `distgvx logs -f PID` reattaches from index 0. |
| Container (agent) exits | Its processes are gone. The coordinator fails them after the heartbeat window, or as soon as a new agent registers with the same `-name` and `-container`. Jobs that were still queued go to the new agent. |
| Coordinator unreachable for a short time | The node repeats an exit report for about a minute. Output that it could not send is lost. |

Residual dependency on the coordinator is deliberate and visible: it is the home
node for PID allocation, exactly the trade-off Sprite documented.

## 7. Security model

* The backend is chosen at node start. `auto` (the default) tries `kvm` first,
  then `systrap`. gvx opens a backend before it applies the host lockdown, so a
  backend that is not available is replaced without harm; the node log names
  the backend it uses.
* Default isolation on Linux is the gvx Sentry with `systrap`: no `/dev/kvm`, no
  root, no hypervisor. `kvm` is faster and is used when it is available.
  Rendering the isolation claim precisely: a compromised guest must first
  break the Sentry
  (Go, narrow host syscall surface, seccomp) and then the Landlock rules of the
  locked-down host process.
* A backend can fail on a host for reasons outside distgvx. A musl dynamic
  binary (the alpine image) used to die with signal 11 under `systrap` because
  gvx loaded the ELF interpreter at address 0. Patch 0003 gives the interpreter
  its own load address, as Linux does, and `alpine:3.20` now runs on both
  backends. If a guest init still dies with signal 11 at startup, the node log
  prints the signal and a hint: use `-backend=kvm` or a glibc image
  (`debian:stable-slim`) until the cause is known.
* Shares are the intended escape hatch. A read-write share is a shared directory
  on the host: the guest can write it, and so can every other node's processes.
* The cluster token is a shared secret over plain HTTP. Put the coordinator
  behind WireGuard or TLS if the network is not trusted; the API does not
  terminate TLS itself.
* `-runtime=host` is not isolated at all. It exists for development and prints
  a warning in `distgvx nodes` only through the backend column.

## 8. PID projection

The cluster PID is the process PID inside the sandbox too. This is patch 0001
in `patches/gvx/`: `exec.start` takes a `projected_pid`, and the Sentry
reserves that number in its root PID namespace before it creates the process.
The number then *is* the thread group ID, so every kernel interface agrees:

* `getpid()` and `getppid()` return the cluster PID.
* `/proc/<cluster-pid>` exists, so `ps` inside the sandbox lists cluster PIDs.
* `kill(<cluster-pid>)` and `wait4` use the cluster PID.
* The coordinator keeps the same number, so `distgvx ps` shows
  `NODE-PID == GPID`.

The patch is small because gVisor lets us own the allocator:
`PIDNamespace.ReserveTID` sets the next ID and `allocateTID` hands it out. A
mutex in the sandbox keeps the reservation with the same `CreateProcess` call.
The reservation fails with `EINVAL` when the number is already in use in the
sandbox or above `TasksLimit` (65536). The coordinator never reuses a PID, so
after about 64500 processes the agent stops asking for a projected PID and the
guest keeps its local one.

Ordinary forks in the guest count from low numbers and not from the last
projected PID, so they stay out of the way of the next cluster PID. After many
forks one can still hold it. The agent then starts the process with a local PID
instead of failing it, and `$DISTGVX_PID` still has the cluster PID.

distgvx sends `projected_pid` as an extra JSON field on its own request type,
so it also builds against unpatched gvx. In that case the guest keeps its
local PIDs and `$DISTGVX_PID` is the only place to see the cluster PID.

The PID namespace belongs to the Sentry, so a cluster PID is only visible on
its own node. `distgvx kill` and `distgvx logs` reach processes on other nodes
through the coordinator.

## 9. Writable `/nix` (builders)

`/nix` is mounted read-only inside every sandbox by design. A node that must run
`nix build` needs one of:

1. **Remote store.** `nix --store ssh-ng://head` (or `--store local?root=...`),
   so the daemon on the head node owns writer state. Has no effect on `/nix`
   being read-only in the sandbox.
2. **Overlay on the node, not in the sandbox.** Mount `/nix` read-only over
   NFS and add a local writable upper layer on the node host; bind `/nix` from
   the overlay. The NFS export keeps serving the shared lower layer.
3. **A writable store share.** Export a second path (`/nix-local`) read-write
   per node and set `NIX_STORE_DIR`. This breaks the "one `/nix`" contract, so
   the coordinator reports it per node and placing a build there needs `-node`.

The NixOS module only does (1) and (2)'s mount layout; (3) is manual.

## 10. Architectures

`internal/agent/runtime_gvx.go` is built only for Linux amd64 and arm64, the two
hosts where gvx has a guest backend (systrap, kvm, or a hypervisor). On every
other architecture `runtime_nogvx.go` returns an error that tells the operator
to use `-runtime=host`. The coordinator, the CLI, the API and the host runtime
are portable Go and build for any Linux target that Go supports.

| Target | Status |
| --- | --- |
| linux/amd64 | full, gvx sandbox |
| linux/arm64 | full, gvx sandbox |
| linux/riscv64 | binary builds (cross package); host runtime only |
| linux/riscv32 | no Go port, so no binary |

The flake ships `packages.<system>.distgvx-riscv64` as a cross build. A
sandbox for RISC-V guests would need a gvx backend for RISC-V machine code,
which does not exist. That is a gvx change, not a distgvx change.

## 11. Not implemented

Checkpoint/restore and live migration (gvx supports both, but our writable
shares are NFS and open-file state must survive the move), shared rootfs
overlay, coordinator HA, per-process resource limits (one memory/CPU limit per
sandbox), log persistence across coordinator restarts, a sandbox for RISC-V
guests, and interactive stdin: `run -i` sends stdin until EOF (up to 1 MiB), but
there is no live stream, so a TTY program cannot read after the input ends.
