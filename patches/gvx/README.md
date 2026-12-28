# gvx patch series

`distgvx` builds on gvx without changing it. Every change that must reach gvx
itself lives here as a numbered patch:

```
patches/gvx/0001-short-name.patch
patches/gvx/0002-short-name.patch
```

The flake input `gvx` is the upstream source (`github:gfire-sigs/gvx`, not a
flake). `packages.gvx-src` applies every `*.patch` in this directory in file
name order. To build a patched `rungvx`, use `buildGoModule` on that source and
set a real `vendorHash`.

Rules for a patch:

1. One idea per patch. The file name says the idea.
2. Keep the diff under 5% of the tree, because upstream is tracked weekly and a
   large diff cannot be rebased.
3. Add a test next to the changed code.
4. State in the patch header why the change cannot live in `distgvx`.
5. `git add` the patch file. Nix copies tracked files only, so a patch that is
   not added to git is never seen by the build.

## Planned series

These are the changes that the current design needs but does not have yet. They
are ordered by value.

### 0001: project the cluster PID into the guest

**Problem.** `getpid()` and `/proc` in a sandbox show the Sentry-local PID.
`distgvx ps` shows the cluster PID. A process cannot see its own cluster PID
with `getpid()`, only in `$DISTGVX_PID`.

**Take from Sprite.** "Process identifiers in Sprite consist of a home machine
identifier and an index of a process within that machine." A PID belongs to the
cluster, not to the host.

**Where to patch.**

* `pkg/sentry/kernel/thread_group.go` — the thread group id is the guest PID.
* `pkg/sentry/kernel/pid_namespace.go` — allocate a *projected* id: keep the
  internal id for the sentry, expose the projection to `getpid`, `getppid`,
  `getsid`, `getpgid`, `kill`, `wait4` and `sched_*`.
* `pkg/sentry/vfs/procfs` (the `/proc` implementation) — name process
  directories by projected id, and translate an incoming directory name back.
* `pkg/gvx/control/protocol.go` — add `ProcessInfo.ClusterPID` and an
  `exec.start` option `ClusterPID`, so the node agent sets the projection at
  spawn time.

**Acceptance.** A process started with `ClusterPID=1004` sees `getpid() == 1004`
and its own `/proc/1004`; `kill -0 1004` from another process in the same
sandbox succeeds. Cluster PIDs never appear on two nodes at once (the
coordinator allocates them).

**Risk.** PID width is 32 bits in Linux ABI; the projection must fit. Use a
sparse range (`>= 1000`), not a dense remap, so the value stays an `int32`.

### 0002: a read-only `/distgvx` in the sandbox

**Problem.** The cluster view (node list, process table, shares) is only
reachable from the CLI on the host.

**Where to patch.** `pkg/sentry/vfs/vfs.go` plus a small synthetic filesystem
next to the existing `procfs` and `sysfs` implementations; serve it from the
node agent through a new `fs.serve` RPC. Files: `ps`, `nodes`, `self/pid`,
`self/node`, `shares`.

**Alternative that needs no patch.** The node agent can bind a hostfs directory
at `/distgvx` and refresh the files from the agent. Rejected for now: after
host lockdown the agent cannot write new files, and `fs.import` per refresh is
too slow.

### 0003: a shared, node-independent rootfs digest

**Problem.** Two nodes with different image digests can disagree about `/bin`,
which breaks the "one filesystem" contract for everything outside the shares.

**Where to patch.** `pkg/oci` layer resolution — report the resolved manifest
digest through `sandbox.inspect`, so the coordinator can refuse to place a
process on a node whose rootfs digest differs.

**Workaround now.** Pin `-image` to one digest (`alpine:3.20@sha256:...`) in the
NixOS module; the coordinator reports the image string per node.
