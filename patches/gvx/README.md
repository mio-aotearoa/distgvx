# gvx patch series

`distgvx` builds on gvx without changing it. Every change that must reach gvx
itself lives here as a numbered patch:

```
patches/gvx/0001-short-name.patch
patches/gvx/0002-short-name.patch
```

The flake input `gvx` is the upstream source (`github:gfire-sigs/gvx`, not a
flake). `packages.gvx-src` applies every `*.patch` in this directory in file
name order.

The distgvx package is built against that patched source: the vendored gvx
directory is replaced before the build, so `nix build .#distgvx` ships the
patch. A plain `go build` in this repo uses the gvx module version, which
ignores `projected_pid`; use `nix develop .#gvx` to get the patched path.

Rules for a patch:

1. One idea per patch. The file name says the idea.
2. Keep the diff under 5% of the tree, because upstream is tracked weekly and a
   large diff cannot be rebased.
3. Add a test next to the changed code.
4. State in the patch header why the change cannot live in `distgvx`.
5. `git add` the patch file. Nix copies tracked files only, so a patch that is
   not added to git is never seen by the build.

## Series

### 0001: project the cluster PID into the guest (`0001-project-cluster-pid.patch`)

**Problem.** `getpid()` and `/proc` in a sandbox show the Sentry-local PID while
`distgvx ps` shows the cluster PID.

**Take from Sprite.** "Process identifiers in Sprite consist of a home machine
identifier and an index of a process within that machine." A PID belongs to the
cluster, not to the host.

**How.** `exec.start` takes `projected_pid`. The sandbox reserves that number in
the root PID namespace (`PIDNamespace.ReserveTID`) and `allocateTID` hands it
out, so the number is the real thread group ID. Every kernel interface then
agrees: `getpid`, `getppid`, `/proc/<pid>`, `kill`, `wait4`.

Files:

* `pkg/sentry/kernel/threads.go` — `wantedTID` field, `ReserveTID`,
  `ClearReservedTID`.
* `pkg/sentry/kernel/task_start.go` — `allocateTID` uses the reservation when
  the number is free.
* `pkg/gvx/control/types.go` — `ExecStartRequest.ProjectedPID`.
* `pkg/gvx/control_exec.go` — reserve before `CreateProcess`, under `pidMu`.
* `pkg/gvx/sandbox.go` — the `pidMu` mutex.

**Acceptance (checked live with `-backend=kvm`).** `echo $$` inside the guest
prints the cluster PID, `/proc/$$` exists, `/proc` lists cluster PIDs,
`kill -TERM $$` kills the process, and `distgvx ps` shows
`NODE-PID == GPID`. A process that asks for a PID above `TasksLimit` (65536),
or for one already in use, fails with a clear error.

**Limit.** The projection is per sandbox. The node agent passes the cluster
PID, so the numbers are unique cluster-wide, but the Sentry only knows the
processes in its own sandbox.

**Open.** This patch has no upstream unit test yet. Rule 3 above asks for one;
add `pkg/sentry/kernel` coverage for `ReserveTID` and `allocateTID` when the
reservation is taken or out of range. The live acceptance above is the current
proof.

## Planned

These are the changes that the current design needs but does not have yet.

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
