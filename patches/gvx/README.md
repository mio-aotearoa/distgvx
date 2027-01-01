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
patches. A plain `go build` in this repo uses the gvx module version, which
ignores `projected_pid`, `sequenced_output` and the interpreter load address;
the guest then keeps its own PIDs, `logs` can interleave the two streams, and a
musl dynamic guest dies under `systrap`.

Rules for a patch:

1. One idea per patch. The file name says the idea.
2. Keep the diff under 5% of the tree, because upstream is tracked weekly and a
   large diff cannot be rebased.
3. Add a test next to the changed code.
4. State in the patch header why the change cannot live in `distgvx`.
5. `git add` the patch file. Nix copies tracked files only, so a patch that is
   not added to git is never seen by the build.

The tests of the three patches run in `nix flake check` through the `gvx-tests`
check. It builds the patched gvx source and runs only the tests of the changed
code; the rest of the gvx suite needs `/dev/kvm` or root. A new patch must add
its test name to the `-run` pattern in `flake.nix`.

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
  A reservation does not move the counter for ordinary forks. Otherwise a fork
  after cluster PID 1001 gets 1002, and the next `exec.start` fails.
* `pkg/gvx/control/types.go` — `ExecStartRequest.ProjectedPID`.
* `pkg/gvx/control_exec.go` — reserve before `CreateProcess`, under `pidMu`.
* `pkg/gvx/sandbox.go` — the `pidMu` mutex.

**Acceptance (checked live with `-backend=kvm`).** `echo $$` inside the guest
prints the cluster PID, `/proc/$$` exists, `/proc` lists cluster PIDs,
`kill -TERM $$` kills the process, and `distgvx ps` shows
`NODE-PID == GPID`. A process that asks for a PID above `TasksLimit` (65536),
or for one already in use, fails with a clear error; the distgvx agent then
starts it again with a local PID.

**Limit.** The projection is per sandbox. The node agent passes the cluster
PID, so the numbers are unique cluster-wide, but the Sentry only knows the
processes in its own sandbox.

**Why not in `distgvx`.** The identifier is allocated by the Sentry's PID
namespace, deep below the control API. No host-side call can choose it.

**Test.** `pkg/sentry/kernel/projected_pid_test.go` covers a TID below init, a
TID above `TasksLimit`, a taken TID, a reservation used once, a cleared
reservation, and a reservation that another task takes first:

```sh
go test ./pkg/sentry/kernel -run 'TestReserveTID|TestAllocateTID|TestClearReservedTID'
```

## 0002: keep the write order of stdout and stderr (`0002-sequenced-exec-output.patch`)

**Problem.** gvx sends stdout on one channel and stderr on another, and reads
them on the host with two goroutines. The bytes of one stream keep their order,
but a program that writes to both gets `logs` records in a different order. On a
synthetic test (400 writes to each stream) 80 of 800 records came out of order.

**How.** `exec.start` takes `sequenced_output`. When it is set, every write of
both streams gets a frame: magic `DGVX`, a sequence number and the payload
length, each 4 bytes big-endian, then the payload (`SequencedOutputFrame`). One
counter counts the writes of both streams, so a reader can sort the frames back
into write order. A reader that does not ask for frames sees plain bytes, so
nothing changes for other users of the control API.

Files:

* `pkg/gvx/control/types.go` — `ExecStartRequest.SequencedOutput`.
* `pkg/gvx/control_exec.go` — `SequencedOutputMagic`,
  `SequencedOutputHeaderLen`, `sequencedOutputFrame`, and the shared counter in
  `streamOutWriter`.

**Test.** `pkg/gvx/control_output_seq_test.go` checks the frame header, an empty
write, and the shared counter:

```sh
go test ./pkg/gvx -run 'TestSequencedOutput|TestStreamOutWriter'
```

**Acceptance (checked live with `-backend=kvm`).** 800 alternating writes came
back in write order with the patch and out of order 80 times without it. The
agent side of the codec has its own test in `internal/agent/output_seq_test.go`.

**Limit.** A frame is added to every write, so a program that writes one byte at
a time pays 12 bytes per byte on the control channel. This is a log channel, not
a data path.

**Why not in `distgvx`.** The order is lost inside the Sentry: the guest writes
reach the host writers from two separate stdio devices, so only the code that
writes the channel can number a write.

## 0003: load the ELF interpreter above address zero (`0003-interpreter-load-address.patch`)

**Problem.** A musl dynamic binary, such as the `busybox` of `alpine:3.20`,
died with signal 11 at startup, before its first system call, when the node ran
`systrap`. A static binary, a glibc binary and the same image with `kvm` ran.
The reason was the load address of the dynamic linker: the loader passed zero to
`mm.MMap`, so the Sentry took the lowest free address, which is zero. The
`/proc/self/maps` of a working guest shows `00000000-... /lib/ld-musl-...`.
musl treats a zero link base as "not relocated", computes bogus relocation
targets and jumps to zero. glibc tolerates a zero base, so only musl broke.

**How.** The interpreter gets the same randomized load address as a PIE
executable (`ac.PIELoadAddress`), which Linux does too: the kernel never maps
the interpreter at address zero. `mm.MemoryManager.MmapLayout` exposes the
layout that the loader needs.

Files:

* `pkg/sentry/loader/elf.go` — `interpreterLoadOffset`, `loadInterpreterELF`.
* `pkg/sentry/mm/lifecycle.go` — `MemoryManager.MmapLayout`.

**Acceptance (checked live).** `alpine:3.20` runs with `-backend=systrap`
(`echo hi`, stderr, `ps`) and with `-backend=kvm`. A glibc dynamic binary and a
static Go binary still run on both backends.

**Limit.** Only the interpreter moves. Other Sentry-internal mappings that ask
for address zero still take the lowest free address; the repair is in the
loader because that is where Linux also fixes the address.

**Why not in `distgvx`.** The address is chosen by the Sentry before the guest
starts; no control-API call can change it.

**Test.** `pkg/sentry/loader/elf_interp_test.go` draws the offset 64 times for
two layouts: the host layout, where the result must also be inside the layout,
and a small layout with no room for the preferred base, where the arch code
takes its 2/3 fallback. Every draw must be above zero. A second test checks that
the address is randomized.

```sh
go test ./pkg/sentry/loader -run TestInterpreterLoadOffset
```

## Planned

These are the changes that the current design needs but does not have yet.

### 0004: a read-only `/distgvx` in the sandbox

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

### 0005: a shared, node-independent rootfs digest

**Problem.** Two nodes with different image digests can disagree about `/bin`,
which breaks the "one filesystem" contract for everything outside the shares.

**Where to patch.** `pkg/oci` layer resolution — report the resolved manifest
digest through `sandbox.inspect`, so the coordinator can refuse to place a
process on a node whose rootfs digest differs.

**Workaround now.** Pin `-image` to one digest (`alpine:3.20@sha256:...`) in the
NixOS module; the coordinator reports the image string per node.
