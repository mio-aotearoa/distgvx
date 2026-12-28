# Literature research: process-level distribution with one filesystem and one PID view

This note records the papers that shaped `distgvx`, what we take from each one, and the
distributed filesystem we chose for `/nix` and for the writable shares.

Quotes are from the papers themselves. Links are in [References](#references).

## 1. The goal, in the words of the old systems

`distgvx` wants the property that the single-system-image (SSI) literature calls
**process transparency** and **file transparency**:

> "A *remote process* (one that has been migrated to a machine other than its home) has
> exactly the same access to virtual memory, files, devices and nearly all other system
> resources that it would have if it were executing on its home machine. Furthermore, the
> process appears to users as if it were still executing on its home machine: its process
> identifier does not change, it appears in process listings on the home machine, and it
> may be stopped, restarted and killed just like other processes." — Douglis and
> Ousterhout, *Transparent Process Migration*, 1991.

That paragraph is the product requirement. The rest of this note is about how much of it
we can reach without a kernel patch.

## 2. Single system image (SSI) as a field

Healy, Lynn, Barrett and Morrison define the term and give the taxonomy we use:

> "Single system image is a computing paradigm where a number of distributed computing
> resources are aggregated and presented via an interface that maintains the illusion of
> interaction with a single system. This approach encompasses decades of research using a
> broad variety of techniques at varying levels of abstraction, from custom hardware and
> distributed hypervisors through to specialized operating system kernels and user-level
> tools." — Healy et al., *Single system image: A survey*, JPDC 2016.

Three findings from that survey matter to us:

1. **The kernel-level SSI systems all patch the kernel.** MOSIX, Kerrighed, OpenSSI and
   similar projects put global resource management inside the Linux kernel. They get
   shared PIDs and a shared process table because they own `getpid`, `fork` and `/proc`.
2. **User-level SSI systems give up global PIDs.** Tools such as openMosix user tools,
   Condor and cluster job schedulers present a shared *job* view, not a shared `ps`.
3. **The 2010s moved the same problem into "distributed hypervisors"** (for example
   ScaleMP vSMP), which aggregate memory and CPUs under one machine image.

`distgvx` sits between (2) and (3): a user-level aggregation layer over a user-space
kernel (gVisor), not over hardware.

## 3. Sprite: the design we copy

Sprite is the cleanest example of "many machines, one namespace, one PID space".

* `The Sprite Network Operating System` (Ousterhout et al., 1988) describes kernel calls
  that give "a single, consistent view of the network" plus process migration.
* `Process Migration in the Sprite Operating System` (Douglis, 1987) and
  `Transparent Process Migration` (Douglis and Ousterhout, 1991) give the mechanism.

Four Sprite decisions we copy:

**3.1 PIDs are allocated by the home node and are unique cluster-wide.**

> "Process identifiers in Sprite consist of a home machine identifier and an index of a
> process within that machine. Management of process identifiers, including allocation and
> deallocation, is the responsibility of the home machines named in the identifiers."

We use the same encoding in the control plane: a global PID is
`(node index, guest PID)`. The coordinator is the home for allocation, exactly like a
Sprite home node. Signals go to the home, and the home forwards them to the current node.

**3.2 The filesystem became one namespace per network, on purpose.**

> "In the early versions of the system we permitted different machines to have different
> views of the file system name space. This required `open` and several other kernel calls
> to be forwarded home after migration, imposing about a 20 per cent penalty on the
> performance of remote compilations. In order to simplify migration (and for several
> other good reasons also), we changed the file system so that every machine in the
> network sees the same name space."

This is the main reason `distgvx` mounts the same absolute paths on every node and binds
them at the same absolute paths inside every sandbox. Different views per node would force
us to translate paths on every call.

**3.3 Residual dependencies are accepted, but made explicit.**

> "Residual dependencies are undesirable for three reasons: reliability, performance and
> complexity."

Sprite kept the home node because of them. We keep one too, and we make the dependency
visible: if the coordinator is down, running processes keep running, but no new PID can be
issued and `ps` degrades to the last snapshot.

**3.4 Cost data: forwarding is cheap only if it is rare.**

Sprite measured about 330 ms for an exec-time migration, and "about a tenth of a second to
select an idle host and start a new process on it". That is the cost envelope we target:
the coordinator must answer a start request in the same order of magnitude.

## 4. MOSIX and Kerrighed: what a real global PID space costs

* `MOSIX: An Integrated Multiprocessor UNIX` (Barak and Shochat, 1989) and the
  `Process migration` survey (Milojicic et al., 2000, *ACM Computing Surveys*) describe a
  kernel that presents "a uniform view of the file system, devices and networking
  facilities regardless of the process's current location", with migration invisible to
  the process.
* `Kerrighed: A Single System Image Cluster Operating System for High Performance
  Computing` (2003) and `Towards an efficient single system image cluster operating system`
  (Morin et al., FGCS 2005) show the same result from a different kernel: "Legacy
  multi-threaded applications ... can be executed without re-compilation on a Kerrighed
  cluster."

Both get a global `getpid` because they run inside the Linux kernel. We cannot. We run
*under* a user-space kernel (gVisor) whose PID namespace belongs to the Sentry, and the
Sentry is per-sandbox.

**Consequence for `distgvx`:** we provide the unified PID view at the control plane
(`distgvx ps`, `distgvx kill`, global PID in every log line and in the environment), not
inside the guest's `getpid`. Section 8 of `docs/ARCHITECTURE.md` lists the patch that
removes this gap and the gvx functions it has to touch.

## 5. Plan 9: namespaces instead of one big filesystem

Plan 9 gives the opposite construction to Sprite: no global namespace, a per-process
namespace, and one small protocol (9P).

> "The foundations of the system are built on two ideas: a per-process name space and a
> simple message-oriented file system protocol." — Pike et al., *The Use of Name Spaces in
> Plan 9*, 1993.

> "Although there is no global name space, for a process to function sensibly the local
> name spaces must adhere to global conventions."

Two things we take:

1. **Global conventions instead of a global namespace is a valid contract.** Our contract
   is a fixed root layout (`/nix` read-only, `/home`, `/workspace`, `/var/tmp` writable),
   identical on every node. The mount *source* may differ per node; the paths may not.
2. **A private service namespace is normal.** `/distgvx` inside each sandbox is a small
   per-process directory that reports cluster state. It is not part of the workload's data
   namespace and must stay read-only.

We do not implement 9P ourselves. gVisor already uses a 9P channel between the Sentry and
the host Gofer, and measured cost of that path is high (Section 6). A second 9P hop would
add to the worst-measured number in the system.

## 6. gVisor: the "hypervisor" that is not one

`gvx` is a build of gVisor. Two cost studies tell us what to expect:

* `The True Cost of Containing: A gVisor Case Study` (Young et al., HotCloud 2019):
  "invoking simple system calls is at least 2.2x slower on gVisor compared to traditional
  containers; worse, opening and closing files on an external tmpfs is 216x slower.
  I/O is also costly; reading small files is 11x slower, and downloading large files is
  2.8x slower." Also: the Sentry "exposes 211 of 319 Linux system calls" and uses
  "just 55 unique host calls".
* `Blending Containers and Virtual Machines: A Study of Firecracker and gVisor` (VEE 2020)
  finds the same shape: "Firecracker has high network latency while gVisor is slower for
  memory management and network streaming".

Design consequences, all of them visible in `distgvx`:

1. **One sandbox per container, many processes per sandbox.** Sandbox startup is ~1 s
   and is paid once. A process start is an `exec` RPC into a live Sentry. A node can
   run several containers; each one is its own sandbox process.
2. **No per-file RPC of our own.** File traffic goes straight to the host kernel through
   the gvx bind mount, which is a hostfs filesystem backed by pre-opened host handles.
3. **Do not put small, hot files on a network share.** Nix store paths are large and
   read-once at start; that fits. Small lock files that are polled do not fit. The node
   keeps `/var/distgvx` (sockets, logs, checkpoints) on local disk.

The platform is `systrap` on Linux: syscalls are trapped without KVM, without root and
without a hypervisor device. That is the literal reading of "a hypervisor that is not a
hypervisor": the isolation boundary is a user-space kernel plus `seccomp` and `Landlock`,
not hardware page tables.

## 7. Distributed filesystem: the choice

### 7.1 Requirement

1. `/nix` is one shared **read-only** view of the same store on every node.
2. Other paths (`/home`, `/workspace`) are **read-write** shares visible at the same path
   on every node.
3. It must work from a normal NixOS node with no container storage driver, and must not
   need a daemon on the read-only path.
4. Many small reads must hit the local page cache. Nix evaluation and process start are
   read-heavy and latency-sensitive.

### 7.2 Chosen: NFSv4.2 for both, with different mount options

* `/nix` — exported read-only by the head node, mounted `ro,hard,nfsvers=4.2,fsc,noatime`
  and cached by `cachefilesd`.
* `/home`, `/workspace` — exported read-write, mounted
  `hard,nfsvers=4.2,noatime,_netdev`, with close-to-open consistency.
* Nix needs `local_lock=all` on the client mount; without it, Nix's advisory locks on store
  paths fail on NFS. This is a documented Nix-on-NFS requirement (NixOS wiki, NFS page).

Why this is right for Nix:

* The store is content-addressed and append-only. A read-only export cannot become stale in
  a way that matters: a path either exists with the right hash or it does not.
* One writer (the head node's `nix-daemon`) means no coherence protocol is needed. Sprite
  needed a full cache-coherence scheme because its clients wrote to the same files; Nix
  removed that problem from the design.
* Read-only NFS with `fsc` gives near-local reads after first use, which matters because
  the gVisor cost study shows file opens are the expensive operation.

### 7.3 Rejected alternatives

| Option | Why not for this design |
| --- | --- |
| CephFS | POSIX-correct and the HPC SSI answer, but a cluster of monitors, MDS and OSDs is far more than a head node plus workers, and it is not in nixpkgs as a turnkey module. |
| GlusterFS | Read-only `/nix` works, but self-heal and brick layout add moving parts for a read-only share that needs no healing. |
| JuiceFS / SeaweedFS | Need an object store and a metadata database, and mount through FUSE. FUSE adds a context switch on every open on a path already 216x slower than native. |
| 9P over TCP | Simple and in Linux, but per-request round trips and no client cache by default. It is the slow path already inside gVisor. |
| SSHFS / rclone | Convenient, but a user-space daemon per node on the hottest read path. |
| Overlay on a read-only `/nix` | Useful for *building*, not for *running*. We keep it as an option for nodes that must build (see `docs/ARCHITECTURE.md`, Section 9). |

### 7.4 Nix-specific rules we enforce

1. `/nix` is mounted read-only in the sandbox. A process that must write to the store is
   sent to a node with a writable store, or uses a remote store.
2. `/nix/var` is **not** part of the read-only export. It holds `nix-daemon` state, the
   SQLite database and the daemon socket; those are per-node.
3. Store path ownership and modes must match on all nodes (`root:root`, `0555`/`0444`) or
   Nix's `local_lock=all` and `nix-store --verify` disagree. The NixOS module asserts this.
4. The sandbox user must be able to read every store path, so the guest user is resolved
   from the image, and the mount uses `perms=host` only on writable shares.

## 8. Scheduler shape

We follow the Borg lesson rather than the Ray lesson, because our unit is a process, not a
task graph:

> "Borg ... lets users submit jobs ... and it schedules them" with a centralized
> controller and a per-machine agent. — Verma et al., *Large-scale cluster management at
> Google with Borg*, EuroSys 2015.

So: one coordinator with the full table (like Sprite's centralized idle-host database,
which the 1991 paper says "can scale to systems with hundreds of workstations"), and a
node agent that owns one sandbox. Ray (OSDI 2018) is the reference for the API shape we do
*not* take: we do not own the program's task graph, we only place and track processes.

## 9. Checkpoint and restore

gvx can checkpoint and restore a sandbox (`lifecycle.checkpoint`, `gvx.Restore`). CRIU
(Checkpoint/Restore In Userspace) shows the same idea for plain containers. We do not use
it in the first version: a restore must land on the same filesystem view, and our writable
shares are NFS, so open-file state has to survive the move. `distgvx checkpoint` is
reserved and returns "not implemented" with that reason.

## References

1. J. Ousterhout, A. Cherenson, F. Douglis, M. Nelson, B. Welch. *The Sprite Network
   Operating System.* IEEE Computer 21(2), 1988. DOI 10.1109/2.16.
   <https://www.computer.org/csdl/magazine/co/1988/02/r2023/13rRUwInvDH>
2. F. Douglis. *Process Migration in the Sprite Operating System.* UC Berkeley Tech. Report
   UCB/CSD-87-343, 1987. <https://www2.eecs.berkeley.edu/Pubs/TechRpts/1987/5363.html>
3. F. Douglis, J. Ousterhout. *Transparent Process Migration: Design Alternatives and the
   Sprite Implementation.* Software: Practice and Experience 21(8), 1991.
   <https://people.eecs.berkeley.edu/~prabal/resources/osprelim/DO91.pdf>
4. F. Douglis. *Transparent Process Migration in the Sprite Operating System.* PhD thesis,
   UC Berkeley, 1990. <http://www2.eecs.berkeley.edu/Pubs/TechRpts/1990/Archive/CSD-90-598.pdf>
5. P. Healy, T. Lynn, E. Barrett, J. P. Morrison. *Single system image: A survey.*
   J. Parallel and Distributed Computing 90-91, 2016. DOI 10.1016/j.jpdc.2016.01.004.
   <https://cora.ucc.ie/server/api/core/bitstreams/4b38c7e4-499d-438c-bf7d-3d00c2bfde29/content>
6. D. Milojicic, F. Douglis, Y. Paindaveine, R. Wheeler, S. Zhou. *Process migration.*
   ACM Computing Surveys 32(3), 2000. <https://dl.acm.org/doi/10.1145/367701.367728>
7. A. Barak, A. Shochat. *MOSIX: An Integrated Multiprocessor UNIX.* USENIX Winter 1989.
   See also A. Barak, A. La'adan, A. Shiloh, *The MOSIX multicomputer operating system for
   high performance cluster computing*, FGCS 1998.
8. *Kerrighed: A Single System Image Cluster Operating System for High Performance
   Computing.* Springer, 2003. DOI 10.1007/978-3-540-45209-6_175.
   <https://link.springer.com/chapter/10.1007/978-3-540-45209-6_175>
9. C. Morin, P. Gallard, R. Lottiaux, G. Vallée. *Towards an efficient single system image
   cluster operating system.* Future Generation Computer Systems, 2005.
   <https://www.sciencedirect.com/science/article/pii/S0167739X03001705>
10. R. Pike, D. Presotto, K. Thompson, H. Trickey, P. Winterbottom. *The Use of Name
    Spaces in Plan 9.* ACM SIGOPS Operating Systems Review 27(2), 1993.
    <https://9p.io/sys/doc/names.html>
11. R. Pike, D. Presotto, S. Dorward, B. Flandrena, K. Thompson, H. Trickey, P.
    Winterbottom. *Plan 9 from Bell Labs.* Computing Systems 8(3), 1995.
    <https://9p.io/sys/doc/9.html>
12. E. Young, P. Carata, T. Machado, K. Sohan, A. Rice, A. Hopper. *The True Cost of
    Containing: A gVisor Case Study.* USENIX HotCloud 2019.
    <https://files.usenix.org/s3fs-public/cdn/hotcloud19-paper-young.pdf>
13. *Blending Containers and Virtual Machines: A Study of Firecracker and gVisor.*
    ACM VEE 2020. <https://scail.cs.wisc.edu/papers/vee20-isolation.pdf>
14. *Performance and isolation analysis of RunC, gVisor and Kata Containers runtimes.*
    Cluster Computing, 2022. DOI 10.1007/s10586-021-03517-8.
15. A. Verma, L. Pedrosa, M. Korupolu, D. Oppenheimer, E. Tune, J. Wilkes. *Large-scale
    cluster management at Google with Borg.* EuroSys 2015.
16. P. Moritz, R. Nishihara, S. Wang, A. Tumanov, R. Liaw, E. Liang, M. Elibol, Z. Yang,
    W. Paul, M. Jordan, I. Stoica. *Ray: A Distributed Framework for Emerging AI
    Applications.* OSDI 2018.
17. R. Sandberg, D. Goldberg, S. Kleiman, D. Walsh, B. Lyon. *Design and Implementation of
    the Sun Network Filesystem.* USENIX Summer 1985.
18. M. Satyanarayanan, J. Kistler, P. Kumar, M. Okasaki, E. Siegel, D. Steere.
    *Coda: A Highly Available File System for a Distributed Workstation Environment.*
    IEEE Transactions on Computers 39(4), 1990.
19. M. Nelson, B. Welch, J. Ousterhout. *Caching in the Sprite Network File System.*
    ACM TOCS 6(1), 1988.
20. E. Dolstra, M. de Jonge, E. Visser. *Nix: A Safe and Policy-Free System for Software
    Deployment.* USENIX LISA 2004. <https://edolstra.github.io/pubs/nspfssd-lisa2004-final.pdf>
21. NixOS Wiki, *NFS* (section "Nix store on NFS", `local_lock=all`).
    <https://wiki.nixos.org/wiki/NFS>
22. gVisor / `gvx` source and docs: Sentry, Gofer, systrap platform, `gvx-ctrl/2`.
    <https://github.com/gfire-sigs/gvx>
23. CRIU: Checkpoint/Restore In Userspace. <https://criu.org>
