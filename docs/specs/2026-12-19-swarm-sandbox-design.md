---
created: 2026-12-19
status: implemented
roadmap: "#17"
---

# Swarm sandbox

Molecule agents run as wasm. A swarm member that builds software needs a
native shell and native file tools: a compiler, a test runner, `git`. A swarm
sandbox gives each member of chosen roles its own Linux container. The
containers belong to one pod per swarm, and that pod runs in a shared Kata VM.

This extends the swarm-attached sandbox (roadmap D8/#17). An attached
sandbox (`/v1/swarms/{id}/sandboxes/{name}`, `swarm_sandboxes`) is one
named sandbox that members share. The swarm sandbox here
(`/v1/swarms/{id}/sandbox`, `swarm_sandbox_slots`) gives each member its
own slot: one container of the swarm's one pod, bound to the member.

In brains-and-hands terms, the brain (the molecule agent loop) stays where
it runs. Only the hands move: the stock `bash`, `read_file`, `write_file`,
`edit_file`, `glob` and `grep` tools run in the member's container,
through molecule's `RemoteWorkspace` hook.

Each layer knows only its own concerns:

- Molecule knows a remote workspace, not Kata.
- Daimyo knows a sandbox class, its pod and its containers, not Cargo.
- Cicada declares the class and the roles, not cgroups.

Nothing infers a toolchain from pin files. A class declares what its image
offers; the only environment switch is `nix develop`. A command runs inside
`nix develop` when the class enables Nix and the command's directory (or a
parent within the work directory) has a `flake.nix`.

## Declaring it

### The SandboxClass

A SandboxClass with `swarm` set is swarm-shared. A plain
`POST /v1/sandboxes` refuses it.

```yaml
apiVersion: daimyo.shdr.ch/v1
kind: SandboxClass
metadata: {name: cicada-builder, namespace: org-seven30}
spec:
  image: registry.example/cicada/builder@sha256:…
  resources:              # the pod's budget, shared by its containers
    cpu: "4"
    memory: 8Gi
    workspace: 20Gi       # each container's own work volume
    requests: {cpu: "2", memory: 4Gi}
  defaultTtl: 4h
  maxTtl: 24h             # the pod's lifetime cap; the swarm's expiry also caps it
  nix: true               # optional: shared /nix store and `nix develop`
  runtimeClassName: kata-swarm
  swarm:
    description: Debian trixie, rust 1.99, node 22   # shown to the agents
    commands: [cargo, rustc, node, rg, git]
    caches:                                          # shared by all members
      - {name: cargo, path: /cache/cargo, size: 20Gi}
    idleTtl: 15m          # pod goes after this long with no member bound
```

Any class may now set `runtimeClassName`; without it the class uses the
server's runtime class. Cache names are DNS labels. Cache paths are absolute
and must lie outside `/workspace`, `/nix` and `/opt/daimyo`.

### The swarm

Declare the swarm's `sandbox` at create time or later. Either way the caller needs
`swarm::manage` on the swarm and `sandbox::create` on the class.

```json
POST /v1/orgs/{org}/projects/{project}/swarms
{ "roles": {"builder": {"agent": "molecule", "operation": "chat", "max": 4}},
  "sandbox": {"class": "cicada-builder", "roles": ["builder"]} }

PUT    /v1/swarms/{id}/sandbox   {"class": "cicada-builder", "roles": ["builder"]}
                                 # optional "pushFence": "lease" (default) | "none"
GET    /v1/swarms/{id}/sandbox   → {swarm, sandbox, pod?, slots?: [{slot, state, alias}]}
DELETE /v1/swarms/{id}/sandbox
```

A member gets a container when its alias is one of the roles, or `<role>-<n>`.
The declarer's principal is stored with the declaration and owns the pod.
At pod creation the server checks again that this principal may still
create sandboxes of the class.

## The pod

The pod is created lazily, on the first call of a member. It is
an ordinary `sandboxes` row labelled `{swarm, swarmSandbox: true}`, and it counts
once against the org's sandbox quota.

- **Container count.** Sum, over the sandbox roles, of each role pool's
  `max`. A pool with no `max` counts its `min`, and every role counts at
  least 1. A role with no pool counts 1. Swarm pools and the swarm machine's
  pools both count. One pod holds at most 32 containers.
- **Pod spec.** The class's `runtimeClassName`, with the class resources as
  pod-level `spec.resources`. `restartPolicy: Always`, PSA restricted
  (uid 10001), no service links.
- **Init containers.** `install-exec` copies the static `daimyo-exec`
  binary from `[sandbox] execImage` (default: the sidecar image) into
  `/opt/daimyo/bin`. With Nix, `install-nix` also runs. Neither states any
  resources.
- **`slot-<n>` containers.** Each runs the class image with
  `daimyo-exec init` as PID 1, a reaping init. It states no resources and
  has its own `emptyDir` at `/workspace`, with `HOME=/workspace/home`.
  Every cache mounts read-write at its path, and the shared `/nix` mounts
  when the class has Nix.
- **Expiry.** `min(swarm expiry, now + maxTtl)`.

A pod that finds no room waits for it instead of failing, and a member holds
its container for a turn, not for life: see
[waiting for a workspace](2026-12-23-workspace-queue-design.md).

The sandbox reaper's sweep (every 15 s, and on a wake) deletes the pod in any of these cases,
once no slot holds unsaved work:

- the swarm is no longer open;
- the swarm drops its `sandbox`;
- the declaration now names another class;
- the pod failed or is gone;
- no slot has been held for `idleTtl`, or a start waits for the pod's room;
- it never came up and no member has asked for it for ten minutes.

The next call creates a fresh pod.

## Binding

Each container is a `swarm_sandbox_slots` slot:
`free → bound → releasing → free`.

- **Bind.** A member's first call binds the lowest free slot
  (`FOR UPDATE SKIP LOCKED`), and later calls reuse that slot. Two binds of
  one session serialize on an advisory lock, and a unique index backs that up.
- **Generation.** Every bind and every release start bumps the slot's
  `generation`. A stale release cannot start or finish (fencing).
- **All slots held.** The call waits in line, and after 20 seconds answers 409
  with the count, `retry_after: 2` and `queued: true`. The member's container is never shared.
- **Release.** Once the member session is closed (or gone, or moved to
  another swarm), or its container is parked and wanted, the sweeper fences the slot `releasing`. It then runs
  `daimyo-exec reset` in the container, which kills every process but init
  and empties `/workspace`, `/tmp` and `/var/tmp`. Then it frees the slot.
  The sweeper renews the generation after sync and bounds reset to 90
  seconds. After two minutes it can reclaim a stalled release.
- **Repeated reset failures.** Each failed reset consumes its generation.
  A successful reset clears the slot's failure count. Three failures in one
  release leave the slot fenced and stop further resets of that slot.
  The pod drains. Existing holders keep their containers and new binds
  receive 503 with a 30-second retry delay. When every remaining non-free
  slot has exhausted its reset budget, the sweeper retires the pod. The
  next member call provisions a new pod from the swarm's declaration.

## The member's workspace (vfs)

A member's session mounts (roadmap #42, `vfs_mounts`) under `/work` live
in its container's work directory: `/work/app` is `/workspace/work/app`.
Local-only mounts (scratch, caches) and mounts outside `/work` are not
materialized there.

With workspace storage and an org bucket configured, the server creates
one writable `workspace:session` journal mount at `/work` (migration 0145)
unless a mount already owns that path. Explicit mounts keep their sources,
permissions and nested exclusions. Without storage, an unmounted workspace
remains local to its container. A prepared container from before the rollout
is adopted on its next call or sync, preserving its local edits.

The journal includes `.git`, uncommitted source and untracked files. Workspace
exclusions skip build products such as `target/` and `node_modules/` as well
as harness scratch paths.

- **At bind.** The first call after a bind prepares the slot (the
  `prepared` flag; every bind starts unprepared). A read-only mount is
  synced to its version. A writable mount's live copy is claimed first
  (`claim_live`, a fresh epoch from the lease fencing sequence) at the
  location `swarm-sandbox:<sandbox>/<slot>/<session>:<path>`, then synced. The
  org's journal backend (`JournalBackend::for_org_bucket`) holds the
  versions. A per-session advisory lock serializes preparation and reset.
  The preparer rechecks the binding generation and prepared flag before
  claiming mounts, then finishes the restore before admitting tools.
- **Sync points.** Before writing a model or tool checkpoint and syncing
  the continuation journal, Molecule checks the workspace through
  **`POST /v1/swarms/{id}/sandbox/sync`** (`{committed: n}`). A restart
  during this request resumes from the previous checkpoint.
  Molecule checks once on startup and after writes or
  writable commands. A failed or timed-out check (20 seconds) logs a warning
  and leaves the workspace due for another check at the next boundary.
  The continuation and remote files commit independently. A saved tool
  receipt alone does not prove that its file edits survived. Turn end
  always requests another scan. Release is the last sync point. Each writable mount whose live copy is still this
  container is snapshotted. When it changed, the new version is recorded
  and committed, fenced by the epoch. A container whose live copy was
  claimed elsewhere since cannot commit. At release the live copy is also
  given up.
- **A final save that fails.** The slot stays `releasing` with its files
  untouched, `GET /v1/swarms/{id}/sandbox` shows `saveFailures` and
  `saveError`, and the sweeper tries again after two minutes. After three
  failures it keeps the whole work directory (minus the workspace exclusions)
  as one archive, `workspace-rescues/<session>/<id>.tar.gz` in the org's
  bucket, written by `tar` straight from the container. Only when the bucket
  confirms its size is the container reset and freed. `rescues` in the same
  answer lists the archives with the reason; a person restores one by hand,
  since the session's workspace stays at its last saved version. If the
  archive fails too, the container is left as it is and both are tried again.
- **No pod goes with unsaved work in it.** A running pod whose swarm closes,
  drops its sandbox or changes class, or that is near its end (15 minutes, or
  an eighth of a shorter life), takes no new member and has its slots
  released first; it is deleted once they are. A pod past its expiry is kept
  for up to an hour more for this. After that it is deleted with an error in
  the log: neither way of saving has worked for over an hour by then.
- **Eviction.** Removing a slot revokes its live claims. The next bind
  claims a fresh epoch and restores the last committed version, even if
  the previous pod vanished without a reset. Edits since the last
  successful sync can be lost. An idle bound member may upgrade its graph
  in place. Its upgrade checkpoint is preview-only while the mount is live,
  and rewind still requires release.
- **The target.** The server is the `daimyo_vfs::MaterializationTarget`
  (`MemberTarget`). It runs `daimyo-exec target` in the container under
  Landlock, with only the work directory writable. The ops are `scan`
  (hashes; it skips the workspace exclusions, and the server's filter still
  decides what is covered), `put`, `remove` and `pull`. Links are content
  and are never followed, as with `LocalDir`.
- **Unchanged files.** Most commands change nothing, so a scan does not read
  a file again when it can prove it is the same. It always lists every
  directory and stats every file, asking the filesystem rather than the
  guest's cached attributes. It reuses the hash of its last scan only when
  path, device, inode, size, mode, mtime and ctime are equal: no member can
  set a ctime. A file is always read when its ctime is less than two seconds
  old (more for a large file) or while a process maps it shared. Without a
  readable record, or when a process hides its mappings, every file is read.
  The record lies in `/workspace/.daimyo-hashes`, which no member command can
  write, and goes with the slot's reset. The commit still compares the whole
  tree with the last saved version, so a save that was cut off or a crash after
  a command loses nothing that it did not lose before. A sync that does not
  park the slot is one exec: the scan checks the marker itself.
- **Transport.** Kata loses the end of an exec's stdin, or everything past
  the next 32 KiB of its stdout, once that stdin is closed. So no operation
  depends on that end. A request up to 32 KiB travels in argv with no exec
  stdin; `pull` and `remove` are cut to fit (24 KiB of paths, 16 MiB of
  bodies). A larger request (`put`, a big `write`) states its length: the
  container reads that many bytes and closes the command's stdin itself,
  while the exec stdin stays open until the output has drained. Each
  operation is also bounded inside the container (`timeout`), because
  aborting an exec leaves its process running.
- **A caller that leaves.** A sync or a restore runs to its end even when the
  request that asked for it is gone (a checkpoint waits only 20 seconds). The
  next sync of the session waits for it and then saves what is new.

## Emptied slots

A VM restart can empty a slot volume. A container restart keeps it.

- **Marker.** Preparation writes `/workspace/.daimyo-slot` with the sandbox,
  slot and binding number. A member cannot write `/workspace`. Every checked
  `daimyo-exec` call compares the marker before it creates a folder.
- **Loss.** A server-run check confirms a missing or different marker. The
  server then saves nothing, marks the slot unprepared and records one report
  per swarm and session. It restores the last saved version.
- **Report.** `Start`, `Exec`, `Read`, `Write`, `Glob` and `Grep` return the
  report once, as a failure, and do not run. A `Read` of a file named
  `AGENTS.md` does not: the runner reads it by itself and hides errors. Other
  calls, syncs and releases never close the report. It stays open while the
  restore fails.
- **Release.** A lost slot is reset and freed without a save. The report stays
  with the session, so the member gets it on the next binding.
- **Saved release.** After the save (or the rescue archive), the server marks
  the releasing slot unprepared, then resets it. The reset deletes the marker.
  A failed or interrupted reset is retried without a save or a marker check,
  so it reports no loss.
- **No marker.** Slots prepared before the rollout, and pods with an older
  `daimyo-exec`, behave as before. An emptied slot without a marker therefore
  loses saved files. The next turn-end sync or release saves the emptied folder
  as a new committed version and records no loss. A restore of that version
  does not bring the saved file back. This also applies to slots prepared
  before the rollout, until they are prepared again with a marker. The test
  `control_without_a_marker_a_save_after_emptying_loses_the_saved_file` shows
  it on a slot without a marker on the current code.

## Calls

Two routes, both for the swarm's own member sessions only (workload token
with a matching swarm identity):

- **`GET /v1/swarms/{id}/sandbox/me`** returns `{enabled, description, commands}`.
  The description is built from the class's declarations only.
- **`POST /v1/swarms/{id}/sandbox/calls`** takes one call:
  - `{op: "exec", command, cwd, env, stdin, timeoutMs, maxOutputBytes, readOnly}`
  - `{op: "read", path, maxBytes}`
  - `{op: "write", path, content, expect?}`
  - `{op: "glob", pattern}`
  - `{op: "grep", pattern, path, maxMatches}`

  The reply is tagged by `result`:
  - `exec` (`exitCode`, `stdout`, `stderr`, `truncated`, `timedOut`)
  - `content`
  - `written`
  - `paths`
  - `matches`
  - `notFound`, `tooLarge`, `conflict`, `failed`

  Byte fields are base64. A pod that is still starting after 20 seconds answers
  503, and a member whose container is being reset gets 409, both with
  `retry_after` and `queued: true`: asking again gets there.

Each call is a `pods/exec` of `daimyo-exec` in the member's container:

- `exec` runs `daimyo-exec shell --work /workspace/work --rw …`, with
  `--read-only`, `--nix-develop` and `--timeout-ms` as needed, and the
  script after `--`. `daimyo-exec` then:
  - sets `no_new_privs`;
  - applies Landlock: read everywhere; write only to the work directory
    (unless read-only), `HOME`, `/tmp`, `/var/tmp`, `/dev`, the caches and
    `/nix`;
  - scopes abstract unix sockets, because the containers share the pod's
    network namespace;
  - runs `bash -c` in its own process group, killed on timeout.
- File operations run `daimyo-exec op` under the same policy. Paths
  resolve within the work directory after symlinks. A write with `expect`
  is an in-place compare-and-write under `flock`.
- **Git.** The server's `ExecEnv` hook mints the §10.3 git proxy token for
  the member's own workload principal, so pushes and fetches are scoped to
  the member's grants. The token travels on stdin, never in argv. Pushes
  are fenced by lease (`pushFence`, default `lease`): each command's token
  binds the exclusive leases the member's session holds as it starts,
  found by the server, and a push needs them all still held. A member
  holding none cannot push. `pushFence: none` leaves pushes to the grants
  alone (git proxy spec §2.5).
  This needs `[sandbox.gitProxy] enabled = true`. The chart sets it with
  `scope = "swarm-sandbox"`, so only member calls get a token and plain
  sandbox execs get none (`scope = "all"` gives them one too). The proxy
  has its own git-only port (8082, Service `<fullname>-api` port `git`),
  and the pod carries `daimyo.shdr.ch/swarm-sandbox: "true"` so the cluster
  can allow it that port alone (git proxy spec §3.1).

## Molecule

`daimyo-molecule` checks `sandbox/me` at the start of every run of a swarm
member. When it is enabled, the run sets `HostConfig::remote_workspace` to
an adapter over `sandbox/calls`, which carries the run's own Daimyo API grant.
The adapter retries for up to 5 minutes while the pod starts or the
member's container resets. It fails clearly when every slot is held.
Other runs keep the local `/work`.

## Preparation before a turn

A session machine can prepare its member's sandbox checkout and run ordered
commands before starting a turn with `prepareSandbox` (contract
`sandbox-prepare-v1`). The machine receives one `sandboxPrepared` event named
by the action's `name`.

- **Execution boundary.** `prepareSandbox` runs in the engine's out-of-band
  `machine_host::prepare` worker using the existing `machine_effects` outbox
  and dedupe key `prepare:<instance>:<journal_seq>:<ordinal>`. It constructs
  the member session's own `Principal::Workload` from the authoritative
  `sessions` row (never `machine_instances.principal`), so class limits, git
  proxy tokens and lease push fences match ordinary member calls. No new HTTP
  route or role is added.
- **Allocation vs timeout.** A timeout before the member obtains a running
  sandbox reports `failure.kind: "allocation"` (fields for unreached stages
  are absent or null). A timeout after a running sandbox is acquired reports
  `failure.kind: "timeout"`.
- **Checkout safety.** Preparation checks out the exact 40-hex commit into
  `checkout.path` relative to `/workspace/work`. If the directory holds
  uncommitted files or unpushed commits, preparation leaves it untouched and
  creates a detached git worktree at a sibling path, reporting that absolute
  path as `checkoutPath`.
- **Commands and redaction.** Commands run in order inside `checkoutPath`
  under the class's Nix and Landlock policy. Every command records `head`,
  `podUid`, `command` and `exitCode`. A Ready pod alone never reports `ok: true`
  when a command fails. `outputTail` and `failure.message` are bounded to
  8 KiB and secret-redacted before delivery.
- **Slot holding and pod guard.** After preparation, the slot parks for at
  most the class `idleTtl`. While a turn with `runTurn.requireSandbox.podUid`
  is queued or active for that pod UID, the slot stays held (excluded from
  `park`, `park_cold`, `to_release` and `spare_pods!`) until the turn ends or
  is canceled. A second preparation while held reuses the same slot and leaves
  checkouts at other paths unchanged. On pod UID mismatch, turn start fails
  before any model call with `turnEnded` outcome `failed` and error beginning
  `sandbox_replaced:`, and any sandbox call during the turn refuses with
  `sandbox_replaced:` without allocating a replacement pod.

## Not yet

- **Shared `/nix`.** The store is writable by every member, so one member
  can affect another member's store paths.
