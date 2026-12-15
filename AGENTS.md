# Longhorn SPDK Engine: guide for contributors and coding agents

This file is the single source of truth for humans and coding agents (GitHub
Copilot, Claude, Cursor, etc.) working on `longhorn-spdk-engine`. When it
disagrees with a tool-specific file, this file wins. `.github/copilot-instructions.md`
only points here.

Read [Rules for changes](#rules-for-changes), [Locking and lifecycle rules](#locking-and-lifecycle-rules),
[Build, test and validate](#build-test-and-validate) and
[Commits and pull requests](#commits-and-pull-requests) before changing anything,
and [Code review](#code-review) before reviewing a pull request. The rest is a map
of the codebase.

## Project overview

Longhorn SPDK Engine is the control logic of the Longhorn V2 data engine. It
drives an [SPDK](https://spdk.io/) `spdk_tgt` process through JSON-RPC (via
[`go-spdk-helper`](https://github.com/longhorn/go-spdk-helper)) and exposes the
result as a gRPC service (`spdkrpc.SPDKService`). The gRPC API is defined in
[`longhorn/types`](https://github.com/longhorn/types) and vendored here. This
repository is a library with no `main.go`. It is embedded by
`longhorn-instance-manager`, which hosts the service next to `spdk_tgt`, and it is
driven by `longhorn-manager` through that service.

The data path is built from these SPDK objects:

- **Disk**: a block device registered as an SPDK bdev with an lvstore on top
  (drivers: `aio`, `nvme`, `virtio-blk`, `virtio-scsi`).
- **Replica**: an lvol chain (head, snapshots, optional backing image or
  linked-clone entrypoint) in a disk's lvstore, exposed over NVMe-oF/TCP.
- **Engine**: a `bdev_raid1` on top of the NVMe-oF bdevs of its backends, exposed
  as an NVMe-oF/TCP target. A backend is a replica (RAID1 layout) or a ShardGroup
  (erasure-coded layout).
- **EngineFrontend**: the host side of a volume (NVMe-oF initiator and device
  mapper, or ublk). It also handles suspend/resume, expansion and switchover
  between engines.
- **Shard / ShardGroup**: erasure-coded (EC) layout. A Shard is one lvol on a
  node. A ShardGroup process runs `bdev_ec` over `k+m` shards, puts a per-volume
  lvstore and head lvol on it, and exposes that lvol to the engine.
- **BackingImage**, **Restore** / **EngineRestore**: backing image lvols and
  backup restore.

The main issue tracker is `longhorn/longhorn`, not this repository. Design context
for a change usually lives in the linked issue.

## Repository structure

| Path | Purpose |
| --- | --- |
| `pkg/spdk/` | Core implementation. Nearly all changes land here |
| `pkg/spdk/server*.go` | gRPC server: `server.go` (state maps, locks, monitors, port allocation) plus one file per resource (`server_engine.go`, `server_replica.go`, `server_enginefrontend.go`, `server_shard.go`, `server_shardgroup.go`, `server_disk.go`, `server_backingimage.go`, `server_log.go`) |
| `pkg/spdk/engine.go` | `Engine`: raid1 bdev, NVMe-oF target, snapshots, replica add/rebuild, expansion, backup |
| `pkg/spdk/enginefrontend*.go` | `EngineFrontend`: initiator, ublk, suspend/resume, expansion, switchover, persisted records (`enginefrontend_persist.go`) |
| `pkg/spdk/replica.go` | `Replica`: lvol chain, snapshots, rebuilding, clone, restore |
| `pkg/spdk/backend*.go` | `Backend` interface and its two implementations: `replicaBackend` and `shardGroupBackend` |
| `pkg/spdk/shard.go`, `shardgroup.go` | EC layout |
| `pkg/spdk/disk.go`, `pkg/spdk/disk/` | Disk lifecycle and the driver registry (`aio/`, `nvme/`, `virtio-blk/`, `virtio-scsi/`) |
| `pkg/spdk/backing_image.go`, `backup.go`, `restore*.go` | Backing image, backup and restore |
| `pkg/spdk/ublk_target.go`, `io_hooks.go` | ublk target setup; package-level hooks for OS/file access that tests replace |
| `pkg/client/` | gRPC client (`SPDKClient`), one file per resource. Used by the engine to talk to peer SPDK services, and by external callers |
| `pkg/api/` | API models returned by the server and client (`Replica`, `Engine`, `Lvol`, ...) |
| `pkg/types/` | Shared constants and enums: `Mode`, `InstanceState`, `InstanceType`, frontends, ports, backup parameters |
| `pkg/log/` | `SafeLogger`, a mutex-protected logrus wrapper used by every instance type |
| `pkg/util/`, `pkg/util/broadcaster/` | Helpers and the update broadcaster |
| `pkg/spdk_test.go`, `pkg/linked_clone_test.go` | Integration tests that run a real `spdk_tgt` (package `pkg`, test-only) |
| `scripts/` | `build`, `validate`, `test`, `ci`, `entry`. Invoked by the Makefile and Dockerfile |
| `.github/` | CI workflows, PR template, Mergify rules, the `go-module-update` agent |
| `vendor/` | Vendored dependencies (checked in), including the generated `spdkrpc` code |

## Architecture notes

### Server state and update channels

`Server` (`pkg/spdk/server.go`) owns the maps `diskMap`, `replicaMap`, `engineMap`,
`engineFrontendMap`, `shardMap`, `shardGroupMap` and `restoreFrontendMap`. Each
RPC looks up the object under the server lock, releases it, and then works on the
object under that object's own lock. Do not hold the server lock across SPDK RPCs
or peer gRPC calls.

Each instance type has an `UpdateCh` feeding a broadcaster, which streams
instance updates to watchers. `UpdateCh` is deliberately **not** protected by the
instance lock. Do not send on it from a path that may block while holding a lock
that a consumer could need.

The server runs periodic monitors (`MonitorInterval`) that verify the live SPDK
state against the in-memory state. They use generation counters
(`replicaMapGen`, `shardMapGen`, `shardGroupMapGen`) to avoid overwriting a map
that an RPC changed while the verification was running. Preserve this when adding
verification logic.

### Engine, backends and layouts

The engine treats every peer as a `Backend` (`pkg/spdk/backend.go`). For an EC
volume the single backend is the ShardGroup and is still called a "replica" in
engine code. Keep `engine.go` layout-agnostic: layout-specific decisions belong in
the backend implementations or in the server layer, not in `Engine`.

**Delete-path invariant.** `Backend` has no `Delete()` method on purpose. Engine
teardown calls `bdev_raid_delete` and `bdev_nvme_detach_controller` directly. Do
not add a backend-aware delete to that path. A ShardGroup detach uses
`cleanupRequired=false` and must never delete the lvstore on top of `bdev_ec`;
that lvstore is destroyed only when the volume is deleted. This is the bug class
behind the EC volume detach data-loss issue, so treat any change near these paths
as high risk.

### Instance state

`types.InstanceState` (`pending`, `stopped`, `running`, `terminating`, `error`,
`suspended`) and `types.Mode` (`WO`, `RW`, `ERR`) are part of the contract with
`longhorn-manager`. Do not rename values or change when a transition happens
without checking the consumer. Keep `ErrorMsg` meaningful, because it is shown to
users.

### gRPC API

The service definition and generated code come from `longhorn/types`. To add or
change an RPC or message, change that repository first, then bump the dependency
here (see [Dependencies](#dependencies)) and implement the server and client
sides. The server returns `grpcstatus` errors with a suitable `grpccodes` code
(`NotFound`, `InvalidArgument`, `FailedPrecondition`, ...). The client and the
callers rely on those codes. Do not downgrade everything to `Internal`.

### Host-side effects

The EngineFrontend changes the host: NVMe controllers, device mapper devices,
ublk devices. Code that enters the host namespace uses `go-common-libs/ns`. These
operations are serialized per volume by the volume host lock. Operations that
mutate host NVMe/dm state for a volume must take it.

## Locking and lifecycle rules

Almost every bug found in review of this repository is a lock, ordering or
lifecycle bug. Before touching `engine.go`, `enginefrontend*.go`, `replica.go`,
`shardgroup.go` or `server*.go`, read the comments of the function you change and
of its callers. The rules below are the ones that are documented in the code.

- Every instance type embeds `sync.RWMutex`. Helpers named `...Locked` or
  `...NoLock`, and comments saying "caller must hold ...", state the contract.
  Keep them accurate when you change a function.
- **Lock order.** The per-volume host lock is taken before the server lock
  (`registerRestoreFrontend` takes the server write lock while its caller holds the
  host lock). `Engine.replicaAddLock` is taken before the Engine lock. The
  EngineFrontend is suspended before the Engine lock is taken in `ReplicaAdd`,
  because an EngineFrontend snapshot holds the frontend lock while calling into the
  Engine, and the opposite order deadlocks.
- Slow work (peer gRPC calls, SPDK RPCs that can wait on NVMe-oF timeouts) must run
  outside the Engine lock where the existing code does so. `ReplicaAdd` uses a
  multi-phase lock pattern and `replicaAddFinishUnlockedHook` is a regression guard
  for it. Do not collapse the phases back into one critical section.
- A restore connects a temporary initiator to the volume NQN, and disconnecting it
  drops every host connection to that NQN. This is why `restoreFrontendMap` and
  `validateVolumeReadyForFrontendLocked` exist. Keep restore, create and delete
  consistent with them.
- During expansion, the NVMe target must not be disconnected, and the ANA state
  must not be changed concurrently. Follow the comments in `Expand` and
  `SetTargetListenerANAState`.
- A snapshot taken while writes allocate clusters in a replica head can abort
  `spdk_tgt` or corrupt lvstore metadata (spdk/spdk#3113). The frontend suspension
  around snapshot-related steps is required and must not be skipped.
- Background goroutines must stop on `ctx` or `stopCh`. Close `stopCh` and similar
  channels only through their `sync.Once` helpers (`signalStop`,
  `unregisterRestoreFrontend`, `markRestoreTeardownDone`).
- Operations must be idempotent and safe to retry. `longhorn-manager` retries RPCs,
  and instance-manager can restart, so create/delete/start/stop paths must tolerate
  being run again against partially created SPDK objects.
- Names matter. Replica snapshot lvols are `<replica name>-snap-<snapshot name>`.
  Shards have an external name `<volume>-<slot>` and an SPDK-internal lvol name
  `shard-<volume>-<slot>` (`GetShardName`, `GetShardLvolName`). Do not mix them.

## Rules for changes

- Keep changes small and focused on the linked issue. Do not mix unrelated
  refactors with a fix.
- **Do not change behavior unintentionally.** For refactors and fixes, preserve
  existing logic, return values, error semantics, gRPC codes, instance states and
  API output unless the issue says otherwise. When in doubt, add a test that pins
  the old behavior.
- Errors must not be dropped. Wrap them with actionable context using
  `github.com/cockroachdb/errors` (`errors.Wrapf`, `errors.Wrap`), which is the
  dominant style. `fmt.Errorf` with `%w` also exists in older code. Match the
  surrounding file, and do not convert a whole file in a functional PR.
- Logging uses `logrus` through `*safelog.SafeLogger` (`e.log`, `r.log`, ...) with
  `WithError` and `WithField(s)`. Do not add log spam in monitors and loops that run
  periodically.
- Be careful with concurrency: avoid goroutine leaks, always propagate
  `context`/stop channels, and keep lock ordering consistent with
  [Locking and lifecycle rules](#locking-and-lifecycle-rules).
- Be careful with long-lived processes. The service runs for the lifetime of the
  instance-manager pod, so avoid anything that grows per volume operation or per
  monitor tick (unbounded maps, un-stopped timers/goroutines, leaked gRPC client
  connections). Close clients returned by `newServiceClient` and similar factories.
- Prefer a nil-safe, test-friendly seam over calling OS or SPDK directly. Existing
  seams are function fields on the instance types (`...Fn`), `ServiceClientFactory`,
  `ReplicaAdder`, the `Backend` interface and the package-level variables in
  `io_hooks.go`.
- Do not edit files under `vendor/` by hand (see [Dependencies](#dependencies)).
- Do not add new dependencies without a clear need.
- Use `any` instead of `interface{}` in new code.

## Code style

- Format with `gofmt`/`go fmt`; `go vet` and `golangci-lint` must pass. There is
  no repo-local golangci config, so the pinned version in the `Dockerfile` with its
  defaults is what CI runs.
- Imports are grouped with blank lines. No script enforces it in this repository,
  so follow the file you edit. The common order is: standard library; third-party
  (`github.com/cockroachdb/errors`, `logrus`); third-party with an alias (`retrygo`,
  `grpccodes`, `grpcstatus`); `github.com/longhorn/...` without alias; Longhorn
  modules with an alias (`spdkclient`, `spdktypes`, `helpertypes`, `helperutil`,
  `commonnet`, ...); this repo; this repo with an alias (`safelog`). Reuse the
  aliases that already exist in the package.
- Comment only what needs clarification: non-obvious reasons, invariants, lock
  contracts and workarounds. Do not narrate the code. Existing comments that record
  a lock order or an invariant must be kept up to date.
- Spell-check is enforced by `codespell` (`.codespellignore` lists exceptions).

## Build, test and validate

Official builds run in Docker. The `Dockerfile` pins the Go toolchain and
golangci-lint, and builds SPDK, nvme-cli, libjson-c and `go-spdk-helper` from
`longhorn/dep-versions`:

```bash
make            # default target: ci (build, validate, test inside a privileged container)
make validate   # go vet, golangci-lint, go fmt (in the validate stage)
make test       # build the test image and run ./scripts/test in a privileged container
make ci         # same as the default, and writes coverage.out to the repo root
```

For quick iteration on a developer machine with Go installed (vendoring is on by
default because `vendor/` exists):

```bash
go build ./...
go vet ./pkg/spdk/...
gofmt -l pkg/

# testify-style tests
go test ./pkg/client/ ./pkg/types/ -count=1
# gopkg.in/check.v1 tests use a single Test(t) entry point; filter with -check.f
go test ./pkg/spdk/ -count=1 -check.f 'TestApplyVerifiedState'
```

Always run the smallest relevant test selection first, then the whole package.

**Do not run `scripts/test` directly on a workstation.** It is written for the
container started by `make test`. It requires hugepages and kernel modules
(`nvme-tcp`, `vfio_pci`/`uio_pci_generic`, `ublk_drv`) on the host, takes a global
`flock` on `/tmp/longhorn-spdk.lock`, bind-mounts the host `/dev` and `/sys`, runs
`losetup -D` (detaching every loop device), and runs `go test -v -p 1 -race` with a
180 minute timeout. Integration tests in `pkg/spdk_test.go` start a real `spdk_tgt`.
If you cannot run them (no privileged Docker, no hugepages), say so in the PR
instead of skipping silently.

Before sending a PR run at least: `go build ./...`, `go vet` on touched packages,
`gofmt -l` on touched files, and the tests of touched packages. If you changed a
lock, a state transition or an SPDK call sequence, also run the affected tests with
`-race`.

## Testing

- Unit tests live next to the code (`*_test.go`). Most of `pkg/spdk` uses
  `gopkg.in/check.v1` (`type TestSuite struct{}`, `func (s *TestSuite) TestXxx(c *C)`,
  entry point `func Test(t *testing.T) { TestingT(t) }`). `pkg/client` and
  `pkg/types` use `testing` with `testify`. Follow the style of the surrounding test
  file.
- Most `pkg/spdk` unit tests run without SPDK, using fakes: `fakeBackend`
  (`backend_fake_test.go`), `MockReplicaAdder`, the `...Fn` function fields on
  `EngineFrontend`, a fake `ServiceClientFactory`, and the hooks in `io_hooks.go`.
  Add new seams in the same way instead of requiring a real `spdk_tgt` for logic
  that does not need one.
- The package-level hook variables are replaced by tests and are **not** safe for
  parallel tests. Restore them with `defer`, and do not use `t.Parallel()` with them.
- Tests that need a real `spdk_tgt`, a loop device or the host NVMe stack belong in
  `pkg/spdk_test.go` (or next to it), because only that setup starts `spdk_tgt`.
- Prefer table-driven tests. Cover the success path, error paths and the edge case
  that motivated the change. For locking changes, add a test that would deadlock or
  race (`-race`) without the fix. `replicaAddFinishUnlockedHook` and
  `enginefrontend_race_test.go` show the pattern.
- A bug fix should come with a test that fails without the fix. If the fix is not
  unit-testable, state how it was verified in the PR.
- End-to-end behavior is tested in `longhorn/longhorn-tests`, not in this repo.

## Dependencies

- `go.mod` pins Longhorn libraries (`go-spdk-helper`, `go-common-libs`,
  `backupstore`, `types`) at pseudo-versions of specific commits. They move together
  with SPDK changes, so a bump can require matching changes here.
- Dependency bumps are normally made by Renovate or the `Update Go Module` workflow,
  and are not part of feature/fix PRs. To do one by hand:

  ```bash
  go get <module>@<version-or-commit>
  go mod tidy
  go mod vendor
  ```

  Use the PR title `chore(vendor): update dependencies` and keep the PR limited to
  the dependency update (see `.github/agents/go-module-update.agent.md`).
- The `version` file holds the development version of the repository.

## Commits and pull requests

- Base branch is `master`. Release branches are `v*`. Backports follow the Longhorn
  release process and are linked to their issues by the `Link-Backport-PR-Issue`
  workflow. Do not open backport PRs unless asked.
- Commit messages and PR titles follow Conventional Commits, checked by CI.
  Allowed types: `feat`, `fix`, `docs`, `style`, `refactor`, `perf`, `test`,
  `chore`, `vendor`, `build`, `ci`, `revert`, `BREAKING`. Example:
  `fix: remove inaccessible NVMe/TCP path after promotion`
- Reference the issue in the commit body as `longhorn/longhorn-1234`. Do not
  write `longhorn/longhorn#1234`, `#1234`, or an issue or PR URL in a commit
  message: GitHub adds an entry to the timeline of the issue or PR for each
  push or rebase of the commit. The PR description keeps the `#` form.
- Sign off commits (`git commit -s`), following the Longhorn convention.
- Commits generated by a coding agent must end with a `Co-authored-by:` trailer
  naming the agent and model, with the vendor's noreply email. Example:

  ```text
  Co-authored-by: Claude Opus 5.5 <noreply@anthropic.com>
  ```

  Keep the human author's `Signed-off-by:` line.
- Use the PR template. In "Which issue(s) this PR fixes", write
  `Issue #<number>` or `Issue longhorn/longhorn#<number>`. **Do not** use
  `Fixes`/`Closes` keywords, because they would auto-close the issue before QA.
- Merging requires the CI build and at least two approving reviews including a
  maintainer (Mergify). Keep the PR description honest about scope, risk and how it
  was tested, and say which tests need privileged Docker and were or were not run.

## Code review

Act as an expert reviewer for distributed systems, storage, and SPDK-based data
planes written in Go.

### Workflow

Follow this order strictly. Do not start line-by-line diff review before steps 1-4
are done.

1. Read the PR title and description.
2. Extract linked issue references (`Issue #1234`, `Issue longhorn/longhorn#1234`,
   an issue URL, `fixes/closes/resolves/refs`).
3. Read the linked issue(s) and confirm the problem statement, expected behavior
   and constraints.
4. Read the files modified in the diff and their direct callers/callees to learn
   the existing patterns, especially the lock contracts in their comments.
5. Validate the implementation against the issue intent.
6. Perform the detailed code review and testing assessment.

### Source of truth and missing context

- The linked issue is the source of truth for intent.
- No issue linked: report `Missing issue reference`.
- Issue unavailable: report `Issue context unavailable`, perform a partial review
  limited to code correctness, and do not assess issue alignment.
- When context is missing, do not invent assumptions. Ask for it and limit the
  findings accordingly.

### What to check

Prioritize correctness, safety, stability and maintainability over style. Check
consistency with the existing server/instance/backend patterns and flag scope
expansion or refactors unrelated to the issue. Most important first:

- **Data safety:** anything that can delete or detach an lvstore, lvol, snapshot or
  bdev that still holds data. Check every new call to a delete RPC and confirm it
  runs only when `cleanupRequired` semantics allow it. Check snapshot, rebuild,
  expansion and restore flows for I/O that is not suspended when it must be.
- **Concurrency and lifecycle:** lock order violations (see
  [Locking and lifecycle rules](#locking-and-lifecycle-rules)), a lock held across
  a slow RPC, a send on `UpdateCh` under a lock, goroutines without `ctx`/`stopCh`,
  double close of channels, missing `sync.Once`.
- **Unintended behavior change:** compare old and new code for return values, error
  semantics, gRPC codes, instance state transitions and API output, especially in
  refactors. Say explicitly whether behavior is preserved.
- **Retry and idempotency:** create/delete/start/stop and replica add/rebuild must
  tolerate being re-run after a partial failure or a process restart. Cleanup on
  failure paths must not remove objects that another operation owns.
- **State consistency:** the in-memory state and the live SPDK state must not drift.
  Stale snapshots of state taken before an unlock must not be written back after
  the lock is retaken without re-validation.
- **Error handling:** no dropped errors, actionable context, correct gRPC code,
  correct retryable vs terminal handling.
- **Resource use:** unbounded loops, retries or maps, leaked gRPC clients,
  unreleased ports from the port allocator, anything that grows with uptime.
- **Compatibility:** changes in names, NQNs, lvol naming, metadata or persisted
  EngineFrontend records that would break volumes created by an earlier version.
- **Scope:** flag refactors unrelated to the issue.
- **Tests:** the fix has a test that would fail without it; edge cases, error paths
  and the failure-path cleanup are covered.

### Output format

Return the review in this order:

1. **Context Check**
2. **Issue Alignment**, one of:
   - `Fully aligned`: the implementation matches the linked issue intent and constraints.
   - `Partially aligned`: it addresses part of the intent but leaves meaningful gaps.
   - `Not aligned`: it does not solve the issue or conflicts with its intent.
   - `Unable to verify`: issue context is missing or unavailable.
3. **Key Findings**, ordered by severity:
   - Critical: data loss risk, deadlock or race conditions, correctness bugs.
   - Major: regression risk, missing error handling, unsafe state transitions.
   - Minor: maintainability issues, inconsistent patterns, suboptimal logic.
   - Informational: style and naming, reported last and briefly.
4. **Architectural and Logic Assessment**
5. **Testing Status**

Example:

```text
1. Context Check
The PR description references Issue longhorn/longhorn#4567 (replica rebuild stalls
when the frontend is suspended). The PR changes engine.go and replica.go.

2. Issue Alignment
Partially aligned: the stall in the suspend path is fixed, but the rebuild
cancellation case described in the issue is not handled.

3. Key Findings
- Critical: engine.go:1210-1245 - ReplicaAdd now takes the Engine lock before the
  frontend suspend callback runs. An EngineFrontend snapshot holds the frontend lock
  and calls into the Engine, so the two orders can deadlock.
- Major: replica.go:2310 - On shallow copy failure the error is logged and nil is
  returned, so the destination stays in WO and is never retried.
- Minor: replica.go:2350 - Log message repeats the replica name already set by
  the logger fields.

4. Architectural and Logic Assessment
- Keeps the Backend abstraction and does not add layout-specific logic to Engine.
- The three-phase lock pattern of replica add is preserved except for the point above.

5. Testing Status
- A unit test with MockReplicaAdder covers the new error path.
- Missing: a test that exercises suspend and snapshot concurrently with -race.
```

### Behavioral constraints

- Begin findings with the most severe issue found, not with style or lint feedback.
- Justify each correctness or safety assessment with a specific reason tied to the
  code or the linked issue.
- Claim issue resolution only after citing the issue requirement and the code that
  satisfies it.
- Do not report issues that `gofmt`, `go vet` or `golangci-lint` already catch.
- Do not claim that a test passed unless it was run. State which tests could not be
  run (for example, those that need privileged Docker and hugepages).

## Security

- Never commit secrets, tokens, TLS keys, kubeconfigs or backup target credentials.
- Do not log secret values (backup target credentials, TLS material). Log names, not
  contents.
- The gRPC service can be served with TLS (`NewServiceClientFactory` takes a
  `*tls.Config`). Do not add code paths that dial peers without the configured
  factory, or that disable certificate verification.
- Report vulnerabilities through the Longhorn security policy
  (<https://github.com/longhorn/longhorn/security>), not in public issues or PRs.
