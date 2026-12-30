# Work plan — moved out of CLAUDE.md

Kept here whole, newest notes as they were. Write new intentions here.

Previous: **`1.37.0`** — A start after a kill no longer walks the data file
(#176, P0): every durable redb commit is a quick-repair commit (owner's
decision: a torn commit on a device that loses fsync'd writes is a
restore or re-add, not a rollback). The data file is kept small in the
background (#177): a throttled rewrite into a fresh file, switched to
online (`RedbEngine::rewrite`, `space::spawn_rewrite`, `--defrag-*`), and
`--snapshot-interval-secs`.

Previous: **`1.36.1`** — A start answers its startup probe while it repairs the
data file (#176): the metrics listener is bound first; `/livez` ok while
the start makes progress, 503 after 120 s without (`startup.rs`).

Previous: **`1.36.0`** — MoveLeader (#57): the leader holds proposals, waits for the
target's log, then `TransferLeader` (a third vendored openraft patch:
the old vote's lease waived, the target elects); `leader_transfer.rs`.

Previous: **`1.35.3`** — Peer connections time out and notice a dead peer (#168):
the whole dial and an unanswered HTTP/2 ping give up after 1 s +
`--election-timeout` (`DialOptions`, `dial_peer_with`).

Previous: **`1.35.2`** — `--replication-timeout` (#167): the AppendEntries timeout is
no longer the heartbeat (default: the election timeout; a second vendored
openraft patch), so a follower whose fsync outlasts 250 ms catches up.

Previous: **`1.35.1`** — The live-bytes walk (`dbSizeInUse`) runs on a blocking
thread and no sooner than 200x its last duration, one at a time (#166).

Previous: **`1.35.0`** — A start logs each phase's duration (#165): `startup phase`
lines (target `fastetcd::startup`) from `data_file_open` to `listening`,
a summary, and `raft_ready` when a leader is known (`startup.rs`).

Previous: **`1.34.4`** — An empty WAL opens on a preallocated segment 0 (#164): a
member's first start no longer writes and syncs 16 MiB of zeros before
the log opens; the log moves to the zero-filled spare once it is ready.

Previous: **`1.34.3`** — The upgrade safety backup is skipped, with a warning,
when the copy would take its filesystem past `--space-high-water-percent`
(#163): a large data file no longer fills the 1 GiB data volume at start.

Previous: **`1.34.2`** — Lease deadlines on the monotonic clock, as etcd's lessor
(#162): an NTP step on an RTC-less node no longer expires every lease
at once or keeps dead ones alive (`lessor.rs`, `lease_applied_at`).

Previous: **`1.34.1`** — SIGTERM stops cleanly (#161): raft stopped, applied state
made durable, the data file closed, so a kubelet restart no longer
repairs redb's file and replays the WAL at start.

Previous: **`1.34.0`** — etcd's Lock and Election services (#64), gRPC and the
`/v3/lock`, `/v3/election` gateway routes: clientv3's concurrency Mutex
and Election run for the caller (`concurrency.rs`).

Previous: **`1.33.1`** — Range sorts and filters as etcd does (#154, P1): sort
order/target and min/max mod/create revision were ignored, so clientv3's
`concurrency.Mutex` and `Election` were not exclusive on fastetcd.
`range_options.rs`; `tests/clientv3_concurrency.sh`.

Previous: **`1.33.0`** — The cluster id is replicated, and random by default
(#38): the leader proposes its id (`ClusterId` entry, once every member
is 1.33+); members adopt the cluster's, except an explicit contradicting
`--cluster-id`, which refuses to start.

Previous: **`1.32.3`** — Raft snapshots are built and installed a record at a
time (#62): no decoded copy of the database in RAM on either end (one
streamed, still atomic engine commit on install); same format. ~480 MiB
of data: learner install peak 680 → 85 MiB.

Previous: **`1.32.2`** — The unused `wal` and `iouring` storage engines and the
`tokio-uring` dependency are gone (#55); redb is the only engine. No
server change. Docs: Downgrade stays Unimplemented (#57), 2PC cost on a
real disk (#67), a lone write after idle (#102).

Previous: **`1.32.1`** — Reads wait for no write in progress (#145): a Range,
`/readyz`'s reads and the leader's Txn precheck no longer take the MVCC
write-state lock (a commit publishes its revision with its index; a
reader pairs a snapshot with it, compaction refuses old reads before
deleting), and a write-behind flush no longer holds every snapshot off
through redb's commit. 1000 put clients + compaction: `/readyz` p99
42–262 → 3.6–17 ms (`tests/readyz_latency.sh`).

Previous: **`1.32.0`** — The leader replicates while its own WAL fsync runs (#97):
vendored openraft 0.9.24 with one patch (`vendor/openraft/FASTETCD.md`);
a lone write on 3 members costs ~one fsync (200 ms fsyncs: ~230 vs
~435 ms); the state machine applies only what the local log holds
durably; a leader fsync over a heartbeat interval still holds
replication, so a stalled leader is replaced as before.

Previous: **`1.31.0`** — Writes at etcd's rate (#142): a batch's puts, deletes and
txns that cannot be refused half-way apply up to 256 per commit
(`MvccStore::apply_many`), and a key's index is written once per commit,
not per put (a hot key cost O(history) per write). 1000 clients, build
VM: put ~6k → 29–32k/s (etcd 24–26k).

Previous: **`1.30.0`** — `/health`, `/livez`, `/readyz` on the metrics listener
too, plain HTTP, as etcd's `--listen-metrics-urls` (#133): probes with
no client certificate reach them while the client port is mutual TLS
(stormcos#192). `tests/metrics_health.sh`.

Previous: **`1.29.0`** — A watch created with `fragment` gets a large response in
parts, as etcd's `sendFragments` (#58): split at `--max-request-bytes`
(unset: 1.5 MiB) into whole events, `fragment: true` on all but the
last (`watch::fragments`); clientv3 joins them (`tests/clientv3_fragment.sh`).

Previous: **`1.28.0`** — `--log-level` and `--max-request-bytes` work as etcd's
(#54); unset `--max-request-bytes` keeps the 4 MiB limit (default asked
on #54).

Previous: **`1.27.2`** — Warning-free build (#78): the unused `RedbEngine` import
and a needless `mut` gone; `RUSTFLAGS="-D warnings"` check in 02-testing.

Previous: **`1.27.1`** — fastetcd-bench retries transient RPC errors and counts
them by code instead of panicking (#104); `CHURN=1 tests/read_latency.sh`.

Previous: **`1.27.0`** — A stuck WAL fdatasync or checkpoint names itself (#138):
`fastetcd_wal_fsync_inflight_seconds`, `fastetcd_checkpoint_inflight_seconds`,
and a watchdog (`spawn_stall_watchdog`, target `fastetcd::stall`) warning
every 10 s once one has run 10 s.

Previous: **`1.26.0`** — Auth tokens expire `--auth-token-ttl` (300 s) after their
last use on a member, as etcd's simple tokens (#46; `AuthMemory`).

Previous: **`1.25.1`** — `tests/rolling_upgrade.sh` (#65): real rolling upgrades
and a downgrade of three member processes. Fixed what it found: a lagging
member's auth digest taken for divergence (`AuthGate::check` re-surveys
for 3 s); the pre-version safety backup taken after the WAL migration.

Previous: **`1.25.0`** — Health routes check what etcd's do (#69,
`crates/server/src/health.rs`): /health (alarms, leader, read),
/livez (serializable read), /readyz (CORRUPT, reads, non-learner);
grpc.health.v1 follows /readyz; chart probes /livez + /readyz.

Previous: **`1.24.1`** — Write-behind back-pressure does not wait behind the
checkpoint's fsync (#93): `WriteBehind::sync` flushes under the lock,
fsyncs the data file with no lock (`KvStore::presync`), then commits
durably; back-pressure also past `MAX_LAYERS` (1024) layers.

Previous: **`1.24.0`** — etcd's `process_*` metrics (#84: RSS off the node,
`crates/server/src/process_metrics.rs`); the blade rig
(`tests/bench/blade_getlatency.py`, #89/#84).

Previous: **`1.23.1`** — Auth errors use etcd's codes and texts (#105, #127,
`crates/server/src/etcd_errors.rs`): an unknown token is
`ErrInvalidAuthToken`, no token `ErrUserEmpty`, so clientv3
re-authenticates after a member restart; denials `ErrPermissionDenied`.
`tests/clientv3_reauth.sh`.

Previous: **`1.23.0`** — Lease keep-alives renewed in the leader's RAM, as etcd's
lessor (#92): `crates/raft/src/lessor.rs` (renew after a read barrier,
promote every lease to a full TTL on a new term, effective deadline =
max(RAM, persisted)), followers forward via `ForwardWrite`, TimeToLive
from the leader (peer RPC `LeaseTimeToLive`). Only while every member
answers >= 1.23 (`fastetcd_raft::version_gate`); else through Raft.

Previous: **`1.22.0`** — A txn inside a txn runs, as in etcd (#56): nested
compares judged on the pre-txn state, ops in order at one revision
(`TxnOp::Txn`, `MvccStore::txn_ops`), precheck follows nested branches.
Proposed only once every member answers `ConfirmLeader` with >= 1.22
(`version_gate.rs`); do not add or downgrade a member below 1.22 after.

Previous: **`1.21.0`** — `fastetcd-ctl` reaches a TLS client port (#59):
etcdctl's `--cacert`/`--cert`/`--key` (`ETCDCTL_*`), required CA for
`https://`, mismatches refused; one channel, `--user`'s token on every
command. `tests/ctl_tls.sh`.

Previous: **`1.20.1`** — An abandoned snapshot transfer keeps the retained
snapshot (#45): beginning a receive no longer rolls it off (openraft
resends a timed-out InstallSnapshot and drops the duplicate, which left
a member with none); `adopt` enforces retention, ENOSPC on receive still
discards and retries.

Previous: **`1.20.0`** — Members older than 1.10 are kept from a batched log
(#77): the store marks that it has applied a batch (`mvcc_meta`
`batched`, in snapshots; `fastetcd_log_has_batched`); with it set,
MemberAdd refuses a member answering as older and MemberPromote needs a
1.10+ answer (`batch_guard.rs`), and the leader's 30 s watch logs and
counts older members (`fastetcd_members_unable_to_read_batches`).

Previous: **`1.19.0`** — `fastetcd-migrate` works on real etcd snapshots and
brings leases and auth (#60). It never could read a file etcd wrote:
bbolt-rs needs `compat` for Go's magic and refuses freelist-less files
(etcd's `NoFreelistSync`), so `crates/migrate/src/bolt.rs` reads BoltDB
itself; `etcdctl snapshot save`'s trailing sha256 is checked and cut as
etcd's restore does. Leases granted with the TTL etcd restores with;
roles, users (bcrypt hash kept: `Authenticate` verifies bcrypt) and the
auth flag through `apply_auth`. `tests/migrate_e2e.sh`: real etcd v3.5.

Previous: **`1.18.0`** — `--heartbeat-interval` / `--election-timeout` (#103):
openraft 0.9 sends a leader's heartbeats from RaftCore, which waits for
each append's fsync, so a WAL stall longer than the followers' election
timeout plus the leader lease (3–4 s by default) elects again (test: a
6 s stall on the leader); raising `--election-timeout` above the stall
keeps the leader. A WAL fsync outlasting it is logged as such.
`--snapshot-count` / `--max-in-snapshot-log-to-keep` count writes, not
log entries (#80): `snapshot_policy` triggers the snapshot and the purge
from the state machine's per-entry proposal counts.

Previous: **`1.17.1`** — Online `Defragment` works on a member taking writes
(#119): redb refuses to compact while its newest commit is non-durable
(every apply since #71), so it failed always on 1.9–1.11 and until the
next checkpoint since 1.12; it now makes one empty durable commit under
its exclusive lock first. Found by the new test container (#36:
`test/`, `/test short|medium|long`, `tests/test_container.sh`).

Previous: **`1.17.0`** — A batch takes what queued (#94, P1): `MAX_BATCH` 256 →
4096 (bytes stay 512 KiB), so 1000 waiting clients share fsyncs by the
hundreds (test: 500 per 200 ms fsync, was 222). Replication reads are
bounded to 1 MiB of entries per AppendEntries (`REPLICATION_BYTES`):
openraft 0.9.24 sent up to 300 entries in one message and gives it one
heartbeat interval, so a member far behind on large entries never
caught up. Peer port decodes up to 16 MiB.

Previous: **`1.16.1`** — Lease RPCs are authorized (#47, P1), with etcd's
release-3.5 rules over the keys attached to the lease, root exempt:
revoke and keep-alive need write on each, time-to-live with keys and
lease-leases read, a put (or txn put) naming a lease write on its keys.

Previous: **`1.16.0`** — Raft snapshots carry the lease tables (#41, P1).
A member caught up by a snapshot had no record of leases granted before
it (and kept stale ones): their keys never expired there, and a revoke
left them behind on it alone. `LeaseTables` travel in a second trailer
(`FETCDTR2`) after the auth trailer and replace every lease row on
install; compatible both ways with 1.5–1.15. Members caught up before
1.16 keep wrong tables until re-added (03-deploy). Moving #19's check to
apply: #115.

Previous: **`1.15.0`** — A live snapshot can be restored (#61, P1).
`Maintenance.Snapshot` (`etcdctl snapshot save`, `fastetcd-ctl
snapshot-save`) streamed the raft snapshot body, which nothing restores.
It now streams the `--backup-dir` backup format (`backup::Dump`: every
table through the write-behind layer, one point in time, SHA-256),
encoded straight into the stream; `fastetcd restore` restores it.
`fastetcd-ctl snapshot-save` checks the checksum. Not BoltDB: etcdctl
`snapshot status/restore` still cannot read it.

Previous: **`1.14.1`** — Boolean flags take etcd-style values (#53, P1).
`--auto-defrag`/`--upgrade-backup` were clap switches: `=false` was a
parse error and the Helm chart's `--auto-defrag=true` stopped every pod.
Now every server bool flag takes `--flag`, `--flag=true|false|1|0` and
`--flag false`; env vars take true/false/1/0/yes/no/on/off.
`tests/chart_args.sh` renders the chart and starts the rendered command.

Previous: **`1.14.0`** — A request that cannot apply no longer stops every
member (#49, P0). A put with `ignore_value`/`ignore_lease` on a missing
key, `Compact` out of range, a keep-alive of a missing lease, a grant of
TTL <= 0 and a Txn `Range` at a compacted/future revision failed inside
raft apply, which openraft turns into a storage error that stops
RaftCore on every member (and again on replay); since #75 one bad
proposal took its whole batch with it. Now a `Refusal`
(`MvccError::Refused`, raised before anything is written) answered as
`FastetcdLogResponse::Refused`; the state machine keeps applying. The
leader also refuses them before proposing (`precheck.rs`). Clients get
etcd's codes and texts (plain Range errors too); a keep-alive of a
missing lease answers TTL 0; a grant of TTL <= 0 gets 2 s. A member
older than 1.14 still stops on such an entry (03-deploy).

Previous: **`1.13.0`** — Group commit on a slow disk (#95). openraft 0.9.24's
RaftCore appends one entry at a time and awaits its fsync
(`append_to_log` awaits `LogFlushed`), so writes are grouped only by
the proposer's batches: one batch in RaftCore at a time (was three),
the next formed when it is answered. Checkpoints are paced (the next
waits 4x the last one's duration), so on a slow disk they no longer
run back to back ahead of every WAL fsync. Metrics
`fastetcd_wal_{entries,proposals}_synced_total`,
`fastetcd_checkpoint_pace_seconds`. benchslow (fsync p50 ~35 ms), 1
member: 30 writes/s offered, avg 562 → 100–135 ms (etcd 121); 20
clients 26 → 133–186/s (etcd 89); 3 members: lone p50 248 → 136 ms
(etcd 42, #97).

Previous: **`1.12.0`** — Streaming writes (#85). The raft log is a sequential WAL
in `<data-dir>/wal/` (`crates/storage/src/raft_wal.rs`: checksummed
records in segments zero-filled in the background; torn tail cut at
open), behind `WalLogStore` (`crates/raft/src/wal_log_store.rs`): a
writer thread group-commits appends with one fdatasync and reports
`LogFlushed` after it. Applies go into a write-behind layer in front of
redb (`crates/storage/src/write_behind.rs`): RAM layers merged into
every read, written into redb by the checkpointer every 100 ms /
10000 entries and then committed durably, so no apply waits on redb's
fsync. WAL segments go only once a checkpoint covers them. First start
moves the log out of redb (one-way). 1 member on dev: writes ~2.5x,
linearizable p99 50 → 0.6 ms. Flags `--wal-*`, `--write-behind-bytes`.

Previous: **`1.11.0`** — A GET of a hot key reads nothing from disk (#82). Every
key's index is resident in RAM, as etcd's treeIndex (loaded from
`mvcc_idx` at open, changed only after the engine commit under the
write-state lock), and the latest record of recently used keys sits in
a sharded LRU bounded by `--value-cache-bytes` (default min(128 MiB, 5%
of memory)); an entry answers only at the exact revision the index
names. `crates/storage/src/mvcc/cache.rs`. `--engine-cache-bytes` sets
redb's page cache (256 MiB). Snapshot install goes through
`MvccStore::install_tables`. The leader's lease precheck no longer holds
the write lock. Docs: `docs/03-deploy.md` § Memory.

Previous: **`1.10.0`** — Multi-member reads off RaftCore, and group commit (#75).
A leader with other voters confirms leadership itself (peer RPC
`ConfirmLeader`, answered from each member's last saved vote term; a
quorum per joint config; shared rounds) instead of openraft's
`ensure_linearizable`. The read index is the first index of the
leader's term (writes are acknowledged only after the leader applies
them), so reads do not wait for the apply pipeline. Proposals go through
`crates/raft/src/proposer.rs`: what queues while up to three writes are
in flight goes as one `FastetcdLogEntry::Batch` (one fsync), once every
member answers `ConfirmLeader`; a batch's apply records `(index, done)`
so a crash mid-batch replays exactly what was lost. 3 members: writes
~2x, linearizable p50 32 → 0.7 ms. Mixed versions: do not add a member
older than 1.10 or downgrade below it once batched (03-deploy).

Previous: **`1.9.0`** — A linearizable Range no longer queues behind writes
(#71, P0; rustkube#177). openraft 0.9's RaftCore handles one client
write at a time and awaits its log fsync, and `ensure_linearizable` is
a message in that queue: 150 ms–7 s per read under load. A sole-voter
leader now serves its read index from the log store and waits on the
state machine's applied watch (`crates/raft/src/read_index.rs`); applies
and the committed index commit without an fsync (the durable log
replays them after a crash), so a write costs one fsync, not three.
`fastetcd-bench --mode read-under-load`, `tests/read_latency.sh`.
Multi-member reads and group commit: #75.

Previous: **`1.8.0`** — etcd's v3 JSON gateway on the client port (#28):
`POST /v3/...` for every KV, Lease, Watch, Cluster, Maintenance and Auth
method at etcd v3.6's routes, with its JSON (serde from `pbjson-build`,
proto names, int64 as strings, base64 bytes, enums by name) and
grpc-gateway's errors. `crates/server/src/gateway.rs` runs each call
through `AuthInterceptor` and the gRPC service code; the token comes
from `Authorization` (gRPC now accepts `authorization` metadata too).
`--enable-grpc-gateway` (default on). Docs: `docs/03-deploy.md`.

Previous: **`1.7.1`** — Build fix: `Cargo.lock` records `fastetcd-server`'s `http-body` dependency, which v1.7.0 added without a lock update, so `cargo build --locked` fails on v1.7.0 (#52). No code change.

Previous: **`1.7.0`** — `/metrics` shows traffic (#29), with etcd's names:
`grpc_server_started_total`/`grpc_server_handled_total` by method and
code (axum middleware on the client port, `crates/server/src/traffic.rs`),
`etcd_debugging_mvcc_{put,delete,range,txn}_total` (counted in
`MvccStore`), watch stream/watcher/slow-watcher gauges, raft committed/
applied indexes and pending proposals, `etcd_server_is_leader`,
`etcd_server_id`, `fastetcd_engine_info`. Watch tasks now end when the
client goes away. Reference: `docs/03-deploy.md` § Metrics.

Previous: **`1.6.1`** — A Range's header revision is the revision its contents
were read at (#50, P0). It was read after the range, so a concurrent
commit made a Kubernetes LIST + WATCH skip that write for good
(rustkube#146). `MvccStore::range_with_revision` returns the read's
revision (engine snapshot taken under the write-state lock), and
`ForwardRead` replies carry the leader's read revision after the result
(older followers ignore it; from an older leader the follower falls
back to its own revision and warns once).

Previous: **`1.6.0`** — Under `--client-cert-auth`, a client certificate's Common
Name is its etcd user (#20), as in etcd: no token → the verified leaf's
CN (`authz::identify`, used by the interceptor and the Auth service); a
token wins; an invalid token is refused, not replaced. Roles now scope
mTLS clients (one user per ClusterMesh cluster). New dep `x509-parser`.

Previous: **`1.5.2`** — A `Put` naming a lease that does not exist is refused
(#19) with etcd's `etcdserver: requested lease not found`. Checked on
the leader just before proposing (`crates/raft/src/precheck.rs`), not at
apply as etcd does, so members cannot diverge while snapshots lack the
lease tables (#41). Found alongside: #49 (P0), an `ignore_value` put on a
missing key fails inside apply and stops every member.

Previous: **`1.5.1`** — Admin RPCs are root-only while auth is on (#31). Any
logged-in user could grant itself root, disable auth, stream a snapshot
or change membership. Rules from etcd's release-3.5 source, not the
issue's list: all Auth changes plus `AuthStatus`/`UserList`/`RoleList`
(self `UserGet` and held-role `RoleGet` allowed, own password change
still root); Maintenance `Snapshot`/`Defragment`/`Hash`/`HashKV`/
`MoveLeader`/`Downgrade`/`Alarm` change; member add/remove/update/
promote. `Compact`, `Status`, `Alarm` list, `MemberList` stay open.
Remaining auth gap: lease RPCs (#47).

Previous: **`1.5.0`** — Auth state is replicated through Raft (#32). Auth changes
used to commit to the serving member only and tokens were per member, so
RBAC held on some members and not others. Now every change and every
`Authenticate` token is a log entry each member validates and applies
(`FastetcdLogEntry::Auth`, `MvccStore::apply_auth`), snapshots carry the
auth tables in a compatible trailer, and a gate (`crates/server/src/
auth_sync.rs`, peer `AuthSync` RPC) refuses auth changes while any member
is older or unreachable, or while members hold different tables (kept
from 1.4.x). The operator converges those with `fastetcd-ctl auth
members` / `auth adopt <member>` (owner's decision: compare, refuse if
they differ, never pick automatically). Docs: `docs/03-deploy.md` § Auth
on a multi-member cluster. Remaining auth gap: #31.

Previous: **`1.4.2`** — `Watch` is authorized (#33). A watch create had no
permission check, so with auth enabled any authenticated user could
watch any key or range (history and `prev_kv` included) and read what
RBAC denies to `Range`. Each create now needs read on `[key, range_end)`;
a denied create gets etcd's answer (`created` + `canceled`, `watch_id`
-1, `etcdserver: permission denied`) and the stream stays usable.
Checked at create only, as in etcd. Auth gaps left: #31, #32.

Previous: **`1.4.1`** — Peer TLS is honoured, with its own identity and trust root
(#23). The `--peer-*` TLS flags were parsed and discarded: the peer port
served the client identity whenever `--cert-file` was set, and members
dialled each other in plaintext, so a TLS multi-member cluster could not
form. Now (`crates/server/src/tls.rs`) the peer port takes its identity
and CA only from `--peer-*`, members dial each other over mutual TLS
against `--peer-trusted-ca-file`, `--peer-client-cert-auth` refuses any
caller without a peer-CA cert (a client-CA cert included), and every
peer URL's scheme must match (`https://` with peer TLS), or startup
fails naming the flag. Behaviour change: `--cert-file` alone no longer
puts TLS on the peer port. Also hardened the multi-node test harnesses
against a loaded build box (#44).

Previous: **`1.4.0`** — Survive a corrupt data file (#37). After a power cut on a
device that lost fsync'd writes, redb refused to open the store and the
node crash-looped with nothing to recover from. Now: periodic checksummed
backups to `--backup-dir` (off unless set; belongs on a separate volume),
and a lone member whose file is corrupt restores the newest backup that
verifies, keeps the corrupt file, and raises a CORRUPT alarm until
disarmed. A multi-member node refuses (its raft vote was in the file)
and prints the member remove / re-add remedy. redb 2.6.3 sometimes
*panics* on a damaged file instead of erroring; that panic is caught
and treated as corruption. redb two-phase commit is deliberately off
(it makes repair unable to roll back a torn commit). Docs:
`docs/05-backup-and-recovery.md`. Also: a `Range` in a `Txn` sees the
txn's own earlier writes (#35).

Previous: **`1.3.0`** — A deployment-distinct, stable `cluster_id` (#17). The
id in every `ResponseHeader` was `--cluster-id`, undocumented and
defaulting to `1` for every deployment, so a client pinning it could
not tell a mis-pointed endpoint from the right one. Now
(`crates/server/src/cluster_id.rs`) it is chosen on a store's first
start and persisted in a node-local `node_meta` table (not carried by
raft snapshots): explicit `--cluster-id` (0 rejected), else FNV-1a-64
of `--initial-cluster-token` masked to 63 bits and never 0, else `1`
with a startup warning. Later starts use the persisted id. A store
older than this keeps `1` unless `--cluster-id` is given, so an upgrade
never changes the id clients see. Members still choose independently;
replicating it (etcd-style, distinct by default) is #38. Also fixed a
port race in the multinode test harness (#40).

Previous: **`1.2.4`** — Raft snapshots move through files, not RAM (#30).
`SnapshotData` was `Cursor<Vec<u8>>`, so a lagging follower cost the
leader a full database copy of RAM per transfer and the follower up to
~3x. It is now `SnapshotFile` (`crates/raft/src/snapshot_data.rs`): a
retained `.snap` opened read-only (send), a temp file chunks are
received into (renamed into place on install, deleted on drop), or an
in-memory fallback used only when the disk cannot hold it. Build
serializes straight into the file. Install decodes from the file. The
on-disk and wire formats are unchanged. Chunk I/O is synchronous on
purpose: `tokio::fs::File` reports a failed write on a *later* call,
which would make the ENOSPC fallback lose a chunk. Also fixed along the
way: `get_current_snapshot` returned `None` after a failed persist,
but openraft had already purged the log against that snapshot, and its
replication turns `None` into a storage error. A node with applied
state now always serves a snapshot, rebuilt on demand. Still in RAM
during build and install: the decoded tables (needs a record-streamed
format, a separate change).

Previous: **`1.2.3`** — Txn response ops have the variant of their request op
(#18). The kind of each `ResponseOp` used to be guessed from the
result's shape (`n == 1` → Put), so a `DeleteRange` that removed one
key came back as a `ResponsePut`. The handler now builds the response
by pairing each op in the branch that ran with its result, by position.
No storage or raft wire change. Found alongside it: #35, a `Range`
inside a txn doesn't see that txn's own earlier writes.

Previous: **`1.2.2`** — `Txn` is authorized (#22). With auth enabled, `Txn` had
no permission check at all, so any authenticated user could read or
write any key by wrapping the operation in a transaction. A txn now
needs read on every compare target, plus the permission of every op in
*both* branches (nested txns included), checked all-or-nothing against
one snapshot of the auth tables before anything is proposed (etcd's
`checkTxnReqsPermission`). `prev_kv` on `Put`/`DeleteRange` now also
needs read, as in etcd. Tests: `crates/server/tests/authz_txn.rs`.
Auth is still **not** a security boundary. Three gaps found while doing
this are filed as P1: #31 (admin RPCs don't require root, so any user
can grant itself root or `AuthDisable`), #32 (auth state is written
locally, not through Raft), #33 (Watch is unauthorized).

Previous: **`1.2.1`** — Watch never silently skips a revision (#16). A watch
stream that fell behind the 1024-batch event broadcast logged `Lagged`
and kept going, dropping events with no error, so consumer caches
(Cilium/flowsdn-style) drifted forever. Each watcher now has a
`next_rev` cursor; on lag, or on a gap in batch revisions (a follower
installing a raft snapshot emits no events), it is caught up from MVCC
history, or cancelled with `compact_revision` if that history is gone.
The cursor also fixed create-time replay racing live delivery.
Regression test `crates/server/tests/watch_lag.rs` forces real lag.

Previous: **`1.2.0`** — Volume sizing you can provision against. "How big should the
volume be?" had no answer, and getting it wrong deadlocks the store
(#14). `fastetcd sizing --nodes N [--pods-per-node P]` turns a cluster
shape into a number *and shows its arithmetic*, so the estimate can be
argued with. The ladder at 30 pods/node: 512 MiB for 1-10 nodes, 1 GiB
at 100, 2 GiB at 500, 4 GiB at 1000, 16 GiB at 5000.

The headline is that the volume runs roughly **10x the live data** — a
100-node cluster stores 63 MiB of Kubernetes objects and wants 1 GiB —
and that this is not waste. In order of size the multipliers are: MVCC
history between compactions (+30%), the engine's copy-on-write overhead
(x1.6), a raft snapshot (*a full copy of the database*, the term people
forget), the raft log, and up to `--upgrade-backup-retain` safety
backups at a full copy each. Sizing for the 63 MiB is how a volume
fills.

Two facts the model makes visible: clusters below ~50 nodes all land in
the same bucket, because fixed cluster overhead (CRDs, RBAC, API
priority-and-fairness config — none of it proportional to nodes)
dominates until the pod term takes over around 100 nodes; and pod
*density*, not node count, drives the variable part.

`--expected-nodes N` runs the same check against the real volume at
startup and logs the shortfall while the store is still empty and the
answer is actionable — warning, not refusing, because a control plane
that will not boot is worse than one that needs attention later. It also
enables auto-compaction if it was left off, scaled to hold a roughly
constant ~16-minute window at any cluster size.

Filed #15 off the back of this (streaming snapshots out of a pinned
engine read transaction to drop the on-disk copy). **Declined
2026-09-24**: priority for this component is safety first, performance
next, disk savings last. A pinned read transaction makes a healthy
leader's compaction and defragment wait on a lagging follower, and the
saving is ~14% of the minimum volume (~80 MiB at 100 nodes), not the
~40% first estimated. The on-disk snapshot stays. The performance half —
stop buffering the whole snapshot in RAM on both ends of a transfer by
moving it through files — is #30 (to be implemented by stormcentral).

Previous: **`1.1.0`** — Bounded on-disk footprint (#14). A fixed-size data volume
must stay bounded and must never wedge the store. On the reported
node a 64 MB volume filled after ~a day of ordinary control-plane
traffic and then deadlocked in both directions: the snapshot write
failed with ENOSPC, openraft surfaced that storage error on the
linearizable read barrier *and* on every proposal, so even deleting
keys to make room was refused — every process healthy, cluster down.
Four changes:

- **Snapshots are a retained set with roll-off.** They used to be one
  file overwritten in place, which still needed room for two copies
  during the write. `--max-snapshots` (default 1) is now enforced
  oldest-first *before* the new snapshot is written, so a write never
  needs room for `retain + 1`. Temp files and half-written pairs are
  reclaimed on startup; the pre-1.1 `current.snap` layout migrates in
  place. An ENOSPC on the write discards every retained snapshot and
  retries — openraft rebuilds one, and a node with no snapshot beats a
  node that cannot write one.
- **Occupancy is measured against the device, not a quota.** The
  monitor samples the data file, the retained snapshots and the
  filesystem's real free space (`statvfs`); effective capacity is the
  smaller of `--quota-backend-bytes` and what the volume can actually
  hold. A 2 GiB quota on a 64 MB volume is a fiction, and it was that
  fiction that let every threshold report healthy right up to ENOSPC.
- **Reclaim at a high-water mark** (80%): compact MVCC history to
  `--space-reclaim-retention` (even with auto-compaction off), trigger
  a raft snapshot so the log can be purged, then defragment — the only
  step that actually returns pages to the filesystem, since a
  copy-on-write B-tree never shrinks its file on its own.
- **NOSPACE alarm at 95%, raised while the store still works.** Writes
  (`Put`, a `Txn` containing a put, `LeaseGrant`) are refused with
  `ResourceExhausted` / `etcdserver: mvcc: database space exceeded`;
  reads, deletes, compaction and defragment are deliberately not gated,
  because refusing those is what makes a full volume unrecoverable.
  Clears itself below 70% or via `etcdctl alarm disarm`.

Also: `Maintenance.Alarm`/`Status` report real alarms, `dbSizeInUse`
and `dbSizeQuota`; seven occupancy metrics on `/metrics`; offline
`fastetcd defrag` (no quorum, no read barrier, no snapshot write —
works on an already-full volume); `fastetcd-ctl status/defrag/compact/
alarm`; `docs/04-disk-space.md`. Changelog backfilled for 0.8.2–1.0.7,
which had drifted.

An end-to-end test on a real bounded volume found three defects the unit
tests had missed: `usage()` reported the key/value payload rather than
the pages holding it (advertising 22 MB recoverable where a defragment
freed zero); an online defragment failed outright on any loaded node,
because redb refuses to compact while a read transaction is live and a
snapshot holds one for as long as its caller does; and `Status` could
report more bytes in use than the file contained.

Previous: **`1.0.7`** — Tooling release: ships `fastetcd-bench`, a small concurrent
gRPC load generator (put / linearizable-get / serializable-get,
throughput + latency percentiles), now bundled in the release tarball
(work-plan #14). No server/behavior change from 1.0.6. Reference numbers
on 8-core/15G/SSD, single node, 256B values: put ~5.2k ops/s (p50 11ms,
fsync-bound), linearizable get ~61k ops/s (p50 0.9ms), serializable get
~57k ops/s; RSS flat at ~274 MB. Follower serializable reads ~64k ops/s.

Previous: **`1.0.6`** — Bounded memory + log-size management (#13, the sustaining
half). Four changes so a node's memory and raft log stay bounded 24/7
regardless of data size, and snapshot+purge keeps up instead of
stalling:
- **Snapshots live on disk, not RAM.** The state machine used to hold
  the entire serialized database as a `Vec` in `current_snapshot` (why
  an idle node sat at gigabytes) and lost it on restart (why purge
  stalled). Now the body is written to `<data-dir>/snapshots/current.snap`
  and only the small `SnapshotMeta` is kept in memory; it's reloaded on
  restart so openraft can purge the log immediately.
- **Bounded log purge.** `purge`/`truncate` used a range read that loaded
  the whole purged prefix (key+value) into RAM — a large part of the
  2.1 GB. They now use a `delete_range` (keys only).
- **Auto-compaction** (opt-in, `--auto-compaction-retention <revs>`,
  revision mode): a leader-side ticker proposes `Compact` through Raft
  to bound MVCC history, and therefore snapshot cost. Off by default —
  under Kubernetes the apiserver drives compaction itself.
- **Tunable snapshot policy**: `--snapshot-count` (default 5000) and
  `--max-in-snapshot-log-to-keep` (default 1000) now configure openraft's
  snapshot/purge, matching etcd's `--snapshot-count`.

Previous: **`1.0.5`** — Startup no longer loads the whole raft log into RAM (#13,
the acute half). On the g8 3-master cluster every member hung right
after the "starting" line — the peer port (:2380) never opened, so no
election, no quorum, control plane down. Cause: `get_log_state` (called
by openraft on every startup) did `range(Unbounded, Unbounded)` over
`raft_log`, materializing all ~93k un-purged entries (2.1 GB) just to
read the last one. Added `Snapshot::last` (an O(log n) reverse B-tree
lookup in redb; a slow default for other engines) and used it in
`get_log_state`. Also gated + windowed the #11 membership-recovery log
scan so a healthy cluster never scans the log on startup and a legacy
recovery scan is bounded to the last 20k entries. Startup is now bounded
regardless of log size. NOTE: this fixes *restart*; it does not stop the
log from growing — that's the snapshot/purge work below (still needed
for 24/7 operation, since fastetcd's whole-DB in-RAM snapshot build
stalls at scale, which is why the log reached 93k).

Previous: **`1.0.4`** — Startup-robustness fix. In v1.0.3 the automatic
pre-version safety backup was fatal: `backup_before_version(...).await?`
meant that if the backup copy failed — no disk space for a second copy
of a large db, an unwritable/misowned `backups/` dir — fastetcd exited
and systemd crash-looped it, so a *failed safety net* could take a
control-plane node down (the opposite of its purpose). The backup is now
best-effort: on failure it logs an error with the remedy (free space /
fix permissions / `FASTETCD_UPGRADE_BACKUP=false`) and the node starts
anyway. Nothing else about the backup changed.

Previous: **`1.0.3`** — Data-directory safety toolkit, so an upgrade can never
be a one-way door. (1) **Automatic pre-version backup**: the fastetcd
version that last opened a data dir is recorded in `mvcc_meta`; on
startup, if the running binary is a different version and there is data,
a full copy of `fastetcd.redb` is written to `<data-dir>/backups/`
*before* any recovery/conversion writes (on by default;
`--upgrade-backup`/`--upgrade-backup-dir`). (2) New offline
subcommands (server must be stopped; each opens the redb file
exclusively and refuses if it's locked): `fastetcd backup --out <path>`
(consistent single-file copy), `fastetcd restore <backup> [--force]`
(refuses to overwrite a newer dir without `--force`, keeps the
pre-restore file as `fastetcd.redb.replaced-*`), and `fastetcd fsck
[--repair]` (checks structural integrity, `format_version`, raft
membership / `last_applied`, and MVCC counter sanity; `--repair` reuses
the #11 recovery path — deep MVCC key-index damage is reported, not
auto-fixed, so restore from a backup). The #9/#11 recovery logic is now
shared between server startup and `fsck --repair`. Restoring a backup
onto a *new* node identity needs `--force-new-cluster` on first start,
as with etcd.

Previous: **`1.0.2`** — Makes the #11 upgrade a faithful in-place conversion. The
v1.0.1 recovery rebuilt the voter set from `--initial-cluster`, which is
only a guess if the live membership had diverged from bootstrap. v1.0.2
first recovers the *actual* membership from the retained raft log (scans
for the newest `Membership` entry — the true voter set as of the last
on-disk membership change), and falls back to `--initial-cluster` only
when the log has been purged clean of it. The startup log states which
source was used. Standing rule going forward: any on-disk-incompatible
change ships an automatic in-place upgrade; never tell an operator to
wipe/rebuild.

Previous: **`1.0.1`** — Critical upgrade fix (#11). A rolling upgrade of a
long-running cluster from v0.8.2 → v1.0.0 could strand it: every member
came up with an empty voter set and never elected a leader (MVCC data
survived; only membership/leadership was lost). Root cause was the #9
recovery path: v0.8.2 never persisted raft membership, so once its log
had been purged the membership entry (at the head of the log) was gone
from everywhere, and `recover_applied_floor` adopted the purge floor as
`last_applied` — telling openraft not to replay — without recovering
the membership. (v0.8.2 was itself already latently crash-looping on
any restart-after-purge, the #9 bug; the upgrade just forced the
restart.) Fix: detect the pre-v1.0.1 on-disk format (no `format_version`
marker in `mvcc_meta`) and, when the restored membership is empty but
data is present, rebuild the voter set from `--initial-cluster` and
persist it durably before Raft starts — an in-place upgrade. Added a
`--force-new-cluster` escape hatch (etcd parity) that rebuilds
single-node membership from self while preserving the redb data, for
arbitrarily stranded dirs. New `mvcc_meta` `format_version` marker
(FORMAT_VERSION = 1) suppresses re-recovery. Note: downgrading below
v1.0.1 after it (or v0.8.2 after v1.0.0) is unsafe — the old binary
crash-loops on the purged log; treat 1.0.1 as a one-way upgrade from
0.8.x.

Previous: **`1.0.0`** — First stable release. The wire-compat bar is met end to
end: unmodified etcd v3 clients (etcdctl, client-go, kubeadm) drive
KV/Watch/Lease/Cluster/Maintenance/Auth through Raft, single- and
multi-node, with linearizable reads by default. Shipped as the #10 fix
below closes the last known correctness gap surfaced by the rustkube
soak tests.

Headline fix — linearizable reads (#10). A single-client
read-modify-write loop (GET `mod_revision` → txn
`Compare::mod_revision(Equal)` + put) saw ~25% spurious CAS failures on
a cluster with no concurrent writer. Root cause: fastetcd never
implemented linearizable reads — `serve_range` ignored `serializable`
(`let _ = req.serializable;`) and always read local state, so a
follower whose state machine lags, or a leader that has silently lost
leadership, answered a default read with stale data; the client's next
GET then returned a `mod_revision` older than committed, and the
following CAS compared against it and failed. Fix: a default
(non-serializable) Range now runs a read barrier first — on the leader
`Raft::ensure_linearizable` (ReadIndex + wait-for-apply), on a follower
forward the whole Range to the leader over a new `RaftPeer.ForwardRead`
RPC. Cluster-of-one satisfies the barrier trivially, so single-node
reads stay a direct local read; `serializable=true` still opts out.
The single-machine test harness applies too fast to show the
staleness, so the regression test asserts the barrier itself: a node
that can't confirm leadership must *fail* a linearizable read rather
than serve stale local state (verified it fails without the fix).

Previous: **`0.8.3`** — Three durability/compat fixes found by the rustkube
cluster tests.

`#9` — a single node couldn't survive a reboot. `FastetcdStateMachine`
rebuilt `last_applied_log_id`/`last_membership` as `None` on *every*
open (`main.rs` called `new(mvcc)`, which had no restore path), so
openraft saw an empty state machine next to a populated MVCC store and
replayed the log from index 0. That crash-looped once a snapshot had
purged the early entries ("expected index [0, N), got [None, None)")
and, when the log happened to be intact, silently double-applied every
mutation — the second failure mode wasn't in the report. Both fields
now persist into `mvcc_meta`, staged before an entry is dispatched and
folded into that entry's own `WriteBatch`, so the mutation and the log
id describing it commit in one fsync. Note this was never log
corruption: the raft log was fine, the state machine just didn't know
where it was.

Data dirs already in the bad state have no applied position, so
startup adopts the log's `last_purged_log_id` as a floor (openraft
only purges what it has applied *and* snapshotted). **This re-applies
a bounded tail and can advance the revision past what clients
previously observed** — logged loudly at `warn`. Strictly better than
the old workaround (wiping the data dir), but not lossless.

`#8` — a rejoined member stayed at an old MVCC revision. Not a
snapshot-transfer problem: `rebuild_mvcc` replaces every MVCC table by
writing straight through the engine, but `MvccStore` caches
`current_rev`/`compact_rev`/`next_lease_id` from open. The snapshot
landed on disk while the handle served the stale counters — reads
clamp to `current_rev` (hiding every key above it, the reported "504
of 1004") and new writes allocate from `current_rev + 1`, colliding
with the snapshot's revisions. Added `MvccStore::reload_write_state`.
v0.8.2 fixed the *leader* side of this path (torn snapshot build);
this is the follower side, which is why #8 stayed open.

`#7` — `etcdctl member add/remove` against a follower returned
openraft's raw `ForwardToLeader` error. Membership changes go through
openraft's own APIs rather than the replicated log, so they can't ride
on the `ForwardWrite` RPC added for #4; added a sibling
`RaftPeer.ForwardMembership` over the same peer channel plus
`ServerState::propose_add_learner`/`propose_set_voters`.

Each regression test was confirmed to fail without its fix, not merely
pass with it.

Previous: **`0.8.2`** — Atomic snapshot build: capture the MVCC handle
and `last_applied` together under the state-machine lock, so a
concurrent apply can't produce a snapshot whose data predates its own
`last_applied_log_id`.

Previous: **`0.8.1`** — Security fix (#6): `--client-cert-auth` was never
actually enforced. The flag had no `env` binding and no entry in the
`ETCD_*`→`FASTETCD_*` compat shim, so `ETCD_CLIENT_CERT_AUTH=true`
(the documented drop-in config) was silently ignored — the flag
stayed `false`, TLS was built with no client-CA verifier, and any
client could complete the handshake and read/write anonymously on
both the gRPC port and the `/health` route. Wired the `env` binding +
compat pair (same for `peer-client-cert-auth`) and set
`client_auth_optional(false)` explicitly. Verified end to end:
certless TLS clients are now rejected at the handshake; CA-signed
clients still succeed.

Previous: **`0.8.0`** — Found and fixed the real reason releases had stalled:
GitHub Actions is disabled at the repo-settings level (confirmed off
since 2026-05-24, not a workflow bug or billing issue) — every push
and tag since then, including `v0.6.0`/`v0.7.0`, silently ran
nothing. Decision: leave Actions off; `dev.g8.lo` is now the sole
build+test path, scripted via `deploy/packaging/run-tests.sh` and
`deploy/packaging/build-release.sh` (the now-dead
`.github/workflows/ci.yml` was deleted). Published the missing
`v0.7.0` GitHub Release from `dev.g8.lo`, and verified its rpm/deb
end to end there (systemd unit, `fastetcd-ctl put`/`get` through
Raft) — noting a Fedora + SELinux `Enforcing` quirk with foreign
`dpkg` maintainer scripts that isn't a package defect.

Previous: **`0.7.0`** — Fixed a multi-node blocker (#4): client writes sent to
a non-leader now actually forward to the leader over the existing
peer channel (new `RaftPeer.ForwardWrite` RPC / `WriteForwarder` in
`crates/raft/src/network.rs`), instead of relaying openraft's
`ForwardToLeader` error straight to the client with an empty
address. `raft.initialize()` also now carries real peer-URL
`BasicNode` addresses. Added etcd-compat `GET /health` (+ `/livez`,
`/readyz`) on the client gRPC port itself via tonic 0.12's
`Routes`↔`axum::Router` interop (#5), so LB/k8s health probes work
without a second port.

Earlier: **`0.6.0`** — `ETCD_*` env var drop-in compat (falls back to etcd's
env names when `FASTETCD_*` is unset), a systemd unit
(`deploy/systemd/fastetcd.service`, autostart + unconditional
auto-restart) and rpm/deb packaging (`crates/server/Cargo.toml`
`[package.metadata.deb]` / `[package.metadata.generate-rpm]`) that
bundle all three binaries as static `x86_64-unknown-linux-musl`
builds — avoids baking in a glibc-version requirement from the
packaging host. Verified end to end on dev.g8.lo (Fedora 43):
`dnf install` / `dpkg -i` both create the `fastetcd` system user,
enable, and start the service automatically.

Older: **`0.5.0`** — Kubernetes-ready: grpc.health.v1.Health for
service-mesh probes, a Helm chart at `deploy/charts/fastetcd`,
real `fastetcd-ctl` client (put/get/del/snapshot-save), README
rewrite. Only remaining gap from the v0.1.0 era is the openraft
0.10 upgrade for real `MoveLeader`.

Version locations (keep in sync):
- `Cargo.toml` workspace `[workspace.package] version`
- `deploy/charts/fastetcd/Chart.yaml` `appVersion`
- This file (the line above)
- Tags `vX.Y.Z`

## Work plan

Tracked live in the Claude task system. Snapshot of the order:

1. Project scaffolding (done)
2. Cargo workspace + crate skeletons
3. Vendor etcd protos, wire up tonic codegen (done)
4. Design `KvStore` trait + implement redb engine
5. MVCC state machine over `KvStore`
6. openraft integration (log storage trait + redb impl, state machine adapter)
7. Raft peer transport (gRPC) + discovery
8. KV gRPC service
9. Watch service
10. Lease service
11. Maintenance + Cluster services
12. iouring engine implementing `KvStore` (Linux-only, cargo feature) —
    removed in 1.32.2 with the wal engine (#55)
13. Migration tool from etcd BoltDB
14. Benchmarks: redb engine vs iouring engine vs upstream etcd
15. **Bounded on-disk footprint (#14) — done, shipped in v1.1.0.** A bounded data
    volume must never wedge the store. Work items:
    - [x] `KvStore::usage()` (file bytes / in-use bytes / fragmented
      bytes) + filesystem free-space probe.
    - [x] Space monitor task: high-water reclaim (compact → snapshot →
      purge → defragment) and a NOSPACE alarm at the alarm water mark.
    - [x] Writes rejected with `ResourceExhausted` under the alarm while
      reads/deletes/compaction/defrag stay available (etcd parity).
    - [x] Snapshot writes survive a full disk: retained-set roll-off
      before each write, stale `.tmp`/orphan cleanup on open, and an
      ENOSPC retry that frees every retained snapshot first.
    - [x] `Maintenance.Alarm` returns real alarms; `Status` reports
      `dbSizeInUse` and `dbSizeQuota`.
    - [x] Occupancy metrics on `/metrics`.
    - [x] Offline `fastetcd defrag` escape hatch that works on a full
      volume, plus `fastetcd-ctl defrag/compact/alarm`.

16. **Watch never silently skips a revision (#16) — done, shipped in v1.2.1.** A
    watcher that falls behind the event broadcast used to log `Lagged`
    and carry on, dropping events with no error. Work items:
    - [x] Per-watcher `next_rev` cursor; live delivery skips anything
      the watcher already has (also fixes create/replay duplicates and
      out-of-order delivery, and honours a future `start_revision`).
    - [x] On `Lagged`, or a gap in the stream's batch revisions (e.g. a
      follower installing a raft snapshot, which emits no events),
      resync each watcher from MVCC history up to the current revision.
    - [x] If that history is compacted, cancel the watch with
      `compact_revision` set (etcd `ErrCompacted`); on a read error,
      cancel with a reason. Never drop events silently.
    - [x] Regression test that forces lag and asserts every revision
      arrives exactly once, in order; docs + changelog.

17. **Txn is authorized like every other KV path (#22) — done, shipped in v1.2.2.**
    `Txn` had no authorization check, so RBAC could be bypassed by
    wrapping any read or write in a transaction. Work items:
    - [x] `authorize_all`: check a list of accesses against one
      snapshot of the auth tables, all-or-nothing.
    - [x] `Txn` authorizes read on every compare and every op in *both*
      branches (recursing into nested txns), as etcd's
      `checkTxnReqsPermission` does.
    - [x] `prev_kv` on `Put`/`DeleteRange` (standalone and in a txn)
      also needs read, as in etcd.
    - [x] Regression tests (`crates/server/tests/authz_txn.rs`); docs +
      changelog. Remaining auth gaps filed: #31 (admin RPCs not root-only), #32 (auth
      state not replicated), #33 (Watch unauthorized).

18. **Txn response ops match their request ops (#18) — done, shipped in v1.2.3.**
    Each `ResponseOp` in a `TxnResponse` was a guess from the
    result's shape (`n == 1` → Put), so a single-key `DeleteRange` came
    back as a `ResponsePut`. Work items:
    - [x] Build the response in the gRPC handler from the request ops
      of the branch that ran (`succeeded` → success, else failure),
      zipped by position with the op results. No storage or raft wire
      change.
    - [x] Error rather than guess if the counts or kinds disagree.
    - [x] Regression tests in `kv_grpc.rs` (single-key delete, zero-hit
      delete, multi-key delete, put, range, failure branch); changelog.
    - Found alongside: a `Range` in a txn doesn't see the txn's own
      earlier writes (etcd's does) — #35.

19. **Snapshots move through files, not RAM (#30) — done, shipped in v1.2.4.**
    `SnapshotData` was `Cursor<Vec<u8>>`, so every build, send, receive
    and install held a whole database copy (or three) in RAM. The
    on-disk `.snap` format and the wire format stay exactly as they are.
    Work items:
    - [x] `SnapshotData` = `SnapshotFile`: a retained `.snap` opened
      read-only (send), an incoming temp file (receive, removed on drop
      unless installed), or an in-memory fallback. Synchronous chunk I/O
      so a write error is exact, never deferred.
    - [x] Build: `bincode::serialize_into` a temp file, fsync, rename,
      then meta; the serialized `Vec` never exists. Roll off before
      writing, ENOSPC → discard all and retry, then fall back to memory.
    - [x] Receive: roll off before writing, chunks into a temp file;
      ENOSPC → discard all and retry, then switch to memory. A receive
      never surfaces a `StorageError`.
    - [x] Install: fsync, `deserialize_from` the file, apply, rename the
      file into place as the retained snapshot (no second write).
    - [x] `get_current_snapshot` never answers "none" while the state
      machine has applied state: a missing file → rebuild on demand
      (openraft's replication treats `None` as a storage error).
    - [x] `Maintenance.Snapshot` streams from the file.
    - [x] Tests: build/send/receive/install round trip through files,
      cut-off transfer leaves no temp file and the live DB untouched,
      missing-file fallback, memory fallback; docs + changelog.
    - [x] End-to-end: a late learner caught up by a real chunked
      `InstallSnapshot` over gRPC (`snapshot_transfer_grpc.rs`).
    - Not done (needs a new on-disk format + automatic upgrade): a
      record-streamed snapshot, so build and install stop holding the
      decoded tables as `Vec`s.

20. **A deployment-distinct, stable `cluster_id` (#17) — done, shipped in v1.3.0.**
    `ResponseHeader.cluster_id` was `--cluster-id`, undocumented and
    defaulting to `1` for every deployment, so a client pinning it could
    not tell a mis-pointed endpoint from the right one. Decided
    (2026-09-26) rules, in order:
    - [x] Explicit `--cluster-id` wins; `0` is rejected at startup.
    - [x] Else FNV-1a-64 of `--initial-cluster-token`, masked to 63 bits,
      never 0.
    - [x] Else `1`, with a startup warning.
    - [x] Persisted in the data dir (node-local `node_meta` table, not
      in snapshots) on first start and used from then on. A store that
      pre-dates this keeps `1` unless `--cluster-id` is given, so an
      upgrade never changes the id clients see.
    - [x] Tests, docs (`--cluster-id` documented), changelog.
    - [x] Replicated / distinct-by-default id filed as #38.

21. **Survive a corrupt DB (#37, P0) — done, shipped in v1.4.0.** After a power cut
    on a device that loses fsync'd writes (stormblock#171), redb refused
    to open ("All roots are corrupted") and the node crash-looped with
    nothing to recover from. Decided 2026-09-27:
    - **No redb two-phase commit.** In redb 2.6.3 a 2PC commit makes
      repair trust the primary slot and never fall back to the previous
      commit, so on a lying device a torn commit becomes an unopenable
      file (full restore) instead of a one-write rollback. Measure the
      fsync cost anyway and record it.
    - **Backups are off unless `--backup-dir` is set** (keeps the #14
      sizing model; warn when it is on the data volume).
    - **Only a lone member restores locally.** A member of a multi-node
      cluster must never forget its raft vote, so it refuses to start,
      leaves the corrupt file, and prints the member remove / re-add
      remedy.
    Work items:
    - [x] `StorageError::Corrupted`, mapped from redb's corruption error
      on open; `Snapshot::table_names()` (redb `list_tables`).
    - [x] Online backup: every table from one engine snapshot, one
      checksummed file (magic + header + tables + sha256), temp file +
      fsync + rename + dir fsync, keep the newest `--backup-retain` (4).
      Every `--backup-interval-secs` (900) and every
      `--backup-every-revisions` (10000), and on a membership change.
    - [x] Startup: on `Corrupted`, if lone member and
      `--on-corruption=restore` (default): move the file aside
      (`fastetcd.redb.corrupt.<ts>`, never deleted) and the retained
      raft snapshots with it, restore the newest backup whose checksum
      verifies, record the recovery in `node_meta`. Else refuse, file
      untouched.
    - [x] CORRUPT alarm through `Maintenance.Alarm`/`Status` until
      disarmed; metrics `fastetcd_recovered_from_backup_total`,
      `fastetcd_recovered_revision`. Reads and writes are not gated.
    - [x] Offline `fastetcd restore` accepts the new backup files.
    - [x] Tests: zeroed roots → restore + alarm, bad checksum skipped,
      multi-member refuses, no backup refuses; 2PC cost measurement.
    - [x] Docs (`docs/05-backup-and-recovery.md`), changelog; stormcos
      issue for a backup volume + `--backup-dir`; file the lease-tables
      snapshot gap found while reading the snapshot payload (filed: #41).
    - Status 2026-09-27: redb 2.6.3 *panics* (`unreachable!` in
      `btree.rs` `get_helper`) opening a file with zeroed pages rather
      than returning "All roots are corrupted" (#42); `RedbEngine::open`
      catches it as `Corrupted` (8fb2124, reason says "corrupt": ec30653,
      #43). Restore swap made crash-safe (6c64183). sc-build of ec30653:
      whole workspace green, `corruption_recovery` 10/10. 2PC cost: tmpfs
      ~4%, the contended build disk too noisy to say (changelog).
    - Not verified here: stormcentral's power-cut check (needs the golden
      plus stormcos#132, a backup volume and `--backup-dir`).

22. **A Range in a Txn sees the txn's own earlier writes (#35) — done, shipped in v1.4.0.**
    `MvccStore::txn` ran every `Range` against the pre-txn snapshot and
    applied the mutations afterwards, so `[Put(b), Range(b)]` returned
    the old value; etcd returns the new one. Work items:
    - [x] Apply a txn's ops strictly in order in one `ApplyContext`;
      a `Range` after a change reads at the pending revision
      (`current_rev + 1`), as etcd's `storeTxnWrite.Range` does.
    - [x] The in-batch record cache is used only for the revision it
      holds, so a `Range` with an explicit older `revision` still reads
      history.
    - [x] Tests: put→range, delete→range, range→put→range, explicit
      older revision; fix the unit test that asserted the old
      behaviour; gRPC regression test; changelog.
    - Stored state and sub-revisions are unchanged (only range results
      differ), so a mixed-version cluster cannot diverge.
    - Shipped with #37 in v1.4.0.

23. **Peer TLS is honoured, with its own identity and trust root (#23) — done, shipped in v1.4.1.**
    `--peer-cert-file`/`--peer-key-file`/`--peer-trusted-ca-file`/
    `--peer-client-cert-auth` were parsed and discarded; the peer port
    served the *client* identity whenever `--cert-file` was set, and
    peers dialled each other with no TLS at all, so a multi-node cluster
    with `--cert-file` could not form. flowsdn#275: raft peers span pods,
    so this is not "within one pod". Decided (etcd semantics):
    - Peer TLS comes only from the `--peer-*` flags; `--cert-file` no
      longer leaks onto the peer port. Client TLS on with peer TLS off
      logs a warning that peer traffic is plaintext.
    - Peer TLS on: `--peer-trusted-ca-file` is required (peers verify
      each other against it); outbound peer dials present the peer
      cert as their client cert. `--peer-client-cert-auth` makes the
      peer port refuse any caller without a cert from that CA.
    - Scheme must match: with peer TLS every listen/advertise/
      initial-cluster peer URL is `https://`, without it `http://`;
      anything else is a startup error, and a runtime dial to a
      mismatched URL fails with an error naming it. Never silent.
    Work items:
    - [x] `crates/server/src/tls.rs`: server + peer-client TLS builders
      and URL-scheme check, in the lib so tests use the same code.
    - [x] raft crate: `GrpcNetworkFactory`/`WriteForwarder` take the
      peer `ClientTlsConfig`; one shared dial helper.
    - [x] main.rs: separate client and peer server TLS; drop the discard.
    - [x] Tests: peer mTLS cluster replicates; peer port rejects a
      certless caller and one with a client-CA cert; config errors.
    - [x] Docs (flags, chart values), changelog; release; close #23.
    - Verifying it, sc-build hit multi-node test flakes (#44): leader
      churn on the loaded build box, not #23. Harness election timeouts
      widened, polls instead of fixed sleeps, and the #10 CAS loop
      retries `Unavailable`. A separate snapshot-transfer flake is #45.

24. **Watch is authorized (#33) — done, shipped in v1.4.2.** With auth enabled any
    authenticated user could watch any key or range (with a past
    `start_revision` and `prev_kv`) and receive values RBAC denies to
    `Range`. etcd parity (`isWatchPermitted`):
    - Each `CreateRequest` needs read on `[key, range_end)`, checked
      against the user captured from the stream request.
    - Denied: the create is answered `created: true, canceled: true`,
      `watch_id: -1` (clientv3 `InvalidWatchID`), `cancel_reason:
      "etcdserver: permission denied"`; nothing is registered or
      replayed. The stream stays open for other creates.
    - Checked at create only, as in etcd: a permission revoked later
      does not cancel a live watch (documented).
    Work items:
    - [x] watch.rs: capture `UserIdentity`, authorize each create.
    - [x] Tests `crates/server/tests/authz_watch.rs`: out-of-scope
      key/range/prefix denied with no events; in-scope allowed and
      delivers; denied create doesn't break the stream; root and
      auth-disabled unaffected; etcd-client sees the cancel.
    - [x] Docs, changelog; release; close #33.
    - Verified: the 5 denial tests fail with the check stubbed out.

25. **Auth state is replicated through Raft (#32) — done, shipped in v1.5.0.** Every Auth mutation commits
    straight to the local engine, tokens are a node-local in-memory set,
    and raft snapshots carry only the MVCC tables. So users, roles,
    `AuthEnable` and tokens differ per member. Plan (etcd parity):
    - New `FastetcdLogEntry::Auth` variant (see "Entries are intents"
      below). `AuthState.enabled` follows the applied value.
    - Tokens: etcd's default "simple" tokens, replicated. `Authenticate`
      checks the password, then proposes the token; every member adds
      it on apply. Not in snapshots, lost on a member restart (clients
      re-authenticate), as in etcd. JWT is not in scope.
    - Snapshots: auth tables go in a trailer after today's payload.
      bincode 1 ignores trailing bytes, so an old node still decodes a
      new payload, and a new node takes "no trailer" as "leave auth
      tables alone" (today's behaviour).
    - Mixed versions: an old member cannot decode the new entries (its
      AppendEntries fails and it stalls, and two stalled members in
      three means no quorum). Auth mutations and `Authenticate` are
      refused with `Unavailable` until every member reports >= this
      version (new peer `AuthSync` RPC; `Unimplemented` = old).
    - Entries are intents (UserAdd, RoleGrantPermission, ...), validated
      and applied deterministically in the state machine, as etcd does;
      the apply result (ok / not found / exists / precondition) goes
      back in the response. The password is hashed before proposing.
      The serving member waits until it has applied the entry itself,
      so a token or change is usable on it as soon as the call returns.
    - **Converging members upgraded from <= 1.4.2 (owner, 2026-09-28:
      "Compare; refuse if they differ").** Before the first auth write,
      the member compares every member's auth-table digest (peer
      `AuthSync` RPC). Identical (normally all empty) → replicate from
      then on. Different → auth writes stay refused (FailedPrecondition
      naming the members), logged, `fastetcd_auth_diverged` = 1, until
      the operator runs `fastetcd-ctl auth adopt <member>`, which
      replicates that member's tables to all (an `Adopt` entry).
    Work items:
    - [x] storage: `AuthOp`, `MvccStore::apply_auth`, in-memory
      `AuthMemory` (enabled + tokens) owned by the store, export /
      digest / replace of the auth tables; unit tests.
    - [x] raft: `FastetcdLogEntry::Auth`, apply returns log index;
      snapshot trailer with the auth tables (old payloads still decode
      both ways); peer `AuthSync` RPC (status + export).
    - [x] server: every Auth mutation and `Authenticate` through Raft,
      behind the version / divergence gate; `FastetcdAdmin.AuthAdopt`
      on the client port (root only when auth is on); ctl `auth adopt`.
    - [x] Tests: 3-node — change on one member enforced on the others,
      token from one member accepted by another, learner caught up by
      snapshot gets auth, restart keeps it; gate refuses with a member
      down; diverged members refused, adopt converges them.
    - [x] Docs (auth section, upgrade note), changelog; release; close #32.
    - Verified: negative checks fail as they should (no auth tables in
      the snapshot → learner test fails; gate forced open → the
      unreachable / older / diverged tests fail). Restart is covered at
      the store level (enabled flag reloads at open; tables are on
      disk), not by a full member restart. Token expiry: #46.

26. **Admin RPCs are root-only (#31) — done, shipped in v1.5.1.** With auth on, any
    authenticated user could grant itself root, disable auth, stream a
    snapshot or change membership. Rules taken from etcd's source
    (release-3.5 `apply_auth.go` `needAdminPermission`,
    `v3rpc/maintenance.go` `authMaintenanceServer`, `server.go`
    `checkMembershipOperationPermission`; `main` agrees), not from the
    issue's list, which differed in three places (noted when closing):
    - Auth: every mutation, plus `AuthStatus`, `UserList`, `RoleList`,
      needs root. `UserGet` of yourself and `RoleGet` of a role you
      hold are allowed. `Authenticate` is open. Changing *your own*
      password still needs root, as in etcd.
    - Maintenance: `Defragment`, `Snapshot`, `Hash`, `HashKV`,
      `MoveLeader`, `Downgrade`, and `Alarm` other than GET need root;
      `Status` and `Alarm` GET need only a login.
    - Cluster: `MemberAdd`/`Remove`/`Update`/`Promote` need root;
      `MemberList` does not.
    - `KV.Compact` stays open to any authenticated user, as in etcd.
    - Checked at the API layer against the serving member's applied
      auth state, as etcd checks membership changes (no log format
      change). With auth off, everything is open, as in etcd.
    Work items:
    - [x] authz: `require_root` (from #32) + `holds_role`; Auth service
      resolves the caller from its `token` (it is not behind the
      interceptor, so `Authenticate` works without one).
    - [x] Gate each RPC above; tests `crates/server/tests/authz_admin.rs`
      (non-root denied, root allowed, no token unauthenticated, the
      self exceptions, open calls stay open).
    - [x] Docs (auth section, security-boundary note), changelog;
      release; close #31. File the lease-RPC authorization gap (#47).
    - Verified: with `require_root` stubbed, the 4 denial tests fail.
      Existing tests that made admin calls tokenless after enabling auth
      were updated (#48).

27. **A Put with a lease that does not exist is refused (#19) — done,
    shipped in v1.5.2.** etcd refuses it (`etcdserver: requested lease not found`,
    NotFound); fastetcd stored the dangling lease id. etcd checks at
    apply. Here the check runs **on the leader, just before proposing**,
    not at apply, because an apply-time check would let members
    diverge: raft snapshots do not carry the lease tables yet (#41), and
    a member older than the check would accept what newer ones refuse.
    - Leader only: a follower can lag a lease just granted. A follower
      forwards (ForwardWrite) and the leader checks. On a miss, the
      leader runs a read barrier (`ensure_linearizable`) and looks
      again, so a newly elected leader that has not applied everything
      yet does not refuse a live lease.
    - Put with `lease != 0` and not `ignore_lease`; in a Txn, the puts of
      the branch the compares select, as etcd checks the branch taken.
    - Left: a lease that expires between the check and the apply still
      attaches (etcd refuses that too). Moving the check to apply is for
      after #41, with a version gate.
    Work items:
    - [x] storage: `lease_exists`, public compare evaluation.
    - [x] raft: `check_leases(entry)`, called before `client_write` on
      the leader (ServerState::propose and ForwardWrite).
    - [x] Tests: single node (put / txn branch / revoked / ignore_lease)
      and 3-node (grant on the leader, put via a follower at once).
    - [x] Docs, changelog; release; close #19.
    Found alongside: #49 (P0), an `ignore_value` put on a missing key
    fails inside apply and stops every member.

28. **A client certificate's CN is the etcd user (#20) — done, shipped in v1.6.0.**
    etcd (`AuthInfoFromCtx` → `AuthInfoFromTLS`): a `token` in the
    metadata wins; with none, and `--client-cert-auth` on, the caller is
    the Common Name of the verified client certificate's leaf. No
    `Authenticate` call, no password (such users are usually
    `--no-password`); the usual permission checks apply, and a CN with
    no matching user gets PermissionDenied. An invalid token is refused,
    never replaced by the CN. Empty CN = no identity.
    Work items:
    - [x] authz: CN from the peer certificate (`x509-parser`), one
      `identity(request)` used by the interceptor and the Auth service
      (which is not behind the interceptor).
    - [x] `ServerState::client_cert_auth`, interceptor flag; main wires
      `--client-cert-auth`.
    - [x] Tests over a real mTLS client port built like main's (routes →
      axum → tonic): CN-scoped reads/writes/watch, root by CN, unknown
      CN denied, token beats CN, off without `--client-cert-auth`.
    - [x] Docs (auth section), changelog; release; close #20.

29. **/metrics shows traffic (#29) — done, shipped in v1.7.0.** The console
    (stormconsole#20) cannot tell busy from idle or see anything falling
    behind. etcd's names, so existing dashboards work:
    - `etcd_debugging_mvcc_{put,delete,range,txn}_total`: counted in
      `MvccStore` (puts/deletes as applied on every member, including
      inside txns and lease-revoke cascades; ranges where served; txn
      per Txn executed).
    - `grpc_server_started_total` / `grpc_server_handled_total{grpc_type,
      grpc_service,grpc_method,grpc_code}`: an axum middleware on the
      client port reading `grpc-status` from headers or trailers
      (`Canceled` if the stream is dropped first).
    - `etcd_debugging_mvcc_watch_stream_total`, `..._watcher_total`,
      `..._slow_watcher_total` (gauges). Slow = watchers of a stream
      that is resyncing from history or blocked on a full outbound
      buffer. Watch tasks now also end when the client goes away.
    - `etcd_server_proposals_{committed,applied}_total` (index gauges;
      committed from `save_committed`), `etcd_server_proposals_pending`.
    - `etcd_server_is_leader`, `etcd_server_id{server_id=<hex>}`,
      `fastetcd_engine_info{engine=…}` (was documented, never registered).
    Work items:
    - [x] storage op counters; raft committed index; ServerState traffic.
    - [x] watch gauges; grpc middleware; metrics registration.
    - [x] Tests (`crates/server/tests/metrics.rs`), docs, changelog;
      release; close #29.
    - Resumed from the owner-paused WIP (800a7c9, branch
      `wip/2026-09-29-paused-metrics`, merged as-is: it compiled).
      Verified: sc-build of f6ed40e with `--no-fail-fast`, whole
      workspace green (the first run hit the known #45 flake, auto-filed
      as #51, closed as its duplicate). With the stream and slow-watcher
      gauges stubbed out on the build box, both new tests fail.

30. **A Range's header revision is its snapshot's revision (#50, P0) — done, shipped in v1.6.1.**
    `KvService::range` read `current_revision()` *after* the read, so a
    commit in between stamped the response with a later revision than
    its contents; a Kubernetes LIST then WATCHes from after that and
    never sees the write in between (rustkube#146). A forwarded read
    also took the serving member's local revision, not the leader's.
    etcd: the header is the read txn's revision.
    - [x] storage: `MvccStore::range_with_revision` returns the
      revision the read was taken at (the `current_rev` it copied under
      the write-state lock, which is what its contents are filtered to).
    - [x] raft `ForwardRead`: the leader appends that revision to its
      reply (`(Result<RangeResult,String>, i64)`; bincode 1 ignores the
      trailing bytes, so an older follower still decodes it). An older
      leader's reply has no revision: fall back to the local revision
      (the old behaviour), logged once — transient during an upgrade.
    - [x] server: header from that revision; txn headers already come
      from the txn's own revision (under the lock).
    - [x] Tests: concurrent writers + LIST readers, single node and
      through a follower (every acknowledged write <= header is in the
      list, none above); wire compat both ways; docs, changelog;
      release; close #50.
    - Verified: sc-build of 1335734, whole workspace green. With the old
      header logic patched back in on the build box, the gRPC tests fail
      as the issue did: single node 89 of 132 LISTs missing a write,
      3-member 62 of 119.

31. **etcd's v3 JSON gateway on the client port (#28) — done, shipped in v1.8.0.**
    stormconsole#20 is an HTTP/JSON client and can't read status,
    members or the keyspace over gRPC. Serve etcd's own grpc-gateway
    surface, as etcd v3.6.11 does (`server/embed/serve.go`, routes from
    the `google.api.http` annotations in its `rpc.proto`):
    - `POST /v3/...` for every KV, Lease, Cluster, Maintenance and Auth
      method: `/v3/kv/range|put|deleterange|txn|compaction`,
      `/v3/lease/grant|revoke|timetolive|leases` (+ the `/v3/kv/lease/*`
      aliases), `/v3/cluster/member/add|remove|update|list|promote`,
      `/v3/maintenance/alarm|status|defragment|hash|hashkv|snapshot|
      transfer-leadership|downgrade`, `/v3/auth/...`. Writes and admin
      verbs are served too: etcd serves them on the client port, and
      the same authorization applies.
    - JSON as etcd's gateway marshals it (protojson, `UseProtoNames`,
      no default fields, unknown input fields discarded): proto field
      names, 64-bit ints as strings, bytes base64, enums by name. Serde
      impls generated with `pbjson-build` (`preserve_proto_field_names`,
      `ignore_unknown_fields`). Empty body = default request.
    - Errors as grpc-gateway v2: HTTP status from the gRPC code (e.g.
      NotFound 404, PermissionDenied 403, Unauthenticated 401),
      body `{"code":N,"message":"…"}`. Server streams (Snapshot) as
      newline-delimited `{"result":…}` / `{"error":…}`.
    - Same auth as gRPC: each call goes through `AuthInterceptor` and
      then the service's own checks. The token comes from the
      `Authorization` header (etcd's gateway forwards it as
      `authorization` metadata, which etcd's auth accepts beside
      `token`; fastetcd's gRPC path accepts it too now). TLS client-cert
      CN identity works the same, from the connection.
    - Gateway calls count in `grpc_server_*_total` under the method they
      call, as they do in etcd (its gateway dials the gRPC server).
    - `--enable-grpc-gateway` (default true, `ETCD_ENABLE_GRPC_GATEWAY`).
    - Then: `/v3/watch` and `/v3/lease/keepalive` (bidi streams:
      newline-delimited JSON requests in the body, results streamed).
    Work items:
    - [x] proto: pbjson serde for etcdserverpb / mvccpb / authpb.
    - [x] server `gateway.rs`: routes, JSON, errors, interceptor, snapshot
      stream, metrics; main wiring + flag; `authorization` metadata.
    - [x] Tests (`crates/server/tests/gateway.rs`): status, member list,
      alarm get/deactivate, range with base64 keys, put/txn/compaction,
      error mapping, auth (no token 401, token via Authorization, RBAC
      denial 403, root-only admin), snapshot stream.
    - [x] Watch / keepalive streams.
    - [x] Docs, changelog; release; close #28.
    - Verified: sc-build of 6f4eb4c, `--locked`, whole workspace green
      (`--no-fail-fast`). The real binary on dev answers curl with
      etcd's JSON byte for byte; `--enable-grpc-gateway=false` and
      `ETCD_ENABLE_GRPC_GATEWAY=false` turn it off. With the interceptor
      bypassed, the auth test fails (a tokenless range gets 200).
    - Not served: WebSocket upgrades of the streams (etcd's wsproxy;
      deferred, #66). The v3lock / v3election routes came with #64.

32. **Deploy docs say how fastetcd really ships; no GHCR (#24) — done, shipped in v1.9.0.**
    GHCR is deliberately unused on this platform, yet `docs/03-deploy.md`,
    the README and the Helm chart's default image pointed at
    `ghcr.io/glennswest/fastetcd`. The issue's premise (a release tarball
    fetched by stormpump's `build-goldens.sh`) is out of date: the build
    moved to stormcos (2026-09-22) and since 2026-09-28 compiles fastetcd
    from source (`cargo build --release --locked --target
    x86_64-unknown-linux-musl`, `/root/fastetcd` fast-forwarded to
    `origin/main`) into a stormd golden `fastetcd` (+ `fastetcd-data`).
    Nothing is downloaded from a release. Work items:
    - [x] 03-deploy: "How fastetcd reaches a StormCOS node" (the golden
      recipe, what it requires of this repo: `main` is what ships,
      `Cargo.lock` current, musl builds), link stormcos/docs/goldens.md;
      drop the GHCR push; container images are build-your-own.
    - [x] Packages section: GitHub Releases carry rpm/deb/tarball only
      up to v1.2.0; later versions are tags; build-release.sh by hand.
    - [x] README quick path, chart default image (no registry assumed),
      build-release.sh's stale Actions comment.
    - [x] Verify: the documented golden compile command on dev; chart
      renders; changelog; close #24.
    - Verified on dev (sc-build of 2fb4bc4): the golden's compile command
      builds all three binaries static-pie, leaves the tree clean;
      `helm lint` passes and the chart renders `image: "fastetcd:1.8.0"`.

33. **Documentation refreshed from the code (#26) — done, shipped in v1.9.0.** Every
    flag and default taken from the binaries' own `--help` (captured on
    dev at a65c17f), checked against main.rs. Work items:
    - [x] `docs/01-configuration.md`: every flag, default, env var and
      `ETCD_*` fallback; subcommands; fastetcd-ctl, -migrate, -bench.
    - [x] README: status, ports/endpoints, how it builds and ships, what
      it does not do; no false engine / CI / test-count claims.
    - [x] 00-design: what is design and what the code does; 02-testing:
      sc-build, the test files; 03-deploy: storage engine, TLS version.
    - [x] Stale `--help` text in main.rs (advertise URLs, about text,
      ignored compat flags).
    - [x] CLAUDE.md architecture/layout; changelog.
    Filed from promises the code does not keep: #53 (P1, chart cannot
    start a pod: `--auto-defrag=true`), #54, #55, #56, #57, #58, #59, #60 (migrate drops leases/auth), #61 (P1, a live
    snapshot cannot be restored by anything).

34. **`--auto-compaction-retention` units (#21) — waiting on the owner (decision: #68).**
    Documented (revisions, not hours) in the #26 pass. The fix needs a
    decision (asked on #21, 2026-09-29): etcd's `--auto-compaction-mode`
    defaults to `periodic` (a bare number = hours); fastetcd's bare number
    is revisions, and flowsdn's ClusterMesh spec (§2.7 F18, §6.6) sets it
    that way (`max(100 x agents, 10000)`). Options put to the owner:
    (1) etcd parity, default `periodic`, MAJOR bump, flowsdn adds
    `--auto-compaction-mode=revision`; (2) add the mode flag but default
    `revision` (non-breaking, etcd configs still misread); (3) a non-zero
    retention without an explicit mode refuses to start. Recommended: (1).
    Either way: `--auto-compaction-mode periodic|revision`, etcd's
    duration parsing (`1h`, `30m`, bare = hours in periodic), and
    `ETCD_AUTO_COMPACTION_MODE`.

35. **A linearizable Range does not queue behind writes (#71, P0) — done, shipped in v1.9.0.**
    Under ~58 writes/s a linearizable Range took p50 157 ms, p99 6.9 s
    (serializable 0.2 ms). Cause, read in openraft 0.9.24: `RaftCore`
    runs each `client_write` to completion before the next message,
    awaiting the log append's fsync and `save_committed`'s fsync inline,
    and `ensure_linearizable` is a message in that same queue; then the
    read waits for apply, which fsyncs once per entry. Three fsyncs per
    write, all through redb's single writer, and `begin_write` blocks a
    tokio worker while it waits for that writer. Plan:
    - **Sole-voter read index without RaftCore**: when this node is the
      leader and the only voter (metrics), and no membership entry has
      been appended that metrics do not show yet (log store tracks it),
      the read index is max(committed, last durable log index) from the
      log store, and the read waits for the state machine's own applied
      index (a watch in the SM, not openraft metrics, which RaftCore
      only flushes between messages). Otherwise `ensure_linearizable`
      as before. etcd's ReadIndex: wait for applied >= commit index.
    - **Applies and `save_committed` commit without fsync** (redb
      `Durability::None`). The durable raft log is the record: redb's
      next durable commit (the next log append, vote, purge) persists
      them, and a crash loses only applies that replay from the log.
      Snapshot install, startup recovery and every other write stay
      durable. `KvStore::sync` becomes a real durable flush, called on
      shutdown.
    - `RedbEngine::commit` opens its write transaction inside
      `spawn_blocking`.
    Work items:
    - [x] redb engine honours `WriteOptions::sync`; `sync()` flushes;
      begin_write off the async thread.
    - [x] MvccStore apply-path commits deferred once the server enables
      it (after startup recovery); log store `save_committed` deferred.
    - [x] Log store: durable last index + membership index; SM applied
      watch; `read_barrier` helper used by serve_range, ForwardRead and
      the lease precheck.
    - [x] Tests: crash-replay of deferred applies, sole-voter barrier
      (waits for apply, falls back with 2 voters), read latency under
      write load on a real disk (bench, via sc-build).
    - [x] Docs, changelog; release; close #71.
    - Verified: sc-build of 8795060, whole workspace green (`--locked`,
      `--no-fail-fast`). `read_barrier.rs`: 30 queued writes on a 100 ms
      fsync engine, openraft's barrier 8.7 s (control), local 1.7 ms.
      `apply_replay.rs`: after SIGKILL the file held revision 99 of 100
      acknowledged; restart replayed it. `tests/read_latency.sh v1.8.0`
      on dev's disk: linearizable p99 700 ms → 76 ms (serializable 57),
      writes 72/s → 153/s. rustkube's `get-latency.sh` with
      `RK_FASTETCD_REF=main` (the issue's rig): load, store linearizable
      p50 2.6 ms, p99 46.8 ms; 0 failed checks; lease updates 177/s at
      225 ms mean (issue: ~58/s at 286 ms).
    - Left for #75 (P2): a multi-member leader's reads still queue in
      RaftCore, and every write is its own fsync (no group commit).

36. **Multi-member reads off RaftCore, and group commit (#75, P1) — done, shipped in v1.10.0.**
    After #71 a sole voter reads without RaftCore and a write costs one
    fsync. Left: a multi-voter leader's `ensure_linearizable` is still a
    message behind every queued write, and every `client_write` is its
    own RaftCore message, append and fsync. openraft 0.10 is alpha
    (alpha.36, 2026-09-29): not adopted under a control-plane store.
    Plan:
    - **ReadIndex outside RaftCore** (`read_index.rs`). New peer RPC
      `ConfirmLeader { term }`, answered from the vote term the member's
      log store last *saved* (openraft saves a vote before granting it or
      acting on it: `SaveVote` precedes `Respond` in the command queue,
      checked in 0.9.24). The leader, while metrics say leader, its own
      saved term equals the metrics term, and no membership entry is
      unshown, takes read index = max(committed, first index of its term)
      and asks every other voter; a quorum (per joint config) answering
      term <= its own proves no newer leader existed when the read
      arrived. Reads arriving during a round join the next one (one
      round in flight). Wait for applied >= read index on the SM watch.
      Any failure, an old member (`Unimplemented`), or a timeout →
      `ensure_linearizable`.
    - **Batched proposals** (`proposer.rs`): proposals queue; up to 3
      `client_write`s in flight; whatever queued meanwhile goes as one
      `FastetcdLogEntry::Batch(Vec<entry>)` (a single entry still goes
      plain). Forwarded writes on the leader go through it too. New
      variant → only once every member (voters and learners) has
      answered `ConfirmLeader`; re-checked when membership changes.
    - **Batch apply is crash-exact**: before sub-entry j of the batch at
      index I the SM stages `raft_batch_progress = (I, j+1)` (folded into
      that sub-entry's commit), the last one also `last_applied = I`.
      Deferred commits persist as a prefix, so on replay of I the first
      `progress` sub-entries are skipped.
    Work items:
    - [x] types/proto: `Batch` entry/response, `ConfirmLeader` RPC.
    - [x] log store: saved vote term, first index of the current term.
    - [x] SM: batch apply with progress; MvccStore progress meta.
    - [x] read_index multi-voter rounds; peer handler; forwarder call.
    - [x] proposer + gate; ServerState, ForwardWrite, main, harnesses.
    - [x] Tests: batch replay skip, proposer batches + right responses,
      3-member reads under write load (local path taken, linearizable),
      old member → no batches; bench numbers; docs, changelog; release.
    - Changed while doing it: the read index is the first index of the
      leader's term, not the commit index (the leader answers writes only
      after applying them; earlier terms' writes lie below its blank), so
      a read no longer waits ~one fsync for the apply pipeline.
    - Verified: sc-build of d0481ef, whole workspace green (278 tests,
      `--locked --no-fail-fast`). multinode_fastpath: 354 reads by quorum,
      0 via raft, 546 of 619 writes in 63 batches, no stale read; older
      member → 0 batches. batch_apply: 40 proposals → 4 log entries;
      replay skips exactly the persisted prefix. read_latency.sh v1.9.0 →
      d0481ef: 1 member writes 170 → 540/s; 3 members writes 141 →
      ~300/s, linearizable p50 31.8 → 0.69 ms, p99 298 → 66 ms.

37. **Documentation refreshed from the code, since 2026-09-25 — done (docs; unreleased).**
    Re-checked README, docs/ and this file against the code after #71/#75
    (the #26 pass covered up to v1.8.0). No flag, port or API changed
    since; the #71/#75 docs were current. Fixed: `--snapshot-count`
    counts log entries, and an entry can now be a batch (01, 04); the
    sizing model's raft-log term assumes 2 KiB entries (04, filed #80,
    P2); README architecture shows the read index and proposer; #24/#26
    shipped in v1.9.0; #21's decision is #68; layout.

88. **Documentation refreshed from the code, since 2026-10-09 — done (docs).**
    Re-checked README, docs/ and this file against the commits since
    2026-10-09 (#145, #97, #55, #62, #38, #154, #64, #66, #57 docs).
    Those pass already said what the code does. Fixed: the deploy text
    (03, deck, pillar): a kubelet static pod with mTLS peers and :2381
    probes, `component build fastetcd` in the registry, `FASTETCD_DATA_DIR`
    awaiting stormcluster#21, role-based start, the `fastetcd-backup`
    volume (#158, #140); the deck's open-issue table; stale "no Lock/
    Election" and "hyper" notes. Nothing promised that the code lacks.


89. **No stubs (#191, P-1) — done.** Every stub marker
    marker the master's sweep found (code and docs, tests and vendor/
    excluded) is implemented or removed from the surface, with the gap
    an issue:
    - [x] migrate `--preserve-revisions`: every generation of a key is
      imported (a key deleted and put again was lost); round-trip test.
    - [x] `Maintenance/Downgrade` not served: unknown-method answer, no
      gateway route; serving it is #192.
    - [x] 00-design: only what the code does (OTLP #193, apply thread
      #194, `--log-level`/#54 and token expiry/#46 already done);
      02-testing robustness adapter #195; README/03-deploy wording.
    - [x] sc-build: all tests passed on 689be3a; on 5304d7d all but
      lease_clock_step, which fails on main before #191 too (#198, P1).
      clippy -D warnings clean on rust 1.95 (#196, #197). Gaps
      #192–#195 at P3.

90. **Downgrade VALIDATE (#192, P3).** `Maintenance/Downgrade` in
    fastetcd's terms (`crate::downgrade`): VALIDATE a fastetcd version
    against the floors (1.10 batched if used, 1.12 WAL, 1.22 nested txn —
    not recorded, #134 — 1.23 RAM keep-alives, 1.33 replicated cluster id
    if replicated); `FailedPrecondition` naming each refusing floor and the
    lowest allowed; etcd versions (3.x) and targets not older than this
    member `InvalidArgument`. ENABLE/CANCEL `Unimplemented` with why
    (the issue proposed them only if wanted). Root only; gateway route back.
    - [x] downgrade.rs + unit tests; maintenance handler; gateway route.
    - [x] tests: authz_admin (root only, validate pass/refuse), gateway JSON.
    - [x] docs: 03-deploy § Downgrades (floor table), 00-design, README, deck.
    - [x] sc-build passed on 87bc426 (clippy -D warnings; downgrade unit,
      authz_admin, gateway tests); release 1.39.0; 1.39.1 logs the version
      on `startup: listening` (a proof for `shipped`); close #192.

91. **OTLP trace export (#193, P3) — owner's decision.** No trace
    collector on the platform: none in the component registry, and
    ironprom takes OTLP metrics only. Asked on #193: (a) close as not
    wanted until a collector exists (recommended) or (b) build
    `--otlp-endpoint` anyway.
    - [x] Owner/master, 2026-11-18: (a). Closed as not wanted; nothing
      built. When the platform has a trace collector it is filed as a
      `gap` and proposed. 00-design no longer points at #193.

92. **Apply loop on a dedicated thread? Measure first (#194, P3).** The
    issue's rule: build it only if the shared runtime shows up in write
    p99 under a busy watch/gRPC load.
    - [x] `fastetcd_runtime_schedule_delay_seconds`: a probe thread spawns
      a task on the runtime every 10 ms and records the wait until it is
      first polled (what openraft's apply task waits after its wake-up).
    - [x] `fastetcd-bench --watchers N` (put mode): N watch streams on the
      prefix, draining every event, during the puts.
    - [x] Measure via `tests/read_latency.sh` (METRICS=1, BENCH_ARGS):
      1 and 3 members, 0 vs 1000 watchers; write p99 vs schedule delay.
    - [x] Decided by the rule: not built. 1000 watchers raise the runtime's
      wait to 2 ms mean (p99 10–25 ms); the apply task's wait is one hop
      of several in a write whose p99 (95–162 ms) is fsyncs.
      docs/benchmarks/apply-thread-194.md (sc-build e1ed85d). Release
      1.40.0 (the probe, bench --watchers); close #194 via shipped.

93. **etcd robustness suite (#195, P3) — owner's decision first.** Read
    etcd v3.6.11 tests/robustness: (1) its model starts an empty store at
    revision 1, fastetcd at 0 (#160, undecided), so every scenario would
    fail at its first put; (2) validation reads each member's etcd WAL
    (`report.PersistedRequestsCluster`) for persisted requests. Plan if
    (a): #160 for new stores, then a WAL-dump debug subcommand + harness
    patch + shim (flags, "ready to serve client requests"), purge off,
    faults without gofail (kill, blackhole, member replace). Asked on
    #195: (a) fix #160 for new stores (recommended), (b) offset revisions
    in the harness, (c) document only and close.
    - [x] Master, 2026-11-20: (a). #160 proposed as its own item (new
      stores at revision 1, existing stores keep theirs; its own
      release); #195 moved back in line `--after fastetcd#160`. Nothing
      built for #195 yet: the adapter above is its plan.

94. **Downgrade ENABLE/CANCEL stub (#201, P0, nightly stub sweep).**
    README listed Downgrade ENABLE/CANCEL under a stub marker, and the
    handler answered them `Unimplemented` with a message: a surface
    ahead of its implementation. Taken out, not built (#192 proposed
    them "only if wanted"; they need a replicated downgrade target):
    - [x] ENABLE/CANCEL answer as any unknown action does
      (`InvalidArgument` `unknown downgrade action N`); tests follow.
    - [x] README, 00-design, 03-deploy, deck say only what is served.
    - [x] File the gap (`gap` label): #202; propose it.

95. **Pre-release versions and a failing watch_load.sh (#203, P2).**
    Downgrade VALIDATE (and the member version gate) cut a pre-release
    suffix off, so `1.33.0-rc1` counted as `1.33.0`; tests/watch_load.sh
    ended each run with `|| true`, so a failed bench exited 0.
    - [x] Semver precedence (`X.Y.Z-pre < X.Y.Z`, identifiers per §11)
      in raft `version_gate::Version`; VALIDATE and the gate compare
      with it; tests.
    - [x] watch_load.sh exits non-zero when a run fails.
    - [x] 03-deploy, CHANGELOG; sc-build 22b972b (test + clippy) passed; release 1.40.1.

96. **New stores start at revision 1, as etcd's (#160, P3; owner's
    decision (a) on #195).** Existing revisions never move.
    - [x] storage: `MvccStore::apply_start_revision`: at revision 0 the
      store moves to 1 (persisted, no event); otherwise nothing.
    - [x] raft: `FastetcdLogEntry::StartRevision` (appended last, so old
      tags keep their place); applied as above, answers as a Noop.
    - [x] server: before a revision-creating proposal on a store at 0,
      propose `StartRevision` first and wait for it (any member; a
      follower forwards it). Proposed only if no reachable member is
      older than 1.41 (it could not decode it); an older member keeps
      the cluster's 0-based numbering. A leader also proposes it on an
      empty store, so an empty cluster reports revision 1, as etcd.
    - [x] migrate (latest-only): the import starts at revision 1, first
      key at 2. `--preserve-revisions` keeps etcd's own.
    - [x] tests (storage, server, migrate), docs (00-design, README
      differences, 03-deploy upgrade note), CHANGELOG, 1.41.0.
      Diagnostic run on wip/160 (f1f9ecb): 9 server tests assumed the
      first write was revision 1; updated (8f3e82c). lease_clock_step
      warms the first write before its TTL-timed window.
    - [x] sc-build of main 210e4f3 (build, clippy -D warnings, tests --no-fail-fast; #204's timing test skipped, failing on main too) passed; lease_clock_step slack fixed (#205); release 1.41.0 (ad83a11); image requested (build 118908af2e0c); shipped with proof `log:this store starts at revision 1`.

97. **etcd robustness suite adapter and run (#195, P3; owner's decision
    (a), after #160).** Read from etcd v3.6.11 tests/robustness: the
    harness execs `<bin-dir>/etcd` with etcd's flags, waits for `ready to
    serve client requests`, reads `etcd --version` ("etcd Version:"),
    checks grpc.health, and after the traffic reads every member's etcd
    WAL from index 0 (`report.PersistedRequestsCluster`; a member whose
    log is incomplete counts as a tolerated minority failure). Without a
    gofail port only these faults are available: Kill (any size); for 3
    members with the peer proxy, Blackhole/Delay/Drop peer network,
    BlackholeUntilSnapshot, MemberReplace. Mixed-version and LazyFS
    scenarios need binaries that are absent, so they are skipped.
    - [x] storage `raft_wal`: `keep_purged` (a purge drops nothing from
      disk; kept segments are not counted as live, so the WAL byte bound
      does not loop) and a read-only `read_history` (ignores purges,
      applies overwrites and truncations, stops at a torn tail without
      cutting it: the member is still running).
    - [x] server: `--wal-keep-purged`; `fastetcd persisted-requests`
      (the history from index 0 as JSON lines in the suite's request
      shape: puts, deletes, txns with writes, lease grants with the id
      apply allocates, revokes, compactions; read-only txns skipped, as
      etcd never logs them; fails if the history does not start at the
      beginning); etcd's `--snapshot-catchup-entries` (alias of
      `--max-in-snapshot-log-to-keep`) and
      `--watch-progress-notify-interval` (was a fixed 10 s); the log line
      `ready to serve client requests` once serving with a leader.
    - [x] tests/robustness: shim `etcd` (`--version`, drops
      `--experimental-compaction-batch-limit` which has no fastetcd
      equivalent, adds `--wal-keep-purged`, execs fastetcd), a patch to
      the suite's report/wal.go (reads `persisted-requests` when
      FASTETCD_BIN is set), run.sh (Go, etcd v3.6.11, patch, run
      TestRobustnessExploratory).
    - [x] docs (02-testing 3b, 01-configuration flags), CHANGELOG.
    - [x] Runs (SC_BUILD_EXPECT_FAIL) and harness fixes: clap refused a
      repeated flag (now last wins, as etcd); listen URLs naming
      `localhost` failed (now resolved); default metrics port shared by
      3 members (shim turns it off); scenarios skipped without gofail
      (patch runs them without it; run.sh fails if all skip); reports
      lost to a cross-filesystem rename (RESULTS_DIR on the data dirs'
      filesystem); reports + go test + member logs come back as a
      base64 artifact; tests/robustness/replay.py checks histories.
    - [x] Triage: #220 (Version too low after compaction: the only
      mismatch in all 1-member scenarios), #222 (clientv3 loops on a
      watch at a compacted revision: the 3-member hang after a kill),
      #223 (spurious watch gap warning since #160), 3-member write
      latency past the suite's timeout (evidence on #204). Each filed
      and proposed (P1, P1, P3).
    - [x] sc-build of wip/195 6fd8b4e (build, clippy -D warnings, tests
      --no-fail-fast; #204's timing test skipped) passed, 72 suites;
      merged to main; release 1.42.0; image; shipped
      (`log:ready to serve client requests`).

98. **Member changes that are not replicated (#208, P1, review
    findings 0f514801e95b and fd7f6fcec07f).** MemberUpdate changed only
    the answering member's peer map and directory (no raft membership
    change, no forwarding, cached peer channels kept the old address,
    lost on restart). MemberRemove of a learner only dropped local
    entries (it proposed a change only for a voter), so the learner
    stayed in raft membership and version gates kept asking it.
    - [ ] raft: `MembershipChange::RemoveNode` and `SetNodeAddr`
      (appended), applied on the leader (`RemoveVoters` without retain
      for a voter, `RemoveNodes` for a learner; `SetNodes` for an
      address); forwarded from a follower as the others are. An older
      leader cannot decode them and the change fails with its error.
    - [ ] Peer routes and the member directory follow the committed
      membership on every member (a task on raft metrics): addresses
      from `BasicNode`, learners from the voter set, members that left
      dropped; so a change made through any member, and a restart with
      an old `--initial-cluster`, see the same members.
    - [ ] Cached peer channels (raft network, forwarder) redial when the
      member's address changes.
    - [ ] MemberRemove/MemberUpdate of an unknown id: `etcdserver: member
      not found` (NotFound); MemberUpdate to another member's URL:
      `etcdserver: Peer URLs already exists` (FailedPrecondition).
    - [ ] Test (real binaries, 3 members): remove a learner through a
      follower: gone from every member's MemberList; update a member's
      peer URL through a follower, restart it on the new port: writes
      reach it; restart another member (its --initial-cluster still old):
      still reaches it. Docs (03-deploy membership), CHANGELOG.

99. **Review: 5 minor findings (#227).**
    - [x] Range/Txn/forwarded reads with `keys_only` and
      `sort_target=VALUE` read values from the store, sort, then drop
      them (`range_options::store_keys_only`); unit test with values
      ordered unlike keys.
    - [x] Election Observe ends when its client goes, also while waiting
      on an event or a range (`select!` on `tx.closed()`); test drops an
      empty and a held election's streams on a quiet store and sees the
      event receivers released (`MvccStore::subscriber_count`).
    - [x] `--wal-segment-bytes 0`: WalLogStore counts segments at the
      size Wal makes them (`raft_wal::MIN_SEGMENT_BYTES`), so
      `--wal-max-bytes` still bounds it; test.
    - [x] `fastetcd_runtime_schedule_delay_max_seconds` cannot move back:
      a new maximum is stored and published under a lock; concurrent test.

100. **Forced migration keeps the old raft state (#209, finding
    365ef68c637f).** `fastetcd-migrate --force` removed only
    `fastetcd.redb`; `wal/` and `snapshots/` of the old store stayed.
    - [x] Import into `fastetcd.redb.migrating`; when whole, move the old
      data file, `wal/` and `snapshots/` aside as `*.replaced-<secs>`
      and rename the import into place (`install` in migrate's lib).
    - [x] Test: `round_trip::a_forced_migration_moves_the_old_raft_state_aside`
      (refusals leave the dir untouched; old key gone after).
    - [x] e2e: `tests/migrate_e2e.sh` runs the member with
      `--snapshot-count 20`, writes, compacts, snapshots, stops,
      migrates `--force`, restarts twice.
    - [x] sc-build: workspace (9e27280, passed) + `tests/migrate_e2e.sh`
      (passed); the same e2e on the old migrate fails (3 old keys replay).

101. **Offline backup misses WAL-only writes (#210, finding
    76dc21f6cb5f).** `fastetcd backup` copied `fastetcd.redb`, durable
    only as of its last checkpoint; restore moves the WAL aside.
    - [x] `admin::catch_up_from_wal`: openraft over the member's WAL and
      state machine, no peers, elections/heartbeats off; sole voter
      applies its whole log (elects itself if it was not leader), others
      up to their saved committed index; refuses a node id that is not a
      member. `cmd_backup` runs it before the copy.
    - [x] Test: `apply_replay::an_offline_backup_after_sigkill_holds_every_acknowledged_put`
      (SIGKILL after 100 puts, data file behind, `fastetcd backup`,
      `fastetcd restore` into a new dir, start, all 100 there).
    - [x] sc-build workspace (f2c91ba, passed); negative control: the old
      backup held revision 12 of 101 acknowledged.
    - [x] The upgrade safety backup (`backup_before_version`) copies the
      data file before the WAL replays too: filed as #231 (proposed).

102. **Downgrade ENABLE/CANCEL (#202): waiting on the owner.** A
    replicated target has to be a new bincode log variant, which only
    1.43+ members can decode, so ENABLE could accept only targets
    >= 1.43. Every gate today is <= 1.41, so it would hold nothing until
    a 1.44+ gate exists. Asked on the issue: build now / close as not
    planned (recommended) / hidden reserved key. No code yet.

103. **Raft transport ignores replicated member addresses (#211, finding
    77b6d12bfcd4; with #208's 0f514801e95b).** The transport, forwarder
    and MemberList used a local map seeded from `--initial-cluster` and
    changed only by the local Cluster RPC, so a member added on another
    node, or on this one before a restart, has no route here.
    - [x] `GrpcNetwork` dials the `BasicNode` addr openraft hands it
      (the replicated membership); the peers map only when it is empty.
    - [x] `membership_sync`: on start and on every membership change,
      routes and the member directory follow the applied membership
      (a member that left loses its route and row; learner flag).
    - [x] `WriteForwarder` redials when a member's address changes.
    - [x] MemberUpdate replicates the address (`SetNodes`, forwarded to
      the leader as `MembershipChange::SetNodeAddr`); NotFound for an
      id not in the membership.
    - [x] Tests: in-process (member added on the leader, a different
      original voter leads, it replicates to the new one; routes and
      MemberList on every member; MemberUpdate through a follower);
      e2e `tests/member_routes.sh` (real binaries, etcdctl member add,
      move-leader, restart with unchanged flags).
    - [x] sc-build workspace (769fd22, passed, no warnings) +
      `tests/member_routes.sh` (7ab4458, 12/12); the same script on the
      pre-fix efdd964 fails 8/12 (n4 never gets a write under another
      leader or after the restarts; only n1 lists it). Found #232
      (joining member's id), #234 (voter MemberAdd races its learner add).
    - Item 98 (#208): `SetNodeAddr`, routes/directory following the
      membership, redial and MemberUpdate's NotFound are done here; left
      for #208: `RemoveNode` (learner removal, fd7f6fcec07f), NotFound on
      MemberRemove, `Peer URLs already exists` on MemberUpdate.

104. **Two store findings (#212).**
    - [x] 839965788fbf: LeaseGrant of an id that exists replaced its
      record (TTL, deadline) with no check of its keys. Refuse it at
      apply, `Refusal::LeaseExists` (appended; etcd's `etcdserver: lease
      already exists`, FailedPrecondition), and in the leader's precheck;
      an auto-allocated id skips any lease that exists.
    - [x] 9078e0ee4fdf: `range_events_until` checked the compact
      revision before taking its engine snapshot, so a compaction in
      between let a replay succeed with a deleted key's history gone.
      Take the snapshot and revisions as one `read_view`, and refuse a
      compacted start in that view.
    - [x] Tests: duplicate grant with another TTL (refused, record kept,
      by a user without access to the lease's keys through gRPC);
      a replay held inside its snapshot while a compaction removes a
      deleted key returns Compacted.
    - [x] sc-build workspace (9a424ab, passed, no warnings); negative
      control: the four tests on the fix reverted (wip/212-negative,
      3d157a4) all fail. Release 1.43.1.

105. **A snapshot install kept keys at or above 64 0xFF bytes (#213,
    finding 8494731e320d).** It cleared each table with
    `DeleteRange [b"", [0xFF; 64])`, which is not the end of the byte
    keyspace: an index entry of a key of 64 0xFF bytes (or longer with
    that prefix) absent from the snapshot survived, its records gone.
    - [x] `BatchOp::ClearTable` / `WriteBatch::clear_table`: redb
      `retain(false)`; write-behind layers hold it as an unbounded range
      delete (`(start, None)`), and flush it as one.
    - [x] The install's table clears and `AuthTables::replace_into` use it.
    - [x] Tests: `snapshot_install::an_install_clears_keys_at_and_above_64_ff_bytes`;
      conformance `clear_table_removes_every_key` (redb, write-behind;
      commit durable and not, commit_stream).
    - [x] sc-build workspace (ce9fcef, passed on its rerun: the first run's
      one failure was #236's checkpoint-stall flake, unrelated); negative
      control: the install test on the old bound (1fe8e3e) fails with
      `missing KvRecord` for the 64 0xFF key. Release 1.43.2.

106. **RoleGrantPermission appended (#214, finding d7b5308df357).**
    Granting READ on a key/range a role already had READWRITE on added
    a second permission; any covering one allowed the access, so the
    downgrade did nothing. etcd replaces the type for an identical
    key and range_end.
    - [x] `StoredRole::grant`: replace every permission with the same
      key and range_end by the new one (duplicates collapsed), else
      append.
    - [x] Roles stored with duplicates before the fix: read with the last
      grant of a key/range winning (`StoredRole::effective`), in authz
      and in RoleGet, so no migration is needed.
    - [x] Tests: storage (grant over a grant, stored duplicates); gRPC:
      READWRITE then READ on the same range refuses Put and DeleteRange
      at once, Range still allowed, RoleGet shows one READ.
    - [x] sc-build workspace (0f916b5, passed, no warnings); negative
      control: the storage and gRPC tests with grants appended again
      (ddc206c) fail (READWRITE and READ both kept; the put after the
      downgrade succeeds). Release 1.43.3.

107. **Lease key range for i64::MAX and negative ids (#215, finding
    fb3adfe70c94).** `lease_keys_bounds` took the successor of the
    8-byte prefix as a signed i64, but the table orders raw bytes:
    i64::MAX got an unbounded end (every negative lease's keys too),
    -1 an end of 0, below its start.
    - [x] Successor as a u64 over the encoded bits; unbounded only for
      0xFF..FF (-1).
    - [x] Tests: bounds for 0, 1, i64::MAX, -1, i64::MIN, -5; store:
      revoke and TTL-with-keys for -1, i64::MAX and a negative lease
      leave the others' keys; gRPC authz: revoking the i64::MAX lease
      is not judged by a negative lease's keys, and revoking -1 is.
    - [x] sc-build workspace (e02c3f1): the first build failed both runs
      on #237's MoveLeader test, which fails about 1 run in 5 alone on
      52fab2c too (4/20; e02c3f1 5/20); the rebuild passed, no warnings.
      Negative control: the three tests with the signed successor
      (976f438) fail. Release 1.43.4.

108. **Lock, Campaign and Observe miss a snapshot's deletes (#216,
    finding 5bbfa8faa667).** They follow the event broadcast and re-read
    only on a matching DELETE or `Lagged`; a raft snapshot install
    changes the store and broadcasts nothing, so a predecessor deleted
    inside the snapshot was waited for forever, and Observe kept
    following a leader that was gone.
    - [x] `MvccStore::installs()`: a watch counter every install (and
      `reload_write_state`) bumps, after the reload.
    - [x] `wait_deletes` and `observe` re-read on an install or on a
      batch whose revision is not the successor of the last seen;
      Observe does not repeat a leader value it already sent.
    - [x] Watch streams resync on an install too (they waited for the
      next write's revision gap).
    - [x] Tests (gRPC, one member, a snapshot installed under it with no
      write after): a waiting Lock gets the lock; a waiting Campaign
      wins and Observe moves to it; a Watch on the deleted key gets the
      delete.
    - [x] sc-build workspace (7679b7c, passed first time, no warnings);
      negative control: the two tests with installs never signalled
      (3b772e0) time out (no lock, no election). Release 1.43.5.

109. **A rewrite's failed directory sync left the engine on the old,
    unlinked file (#217, finding 4885dd489d4d).** After the rename, the
    data path names the new file, but the handle was swapped only after
    the directory sync: an error there returned with the old handle, and
    every later write and checkpoint went to an inode no restart opens.
    - [x] The rename is the switch: the new handle is installed at once.
    - [x] A directory sync that fails after it fails closed: the engine
      marks it, and every commit, streamed commit and sync syncs the
      directory first and errors until it succeeds. A refused flush keeps
      its write-behind layers; a failed checkpoint retries and purges no
      WAL (`spawn_checkpointer`), so nothing acknowledged is lost.
    - [x] Test (fault injection on the directory sync): the rewrite, the
      next commit and the next sync fail, the one after succeeds;
      reopened from the data path, the store holds every acknowledged
      write. As first committed (9a22546) it injected 2 failures for 3
      refused calls and failed; it was never run (#218's workspace run
      stopped before the storage crate). Fixed in 951d587.
    - [x] sc-build of 951d587: storage 126/126, clippy `-D warnings`
      clean, workspace `--no-fail-fast` 676 pass, 0 fail (the first
      attempt's 1 failure, `move_leader_hands_leadership_to_the_target`,
      is multinode timing, seen in #218's runs too). Negative control
      (old order: sync, then switch, on a throwaway branch):
      the write after the failed sync is accepted, onto the unlinked
      file.

110. **A large lease TTL panicked the lease expiry worker (#218, finding
    d103e96b1b1d).** LeaseGrant took any positive TTL; the leader's
    lessor added it to an `Instant` unchecked (promote, effective
    deadline, renew), so `i64::MAX` s panicked the sweeper task for good
    (no lease expired again) and, in promote, poisoned the RAM-deadline
    mutex. The lease is persisted, so every new leader repeated it.
    - [x] LeaseGrant above etcd's `MaxLeaseTTL` (9e9 s) is refused
      before proposing: `OutOfRange`, `etcdserver: too large lease TTL`
      (etcd's `ErrGRPCLeaseTTLTooLarge`). Apply is unchanged (a
      mixed-version cluster applies the same).
    - [x] Lessor deadlines use checked arithmetic; a persisted TTL above
      the maximum is held at the maximum (never expires in practice).
    - [x] Tests: `lessor` unit test (`deadline` at i64::MAX, cap,
      negative); `lease_ttl_max.rs` (refusal and the maximum accepted;
      promotion, TimeToLive, renew and expiry with an i64::MAX lease
      logged directly; the sweeper keeps expiring 2 s leases beside it).
    - [x] sc-build of 421b9c8: clippy `--all-targets -D warnings` clean
      (after #239: two lints #211 left on main); 727 tests pass, and
      the 5 failures are all in `multinode_fastpath`, differing between
      the two runs (leaderless moments under load; #171). That file
      alone at 421b9c8: 16/16. Negative control: `lease_ttl_max` against
      the old unchecked deadlines (15f31a5, branch since deleted)
      panics in `Instant + Duration` in both lessor tests, and the
      sweeper test's 2 s lease never expires.

111. **The startup stall check never fired (#219, finding d4d61f840472).**
    `StartupStatus::sample` summed process-wide `rchar`/`wchar` and CPU
    ticks; reading `/proc/self/io` and `stat` moved `rchar` itself, so
    every 2 s sample differed and `/livez` never failed for a stuck
    start. Probe handling and runtime CPU counted too.
    - [x] `startup::spawn_monitor`: the early listener and the sampler on
      a thread of their own (current-thread runtime); the sample is the
      sum over `/proc/self/task/*` except that thread. After install,
      each request runs on the main runtime (`Handle::spawn`).
    - [x] `Startup::with_timing(stall, sample_every)` for tests;
      `StartupReport` carries its stall.
    - [x] Test `startup_stall.rs` (its own binary, so nothing else in the
      process moves): with the real sampler and listener and a 3 s
      stall, a start doing nothing fails `/livez` (503), a thread reading
      every 300 ms keeps it ok for 9 s, and when it stops the stall is
      seen again.
    - [x] Found by the test (sc-build of 6f4d533 failed it; per-thread
      dump on a build VM): a parked tokio runtime moves `rchar` 8 bytes
      per wake-up (its eventfd), so any change still counted as
      progress. Now within one sample: storage I/O (`read_bytes` +
      `write_bytes`) grows, or `rchar` + `wchar` by >= 64 KiB, or CPU
      by >= 5 ticks, or a repair report; sums that drop (a thread ended)
      are not progress. Unit test with eventfd-sized noise.
    - [x] Negative control (monitor thread counted, 6f4d533 otherwise):
      the blocked start never stalls (since_progress ~150 ms at 12 s).
    - [x] Negative control 2 (any change is progress, fa9edb5
      otherwise): the blocked start never stalls.
    - [x] sc-build of fa9edb5: `startup_stall`, `health_checks`,
      `startup` unit tests, `startup_phases`, clippy `-D warnings`
      clean; workspace `--no-fail-fast` 542 pass, 0 fail.

112. **The pressure reclaim could not rewrite above the high-water mark
    (#221, finding 4475547ca4da).** `reclaim` ended with
    `rewrite_if_due`, whose `rewrite_decision` keeps the copy under the
    high-water mark; at the alarm the store is above it, so the copy was
    never admitted, and redb's in-place defragment often frees nothing:
    the alarm stayed raised after deletes.
    - [x] `pressure_rewrite_decision`: the copy (live + 1/8) plus a
      reserve (1% of the filesystem, >= 1 MiB) fits in
      `fs_available`; >= `--defrag-min-reclaim-bytes` to come back; no
      filesystem probe or `--defrag-free-percent 0`: no rewrite.
      `reclaim` calls `rewrite_under_pressure`; the background rewrite
      keeps `rewrite_decision`.
    - [x] Tests (`background_rewrite.rs`): the decision at 96% of a
      1000 MiB volume (900 MiB file, 20 live): background refuses,
      pressure admits, 8% left (below the 70% clear mark); a copy that
      does not fit, a small volume's 1 MiB reserve, the refusals. On a
      member with a one-byte quota (alarm raised, filesystem with room):
      the background check refuses, `reclaim` rewrites, the file
      shrinks, the keys kept.
    - [x] sc-build of 2bb0ba6: `background_rewrite` (4), `space_alarm`
      (4), `space` unit tests (10), clippy `-D warnings` clean; workspace
      `--no-fail-fast` 544 pass, 0 fail. Negative control (reclaim
      calling `rewrite_if_due`): the member test fails, no rewrite. In
      this harness the in-place defragment alone shrank the file (101 ->
      17 MB), so the rewrite counter is what tells them apart; the
      finding's numbers are the unit test's.

113. **Backups miss promotions and joins before a restart (#225,
    findings 0f2d8cb9a20f, e024cbc14cd8).** The scheduler's membership
    fingerprint hashed node ids only (a promotion left it unchanged), and
    on a restart it adopted the current fingerprint as the newest
    backup's (a join while down looked like no change). Recovery's
    lone-member check trusted that backup and `--initial-cluster`.
    - [x] `MembershipRoles` (voter sets per configuration, learners),
      read from `mvcc_meta`'s stored membership, the same bytes a backup
      dumps; `Scheduler::{resume, tick}` compares against the roles the
      backup holds (the header's, after `take`; the newest file's on a
      restart). `spawn` no longer takes the raft handle.
    - [x] Roles in a trailer after the tables (`FEBKROL1` footer), no
      format bump: bincode readers (1.43.5 and older) decode header and
      tables and ignore it. No trailer = unknown roles = backed up again.
    - [x] Recovery: `durable_membership` (raft crate) reads the newest
      membership from the WAL (read-only `read_history`) and the newest
      snapshot meta; another member refuses, an unreadable WAL refuses.
    - [x] Tests: `backup_schedule.rs` (promotion and joint step with no
      KV write; a join before a restart; a restart with no change takes
      none), `backup` unit tests (due() roles, trailer round trip and the
      old decode), `corruption_recovery.rs` (join in the WAL refuses, in
      a snapshot refuses, joined then removed restores).
    - [x] sc-build of a08f220: `backup_schedule` (2), `corruption_recovery`
      (13), `snapshot_restore` (2), `backup` unit tests (2), clippy
      `-D warnings` clean; workspace `--no-fail-fast` 550 pass, 0 fail
      (the job's first attempt failed only `lease_clock_step`, unrelated:
      #245). Negative controls, each old behaviour patched back in on the
      build VM: ids-only comparison fails the promotion test; adopting the
      current membership at restart fails the restart test; no WAL/snapshot
      check fails the two join refusals.

114. **`lease_clock_step` flakes: TimeToLive 0 of a 3 s lease (#245).**
    Lease 2 is the 1970-clock grant (ids: 1 warm, 2 past, 3 future). On
    the leader TimeToLive counts from the grant's apply on the monotonic
    clock (`Lessor::time_to_live`); a wall-clock reading would answer
    about -1.7e9 for it, never 0. So 0 means over 2 s passed between that
    apply and the check (the future grant, the logged grant, three puts):
    a test margin, not a lease bug.
    - [x] Each lease's TimeToLive is checked right after its own grant,
      with the lower bound `TTL - ceil(elapsed)` (floored at 0) from the
      time measured; still fails a wall-clock reading either way.
    - [x] sc-build of 39a152d: clippy `-p fastetcd-server --all-targets
      -D warnings` clean; `lease_clock_step` passed 15 of 15 runs.
      Negative control (the leader's monotonic path disabled in
      `Lessor::time_to_live`, so TimeToLive reads the persisted deadline):
      fails at once with `lease 2: TimeToLive -1795342854`, confirming a
      wall-clock bug could not have produced the 0 seen.

115. **Secret scan: 2 findings at 885c4c2 (#246, stormcentral#1679).**
    Both false positives, reproduced with the pinned gitleaks 8.30.1
    (`gitleaks dir .`): `curl-auth-user` matched from the `curl` in
    `rolling_upgrade.sh`'s `metric()` (line 99) to `--user root:rootpw`
    four lines on (the rule spans up to 5 lines, so the line's
    "not a secret" comment, on line 103, did not count); `generic-api-key`
    took `test_container.sh`'s base64 of `/storm-test/` for a key.
    Fixed in the tests rather than allowlisted (sessions-CLAUDE.md,
    "Test secrets"); no `.gitleaks.toml`.
    - [x] `rolling_upgrade.sh`: root's and alice's passwords are made per
      run (`od` of `/dev/urandom`), none committed.
    - [x] `test_container.sh`: the range's key and range end are
      base64-encoded at run time.
    - [x] `gitleaks dir .` (8.30.1, default rules): no leaks found.
    - [x] sc-build of 090cd98: `tests/test_container.sh` (job d242555029)
      short 7/7, medium 7/7, long 3/3, no keys left under /storm-test/
      (the run-time-encoded range answered a plain count-only header);
      `tests/rolling_upgrade.sh v1.43.4 tree` (job 4dcee7e7b8) every
      check ok: root logs in, alice reads /app/x and is denied /secret/s
      with the generated passwords, 323 writes acknowledged, 0 missing.

116. **A key's Version after a compaction (#220, found by etcd's
    robustness suite).** A put's version was the open generation's
    surviving revision count (`KeyIndex::record_put`), and compaction
    drops revisions below the compact revision, so every put after a
    compaction stored a version too low (etcd counts puts per generation).
    Also hit migrated keys: `fastetcd-migrate` keeps etcd's version but one
    revision, so the next put was version 2. Plan (the issue's recommended
    option, no index format change):
    - [x] storage: with the marker set, a put's version is the key's live
      record's version + 1 (1 when it opens a generation); without it, the
      old count, so members and log replays agree. Marker
      `mvcc_meta/put_versions`, set by `MvccStore::apply_put_versions`,
      carried by snapshots (taken from the snapshot on install).
    - [x] raft: `FastetcdLogEntry::PutVersions` (appended last), applied as
      above, answers as a Noop.
    - [x] server: a leader proposes it once every member answers as 1.44 or
      later (`put_versions::follow`, strict gate); downgrade floor 1.44;
      persisted-requests dump skips it.
    - [x] tests: storage (compaction then put, migrated-style key, old rule
      without the marker, snapshot carries it), server (cluster proposes
      it; version after compact over gRPC).
    - [x] docs (00-design, 03-deploy: keys already stored keep a too-low
      version until deleted; upgrade/downgrade), CHANGELOG, release 1.44.0
      (3eb2654).
    - Found while testing: the multinode harness's peer service had no log
      progress, so it answered `ConfirmLeader` as Unimplemented (a member
      older than 1.10) and no version gate could pass there; it now serves
      it, as main's does (6da7c17).
    - [x] Negative control (wip/220-negative-control, apply keeping the old
      count): the storage tests read 3 for 4 and 2 for an imported 6; the
      3-member test reads version 3 on a member, the real-binary test 3.
    - Also from the harness fix: with the start-revision gate passing there
      too, `three_node_cluster_replicates_via_grpc_transport` sees its first
      write at revision 2, as production (#160); its assert updated (10a1596).
    - [x] sc-build of 10a1596: clippy `--workspace --all-targets -D
      warnings` clean; workspace `--no-fail-fast` 557 pass, 0 fail, incl.
      the 4 storage tests, `put_versions` (real binary: compaction, Compare,
      restart), the 3-member test, the 1.44 floor.

117. **clientv3 loops on a watch at a compacted revision (#222, found by
    etcd's robustness suite).** A create below the compact revision was
    answered by one response, `created` + `canceled` + `compact_revision`
    + a `cancel_reason`; clientv3 (`addSubstream`) takes a created-and-
    canceled response with a reason as a failed create, reconnects and
    asks again, for ever. etcd sends the created acknowledgement, then a
    cancel with `compact_revision` and no reason (`sendLoop`), which
    clientv3 delivers as `ErrCompacted`.
    - [ ] watch.rs: a compacted create is acknowledged (`created`, not
      canceled), then cancelled with `compact_revision` and an empty
      reason; the replay and resync cancels for compaction leave the
      reason empty too (logged instead). Cancels for unreadable history
      keep theirs (no compact revision).
    - [ ] tests: watch_grpc (two responses, the shape), watch_lag (empty
      reason); `tests/clientv3_compacted.sh` with clientv3 v3.6.11: a watch
      at a compacted revision gets `ErrCompacted` once and its channel
      closes, the client does not re-create it.
    - [x] watch.rs and tests above (7130b54).
    - Found by the clientv3 test's control: a watch *from* the compact
      revision was refused too. The replay asks storage for events after
      `start - 1`, and `range_events_until` refused any bound below the
      compact revision; it now refuses only when `start_rev + 1` is below
      it (d4129de; storage and watch_grpc tests).
    - Negative control (wip/222-negative-control, the old watch.rs):
      clientv3 v3.6.11 closed the watch with the reason string as its
      error, not `ErrCompacted` (`CompactRevision` 0), so the caller sees
      no compaction and retries the same revision; the script fails.
    - [x] docs (00-design, 02-testing), CHANGELOG.
    - [x] sc-build of db5a63e: clippy `--workspace --all-targets -D
      warnings` clean, workspace `--no-fail-fast` 559 pass, 0 fail;
      `tests/clientv3_compacted.sh` (clientv3 v3.6.11): `ErrCompacted`
      with compact revision 3, the channel closed after it, the watch from
      the compact revision got 2 events from 3. Release 1.44.1 (f2b5014):
      builds `--locked`, `fastetcd --version` 1.44.1.

118. **`move_leader_hands_leadership_to_the_target` fails about 1 run in 5
    (#237, P1).** MoveLeader 1 -> 2 times out ("leader transfer took too
    long", 8 s) where it normally takes 0.1–0.4 s; same rate before and
    after #215 (4/20 on 52fab2c, 5/20 on e02c3f1). Test timing or a real
    stall in the transfer: to find out first.
    - [x] Debug logs for each transfer step with its elapsed time, the
      leader's state in the timeout's reason; the test takes `RUST_LOG`
      (d41e6f3).
    - [x] Diagnose. Alone on a quiet build VM: 20/20 pass (60–300 ms).
      Under load (4 copies at once, 8 busy loops on 8 cores, 10 rounds):
      10 of 40 fail. In a failing run the transfer read the leader's last
      log id T1-N1-14, but the leader and member 3 then held T1-N1-15, so
      both refused the target's votes "by last_log_id"; an ordinary
      election 1.8 s later went back to member 1 and the transfer timed
      out. Entry 15 got past the hold: the proposer checked it when it took
      a proposal from its queue, then waited for its in-flight slot and
      proposed after the transfer had read the log. A real MoveLeader bug
      under load, not only test timing.
    - [x] Fix: the proposer takes the hold (read) right before
      `client_write` and keeps it until answered, so the transfer's hold
      waits for every proposal in flight (bounded by its deadline); the
      transfer re-reads the leader's last log id after the quorum accepted
      and, if it moved (an entry proposed outside the proposer: lease
      expiry, compaction), waits for the target again before asking it.
    - [x] Regression check: the same loaded 40 runs on 92dea95 (the fix):
      40 pass, 0 fail (before, 43dae49: 30 pass, 10 fail), slowest
      transfer 2.3 s; the log re-check never fired in this test (no lease
      or compaction), so the proposer change is what fixed it. sc-build of
      25472cd: clippy `--workspace --all-targets -D warnings` clean,
      workspace `--no-fail-fast` 559 pass, 0 fail. Release 1.44.2
      (a140de1): builds `--locked`, `fastetcd --version` 1.44.2.

119. **Flaky `a_stuck_fsync_or_checkpoint_says_which_it_is` ("the
    checkpoint never returned", #236, P3).** Its last two loops share one
    10 s deadline (wait for a checkpoint in flight 1 s, then for none in
    flight); on a loaded VM the first can use most of it, and "none in
    flight" may also be missed if another checkpoint has started. Test
    only.
    - [x] Measured under load: the old test passed 40/40 with 8 busy loops
      (3129495) and 40/40 with 4 busy loops + 3 `dd conv=fsync` writers.
      Not reproduced. The issue's "next checkpoint starts at once" does not
      hold either: after a 2.5 s checkpoint the next waits 4x that
      (`CHECKPOINT_PACE`). So the likely cause is one checkpoint (2.5 s
      delay + a real fsync) outlasting the shared 10 s on a busy host.
    - [x] The second wait has its own 30 s deadline and waits for the
      checkpoint seen in flight to end (`checkpoints` rises past its value
      then); any checkpoint in flight after it must be newer (296156d,
      3a45d7a).
    - [x] The new test under both loads: 40/40 each; sc-build of 3a45d7a:
      clippy `--workspace --all-targets -D warnings` clean, `fastetcd-raft`
      98 pass, 0 fail. CHANGELOG. No release (test only).

120. **MemberAdd of a voter fails "already undergoing a configuration
    change" (#234, P3).** Seen once in `member_routes.sh` (#211): a voter
    `member add` about a second after a 3-member cluster was healthy
    failed `Unavailable` from the leader's own `change_membership` (no
    forwarding prefix), committed membership at index 0, the effective one
    at index 4. The issue's reading (promoted before the learner's entry
    committed) does not fit openraft 0.9: `add_learner` answers after its
    entry is applied, and the committed membership moves on commit. So
    reproduce before fixing.
    - [x] `tests/member_add_voter.sh`: fresh 3-member clusters, a voter
      added through n1 and through n2 as soon as all are healthy. On
      5672516: 3 of 16 adds failed, each with the effective membership one
      entry past the committed one (index 2 vs 0, 5 vs 4).
    - Cause: openraft's `RaftCore::change_membership` checks "in progress"
      against the serving member's own membership state before it checks
      leadership (`write_entry`). A follower that had the learner's entry
      but not yet its commit refused the promotion with `InProgress`,
      which is not `ForwardToLeader`, so it was never forwarded.
    - [x] Fix (0b8d802): `ServerState::propose_*` forward to the known
      leader at once; `network::change_membership_waiting` retries
      `InProgress` on the leader for up to 5 s (the leader's handler of
      forwarded changes uses it too); a voter MemberAdd on a follower waits
      until its membership view holds the new learner before computing the
      voter set. The stale-view voter set in general is #252.
    - [x] `voter_adds_and_removes_through_followers_in_quick_succession`
      (multinode_grpc): coverage only, it also passed 5/5 on the old code
      (the in-process harness did not open the window).
    - [x] Verify: `tests/member_add_voter.sh`, 20 rounds: the fix
      (0b8d802) 0 of 40 adds failed (8 rounds before: 0 of 16); 5672516
      2 of 40 (8 rounds before: 3 of 16). sc-build of 0b8d802: clippy
      `--workspace --all-targets -D warnings` clean; multinode_grpc (10),
      cluster_maintenance (6), authz_admin (8), multinode_fastpath (16)
      pass. CHANGELOG, 03-deploy § Membership changes go to the leader.
      Release 1.44.3.

121. **A member started after `member add` runs under another raft id
    (#232, P3).** `MemberAdd` gives the id FNV-1a(first peer URL); a member
    started with `existing` took FNV-1a(`--name`), so 05's "Add it back"
    procedure started a member the membership did not have unless
    `--node-id` was passed. Fix, without asking the peers (equivalent:
    `MemberAdd` records the hashed URL as the member's address):
    - [x] `node_id::resolve`: `--node-id`; `new` -> name; `existing` with
      its own durable raft membership (WAL/snapshot) -> the member at its
      advertised peer URL, else the name id (in it, or not, warned); with
      no raft state -> FNV-1a(advertised URL), `MemberAdd`'s id. A data
      file with no membership, or a WAL that cannot be read: by name.
    - [x] The `--initial-cluster` entry at the member's own URL is the
      member (`node_id::of_listed`): routes, directory, recovery's member
      count, fsck. Unit tests.
    - [x] `tests/member_join.sh` (etcdctl 3.5.17): add n4, start it without
      `--node-id`, its id, a write, promote; restart; `member update` to a
      new URL and restart there.
    - [x] Docs: 01 (`--node-id`), 03 (Multi-node), 05 (Add it back).
    - First run of the script (9f35e09): steps 1-3 passed; step 4 failed.
      n4 was stopped right after `member update`, before it had the
      change, so its own membership still had the old URL and it fell back
      to its name. Matching by URL is not enough for restarts. Control on
      1.44.3: n4 ran as its name hash (3 id checks failed); it still served
      and was promoted, since nothing checks the id replication reaches.
    - [x] The id is recorded in `<data-dir>/member_id` (hex, written
      atomically) and used first on later starts (`--node-id` still wins);
      not recorded for a `--name` id the membership lacks.
    - [x] sc-build of f8d75b5: `tests/member_join.sh` 7/7 (n4 runs as the
      id `member add` printed, serves, is promoted; keeps it after a
      restart and at a new URL after `member update` while down); control
      on 1.44.3 (0f75b98): 3 failed, n4 ran as its name hash. clippy
      `--workspace --all-targets -D warnings` clean; workspace
      `--no-fail-fast` 564 pass, 0 fail. Release 1.44.4.

122. **Upgrade safety backup omits acknowledged writes held only in the
    WAL (#231, P3).** `backup_before_version` copied `fastetcd.redb` before
    the WAL replays; after a kill the data file is durable only to its last
    checkpoint, and `restore` moved the WAL aside. The issue's recommended
    option, which keeps "nothing of the new version writes before the
    backup":
    - [x] Copy `wal/` beside the backup (`<backup>.wal/`, into a `.tmp`
      dir then renamed), counted in the space check and rolled off with
      it; a non-empty WAL counts as data (a data file at revision 0 can
      have writes in its WAL).
    - [x] `fastetcd restore` of a raw data-file backup puts its `.wal/`
      back as `wal/`, so the next start replays it as a restart would.
    - [x] `tests/upgrade_backup_wal.rs` (real binary): puts with
      checkpoints held off, SIGKILL, an older version stamp, a start with
      `--upgrade-backup`, restore into a new dir, every key there.
    - Test fixes on the way: the backup name sanitises `-` (the fake stamp
      is `0.0.1`); with checkpoints held off the checkpointer makes none at
      all, so the case with a checkpointed write gets it from a first run
      stopped cleanly (SIGTERM checkpoints on the way out). Two cases:
      writes checkpointed then WAL-only puts; WAL-only puts on a data file
      at revision 0.
    - [x] Control (old admin.rs, the same test, 3 runs): after restoring the
      safety backup 1 of 21 keys is there (the 20 WAL-only writes lost);
      at revision 0 no backup is taken. Fix (f70bda1): both cases pass 5/5
      (and 4/5 on c0edb9b, the miss being the first-run checkpoint the
      SIGTERM now makes sure of); clippy `--workspace --all-targets -D
      warnings` clean; workspace `--no-fail-fast` 0 fail. Docs 05, 04, 01;
      CHANGELOG. Release 1.44.5.

123. **Leader retries replication to a down member about every millisecond
    (#226, P3).** openraft 0.9 waits between attempts only after
    `RPCError::Unreachable` (`RaftNetwork::backoff`); `GrpcNetwork` reported
    every transport failure as `Network`.
    - [x] `GrpcNetwork`: a dial that fails and a call failing `Unavailable`
      (refused, lost: it never reached the handler) are `Unreachable`;
      anything else stays `Network`. `backoff()`: 100, 200, 400, then
      500 ms (openraft's default), reset by openraft on a success.
    - [x] `crates/raft/tests/network_unreachable.rs`: a member nothing
      listens for is `Unreachable`, twice; the backoff's steps.
    - [x] `tests/replication_backoff.sh` (real binaries, etcdctl): stop a
      follower, at most 25 replication errors in 5 s; restarted, it serves
      a new write within 3 s.
    - First run of the script: the control (1.44.5) passed too, 14 errors
      in 5 s for a stopped follower: a member behind a connection already
      made was paced by tonic's reconnects. The issue's case (#208) is a
      member never dialed: the script now adds a learner at a URL nothing
      listens on.
    - [x] sc-build of d4be575: the script 0 failed (the learner 10 errors in
      5 s, a stopped follower 10, restarted it serves a write in 158 ms);
      control on 1.44.5: the learner 88,515 errors in 5 s (failed), the
      stopped follower 13. sc-build of 865cdac: clippy `--workspace
      --all-targets -D warnings` clean, workspace `--no-fail-fast` 567
      pass, 0 fail. 03-deploy, CHANGELOG. Release 1.44.6.

124. **A spurious watch "revision gap" at every new store's first write
    (#223, P3).** `StartRevision` (#160) moves a new store from 0 to 1 with
    no event batch; the watch forwarder (and Lock/Campaign's `next_batch`)
    rely on revisions advancing only with batches, so a stream subscribed
    at 0 saw the first write's batch at 2 as a gap: a WARN and a needless
    resync on every member.
    - [x] `apply_start_revision` sends an empty batch at revision 1 when the
      store moves (nothing is sent to watch clients for it; `next_batch`
      reads it as a batch without the key's delete), so the rule holds.
    - [x] Tests: storage (the empty batch at 1, then the write's at 2;
      nothing when applied again); server `watch_first_write.rs` (a watch
      on a new store gets the first write at 2, no resync).
    - [x] Control (old store.rs, `watch_first_write`): the stream resynced
      once (the gap). Fix: passes. sc-build of afff73a: `watch_first_write`
      and `put_versions` 5/5 each; clippy `--workspace --all-targets -D
      warnings` clean; workspace `--no-fail-fast` 0 fail. CHANGELOG.
      Release 1.44.7.
    - Found on the way: `put_versions` (#220's test) restarted its member
      on the same data dir without waiting for the first to exit (drop
      only starts the kill); once in a full build the restart found the
      file held and exited. It now kills and waits (afff73a).

125. **Downgrade ENABLE/CANCEL (#202).** The decision asked on the issue
    (2026-11-21, close as not planned recommended) was never answered;
    asked again 2026-11-25, `stormcentral wait-owner` refused it: a `gap`
    is session work (#1680). Built as option 1:
    - [x] storage: `mvcc_meta/downgrade_target` (text) and
      `downgrade_used`, RAM copies, from installed tables;
      `apply_downgrade_target(Option)`.
    - [x] raft: `FastetcdLogEntry::DowngradeTarget(Option<String>)`
      (appended last). `MembersAtLeast::held_by(mvcc)`: closed
      (`GateError::Held`, and `passed()` false) while a target older than
      its version is set; every gate (nested txn, start revision, put
      versions, cluster id, lessor RAM renewals) is held by its store.
    - [x] server: ENABLE (VALIDATE passes, target >= 1.45.0, none set,
      every member >= 1.45 via `downgrade_gate`), CANCEL (etcd's no
      inflight job), `Status.downgrade_info`, a 1.45 floor once used, the
      leader clears a target every member runs (`downgrade::follow`).
      `ServerState::this_version` so tests run as a newer version: on
      1.45.0 itself no target is valid.
    - [x] tests: storage (set/clear/reopen/install), raft (`holds`),
      downgrade unit (`check_enable`, `finished`, floor), integration
      `downgrade_target.rs` (refusals, ENABLE, info, a held and an open
      gate, the floor, CANCEL, the leader's clear).
    - [x] docs: 03-deploy Downgrades, 00-design, README.
    - [x] sc-build of b474ba8: clippy `--workspace --all-targets -D
      warnings` clean; workspace `--no-fail-fast` 576 pass, 0 fail (the
      gateway test's ENABLE/CANCEL codes updated: 9, not "unknown action").
      Not run: ENABLE across several members (the entry replicates as any
      other; `downgrade_gate` asks every member's version first).
      Release 1.45.0.

126. **#160 reopened: its live proof did not hold (stormcentral#1275).**
    The proof `log:this store starts at revision 1` was checked against
    the *install's* log, not fastetcd's, and the line was only logged by
    the leader's background proposer, which loses to the first write on
    a real node (kube-apiserver writes at once; that path logged
    nothing). The numbering itself was verified in 1.41.
    - [x] storage: `apply_start_revision` logs the line when the store
      moves, on every member, whichever path proposed it.
    - [x] server: `start_revision::follow` logs it on every start of a
      store whose log has held the entry, so a restarted container's log
      shows it too; the proposer's own line is now debug.
    - [x] test `start_revision_log.rs` (real binary): first write → 2
      and the line; restart → the line again.
    - [x] sc-build of 4e9a79b: build, clippy `--workspace --all-targets -D
      warnings`, workspace tests `--no-fail-fast`: 577 pass, 0 fail, 82
      suites (the new test among them). Release 1.45.1 (1148ba0, tag
      `v1.45.1`): sc-build `--locked` reports `fastetcd 1.45.1`, the new
      test passes. (A first check of 1148ba0 exited 127: my command ran
      `./target/debug/fastetcd`; the VM's target dir is elsewhere.)
    - [x] image requested; shipped with proof
      `api:/api/v1/namespaces/kube-system/pods/etcd-{name}/log?container=fastetcd ~ this store starts at revision 1`
      (static pod `etcd`, container `fastetcd`, stormcos
      deploy/static-pods/etcd.yaml).

127. **#211 reopened: its live proof did not hold (stormcentral#1275).**
    The fix (1.43.0) stands; its proof `log:startup: listening.*version=…1.43.0`
    was checked against the *install's* log (a `log:` proof), not
    fastetcd's, and only named a version, so it could not have shown
    #211's code running.
    - [x] `cluster::follow_membership` logs, at start and on every
      membership change, `routes follow the replicated membership
      (fastetcd#211)` with `members=<id>=<addr>[ learner] …`: what raft
      dials, from the replicated membership.
    - [x] test `membership_log.rs` (real binary): the line at start and
      after a restart.
    - [x] sc-build of 1360ef9: clippy clean; workspace 577 pass, 1 fail:
      the new test, on the log's ANSI styling (fixed, ec93453: clippy and
      the test pass). Release 1.45.2 (702b031, tag `v1.45.2`): `--locked`
      build reports `fastetcd 1.45.2`, the test passes.
    - [x] image requested; shipped with proof
      `api:/api/v1/namespaces/kube-system/pods/etcd-{name}/log?container=fastetcd ~ routes follow the replicated membership \(fastetcd#211\)`
      (the message only: the log is ANSI-coloured, which splits
      `members=`; seen in sc-build of 1360ef9, where the test's first
      version failed on it and nothing else failed, 577 pass).

128. **#195 reopened: its live proof did not hold (stormcentral#1275) —
    owner's decision first.** The suite and adapter (1.42.0) stand as
    verified on build VMs; the proof `log:ready to serve client requests`
    read the install's log, which never carries fastetcd's. No proof form
    can see fastetcd's own log today: `api:` on the pod log answers `null`
    (stormcentral#1805: `Api::call` parses every body as JSON; #160's
    re-ship hit it), the kubelet's `containerLogs` has no JSON mode, and
    the static pod's output is not in `nodes/{name}/proxy/logs/journal`.
    A test suite itself is invisible to every proof form
    (stormcentral#1328). Asked on the issue: (a) wait for
    stormcentral#1805, then re-ship with the pod-log proof (recommended;
    #160 and #211 wait on the same fix), (b) re-ship now with
    `api:/api/v1/namespaces/kube-system/pods/etcd-{name} ~ "ready":true`
    (holds, but shows only that a release carrying 1.42+ runs fastetcd
    ready), (c) close on the build-VM evidence. Nothing built.
    - [x] Queued `--after stormcentral#1805` on (a), as the master asked;
      an owner's (b) or (c) overrides it.

129. **The golden's recipe moves here (#257, stormcentral#1836; master
    approved).** Same shape as rustkube#403's option A: the golden carries
    fastetcd's binaries, the stormd link (phase 3, no stormd input) and
    fastetcd's own config; the static pod is stormcos's content golden's.
    - [x] `deploy/build-golden.sh` → `deploy/build-image.sh fastetcd OUT`
      (x86_64 only, as the stage); `deploy/check-image.sh [STORMCOS]`.
    - [x] Locally against stormcos f7f7ccb: the stage's config rebuilt
      from its own recipe text equals ours value for value; the static
      pods gen-static-pod.py makes from each are byte-identical.
    - [x] sc-build d9f1e0929b (58e3681, stormcos f7f7ccb): `check-image.sh`
      passed in 297 s: 4 files, layout, same bytes twice, refusals, config
      equal to the stage's, etcd.json/etcd.env identical.
    - [x] Hand-off on stormcentral#1836 and stormcos#1659; #257 closed. The
      flip waits on stormcos's content golden carrying etcd.json and on
      stormcentral#1846.

130. **#160 reopened again: `api:` on the pod log answered `null`
    (stormcentral#1275).** The proof form is right; stormcentral's
    `Api::call` parses a text body as JSON (stormcentral#1805). Queued
    `--after stormcentral#1805` to re-ship with the same proof; #195 waits
    on it too and #211's proof will hit it. Nothing to build.

131. **#211 reopened: `api:` on the pod log answered `null`
    (stormcentral#1275, pvetest2, release 14.09 at 1360ef9).** Same cause as
    #160 (item 130): stormcentral#1805. The proof form is right and
    1360ef9 logs the line on every start. Queued `--after
    stormcentral#1805` to re-ship with the same proof. Nothing to build.

132. **#259 (P0): bytes in use fell across a power cut (14.10, 14.13-flowsdn,
    14.14). No key was lost; the figure was wrong.**
    - [x] The failed runs' logs (`bootlog/<install>/pods.log`): the data
      file reopened at its last checkpoint, the WAL replayed to its last
      entry (14.10: 3669 to 4330; 14.13: 4071 to 4548; 14.14: 8009 to 8364),
      and the first in-use walk ran right after, before the replay was in the
      file; it is then kept for minutes. Raft snapshots (the whole database):
      14.10 200,366,246 bytes before the cut, 200,375,174 after; 14.13
      191,885,615 and 191,986,632.
    - [x] The "before" figure was stormcentral's own sum (in use at the
      start + 921,600 per ConfigMap), not a measurement.
    - [x] 13 installs since stormcentral#2051 (12-16 to 12-29) read every key of the
      fill back after the power cut: 0 missing, 0 changed.
    - [x] Fix: `WriteBehind::usage` flushes the layers before the walk. 1.45.3.
    - [ ] Control without the fix fails; full build passes; image requested.
