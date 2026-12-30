# Changelog

## [Unreleased]

### 2026-11-26
- **build:** The fastetcd golden's recipe is now in this repo (#257, stormcentral#1836). `deploy/build-golden.sh fastetcd OUT` (stormcentral's `tree` contract) execs `deploy/build-image.sh`. That builds the three static musl binaries and lays out the stormdbase tree, with `/stormd` linked to the release's stormd, and writes the stage's stormd config, unchanged in value. The static pod is left out: stormcos's content golden generates it from that config. `deploy/check-image.sh [STORMCOS]` checks the tree and that a second build gives the same bytes. Against a stormcos checkout, it also checks that the config and the generated static pod are the stage's. Nodes change nothing until the master flips the registry row.

### 2026-11-25
- **fix:** `put_versions_a_put_after_a_compaction_gets_etcds_version` (#220) waits for the first member to exit before restarting it on the same data directory; it only dropped it, which starts the kill, and a restart that found the data file still held exited before it listened (seen once in a full build). Test only.
- **fix:** `a_stuck_fsync_or_checkpoint_says_which_it_is` no longer flakes with "the checkpoint never returned" (#236). Its wait for the stuck checkpoint to end shared a 10 s deadline with the wait for it to be stuck, which a loaded build VM could use up, and it waited for no checkpoint at all to be in flight. It now waits, on its own 30 s deadline (a checkpoint is 2.5 s of delay plus a real fsync, slow on a busy host), for the checkpoint count to rise past its value when the stuck one was seen, and checks that any checkpoint still in flight is a newer one. Not reproduced in 120 loaded runs (CPU or disk load, old or new test), so the fix removes the shared deadline and the "none in flight" wait rather than a measured cause. Test only.
- **fix:** The multinode test harness serves `ConfirmLeader` as the server does, so version gates (#160's start revision, #220's put versions) pass there; `three_node_cluster_replicates_via_grpc_transport` expects its first write at revision 2, as a real cluster's. Test only (#220).

### 2026-11-23
- **fix:** The secret scan's two findings at 885c4c2 were false positives in tests, and they no longer come up (#246, stormcentral#1679). `tests/rolling_upgrade.sh` makes root's and alice's passwords for each run instead of committing `rootpw`, which gitleaks' `curl-auth-user` matched together with a `curl` four lines up. `tests/test_container.sh` base64-encodes its `/storm-test/` range at run time, which `generic-api-key` had read as a key. `gitleaks dir .` (8.30.1) finds nothing. Test only.

### 2026-11-22
- **fix:** `lease_clock_step` no longer flakes on TimeToLive (#245). Not a lease bug: the leader counts a lease's TTL on the monotonic clock from its grant's apply (a wall-clock reading would answer about -1.7e9 for the 1970-clock lease, not 0); the check ran after two more grants and three puts, which on a slow build VM took over 2 s, so the 3 s lease rightly answered 0. Each lease is now checked right after its own grant, its lower bound allowing for the time measured. Test only.

### 2026-11-21
- **fix:** Backups follow every membership change, and a lone member's automatic restore no longer undoes a join (#225, findings 0f2d8cb9a20f, e024cbc14cd8). The backup scheduler compared only node ids, so a learner promoted to a voter (same ids, same revision) was never backed up while the store was idle, and restoring the newest backup reverted the promotion. On a restart it took the membership *now* to be the newest backup's, so a member added while the process was down was not backed up until the next KV write; recovery, finding only this node in that backup and in `--initial-cluster`, could then restore a two-member node as a lone one and drop its raft state. The scheduler now compares voters per configuration and learners, read from the store as a backup records them; a backup carries them in a trailer (older versions verify and restore it as before, ignoring it), a restart compares against the newest backup's, and one without the trailer is backed up again on the first tick. Recovery also refuses when the node's raft WAL or newest raft snapshot records another member, or the WAL cannot be read. 05-backup-and-recovery.
- **fix:** A store at the NOSPACE alarm can rewrite its data file again (#221, finding 4475547ca4da). The reclaim under disk pressure ends with the rewrite, but it was admitted by the background rewrite's check, which keeps the copy under the high-water mark (80%): a store already above it never rewrote, redb's in-place defragment often frees nothing, so the alarm stayed raised after the keys filling the volume were deleted. Under pressure the rewrite is now admitted when the copy (the live bytes plus an eighth) fits on the filesystem with 1% of it (at least 1 MiB) to spare and at least `--defrag-min-reclaim-bytes` would come back; the background rewrite keeps its high-water check. 04-disk-space.
- **fix:** A start that stalls fails `/livez` again (#219, finding d4d61f840472). The startup sampler read process-wide counters (`/proc/self/io`, `/proc/self/stat`), and its own reads of them moved `rchar` every sample, so a start blocked for good (a device stall under a repair, #138) looked busy and `/livez` kept answering ok instead of failing after 120 s. The early metrics listener and the sampler now run on a thread of their own (`fastetcd-starting`, with its own runtime), and progress is what every other thread does, within one 2 s sample: any storage I/O (`read_bytes`/`write_bytes`), 64 KiB of reads and writes (`rchar`/`wchar`), or 50 ms of CPU. A parked runtime's eventfd wake-ups (8 bytes each) and a thread exiting no longer count. Once the member serves, each metrics-port request is handed to the main runtime as before.
- **fix:** `cargo clippy --all-targets -D warnings` is clean again (#239): the forwarder's per-member client map names its value as a `DialedClient` alias (clippy `type_complexity`), and membership sync lets its guards auto-deref (`explicit_auto_deref`); both from #211.
- **fix:** A lease TTL too large for a monotonic deadline no longer kills lease expiry (#218, finding d103e96b1b1d). LeaseGrant took any positive TTL and the leader's lessor added it to an `Instant` unchecked: a TTL of `i64::MAX` s panicked the expiry sweeper for good (no lease expired again, on this leader or on any later one, since the lease is persisted). A grant above etcd's maximum (9e9 s) is now refused as etcd refuses it (`OutOfRange`, `etcdserver: too large lease TTL`), and the lessor's deadlines are checked: a lease already persisted with a larger TTL is held at 9e9 s.
- **fix:** A background rewrite whose directory sync failed after the rename left the engine on the old, unlinked data file (#217, finding 4885dd489d4d): the handle was swapped only after the sync, so the error returned with the old one, and every later write and checkpoint went to an inode a restart never opens, while the WAL that could replay them was purged. The rename is now the switch (the new handle is installed at once), and a failed directory sync fails closed: every commit, streamed commit and sync retries the sync first and is refused until it succeeds.

### 2026-11-20
- **docs:** etcd's robustness suite runs against fastetcd (#195): no scenario passes yet; it found #220 (a key's Version too low after compaction), #222 (clientv3 loops on a watch at a compacted revision), #223 (spurious watch gap warning on a new store), and 3-member write latency past its timeout (#204). `tests/robustness/replay.py` checks a failed scenario's histories; `run.sh` returns reports, go test's log and member logs as an artifact. 02-testing 3b.
- **fix:** `lease_clock_step` no longer fails on a slow build VM (#205): it checked the 1970- and 3000-clock leases 2.5 s after their grant plus every write in between, inside a 3 s TTL. It now checks them 500 ms after the puts (a few sweeper ticks, still catching "expired at once") and renews the logged lease 1.5 s after the grants. Test only.
- **docs:** #195 (etcd robustness suite): owner chose (a). #160 (new stores start at revision 1, as etcd's; existing stores keep their numbering) goes first as its own release; #195 waits behind it. Work plan item 93.
- **docs:** #193 closed as not wanted (owner's decision (a)): no OTLP trace export is built while the platform has no trace collector; when one exists it is filed as a `gap`. 00-design says there is no trace export without pointing at an open design.

### 2026-11-18
- **docs:** #195 (etcd robustness suite) waits on the owner: the suite's model starts an empty store at revision 1 and fastetcd's at 0 (#160, undecided), so every scenario would fail at its first put; it also reads each member's etcd WAL for persisted requests (adapter planned: a WAL-dump subcommand, a harness patch, a flag shim). Work plan item 93.
- **docs:** #193 (OTLP trace export): there is no trace collector on the platform (the registry has none; ironprom takes OTLP metrics only). Asked the owner whether to close it as not wanted (recommended) or build `--otlp-endpoint` anyway; work plan item 91.
- **fix:** `cargo clippy --all-targets -D warnings` is clean again (#196): an unused `skip` outcome and `Clients` import in the test container crate removed, type aliases for the bolt reader's visitors, and the lints rust 1.95's clippy added (is_none_or, Copy clones, checked_div, sort_by_key, type aliases), a type alias for `chosen_mutations`'s boxed future, `bincode_io` keeps its boxed argument for `map_err`.
- **fix:** `fastetcd-migrate --preserve-revisions` imports every generation of a key (#191). A key deleted and put again lost its live generation: only the history up to its last tombstone came across, so the key was missing after the import. `BulkKey` is now one revision-ordered record list per key (tombstones included) and `bulk_load_records` closes a generation at each tombstone.
- **BREAKING (gRPC surface):** `Maintenance/Downgrade` is no longer served (#191): it answers as an unknown method does (`Unimplemented`, empty message, for any caller, no auth check), and the gateway's `/v3/maintenance/downgrade` is gone (JSON 404). It used to answer `Unimplemented` with a message to root. Serving it in fastetcd's terms is #192.
- **docs:** No stub markers left (#191): 00-design says only what the code does (`--log-level` works since #54, token expiry since #46; OTLP is #193, a dedicated apply thread #194), 02-testing's robustness-suite adapter is #195, README/03-deploy say what is not served.

### 2026-11-13
- **docs:** Refreshed from the code since 2026-11-06: no code changed (the one commit is `docs/research/2026-11-10.md`), so README, docs/ and CLAUDE.md already say what the code does (v1.38.0). Nothing promised that the code lacks; the gaps are open issues (#187 MemberList client URLs only for the answering member, already documented in 01; #188, #189 dependency follow-ups).

### 2026-11-06
- **docs:** Refreshed from the code since 2026-10-30 (#177, #182, #84 only; `--wal-max-bytes`, 04 sizing, 01 flags were already current). Fixed #181: the `fastetcd-backup` golden is 3G with `FASTETCD_BACKUP_RETAIN=2` (stormcos#648), not 2G (03-deploy, deck, CLAUDE.md). No promise left that the code does not keep; open issues already cover the gaps.

### 2026-11-04
- **docs:** #177 measured on server1 (12.61): the background rewrite took the file from 152.1 to 67.9 MB in 5.46 s with a 209 ms switch pause (34.2 MB later); a restart's open is about the same, 500 + 781 ms before and 637 + 580 ms after. `docs/benchmarks/blade-server3.md`.

### 2026-11-03
- **docs:** #84 closed (owner's decision): #82's read cache is verified on an X9 blade; the lease-renewal criterion moves to #180. Re-checked the write-up against its raw data: open fds were 21–23, not 21. Deck's open-issue table updated.

### 2026-10-30
- **docs:** Refreshed from the code since 2026-10-23: README status (v1.37.0; background rewrite, quick-repair start, MoveLeader, startup `/livez`), CLAUDE.md metric names for #177 (rewrites_total, pause_seconds). Flags, ports, metrics, 03/04/05 were already current. Open issues already cover what the docs do not promise (#180, #177 measurement on server1).

### 2026-10-29
- **docs:** #84 on an X9 blade (server1, fastetcd 1579bfa), six hours: RSS floor levels off at 93–98 MiB (max 230 MiB, budget ~385), apiserver GET p99 14.6–18.5 ms under a write load; kube-system leases renewed late in store-wide write stalls of ~20–60 s (cilium-operator's lock: 84 holder changes), filed as #180. `docs/benchmarks/blade-server3.md`, `docs/benchmarks/data/rss-server1/`.

<!-- New unreleased changes go here -->

## [v1.45.3] — 2026-12-29

### Fixed
- **fix:** Bytes in use (`etcd_mvcc_db_total_size_in_use_in_bytes`, `Status.dbSizeInUse`) count the applied writes still held in RAM (#259). The figure was a walk of the data file alone. After a kill or a power cut the first walk ran right after the raft WAL's replay, whose writes were not in the file yet, and its result was kept for at least 5 minutes, so the store seemed to have shrunk: stormcentral's large-etcd check read 205 → 168 MB and tombstoned 14.10 and 14.14. No key was lost: the three failed runs' logs show the WAL replaying to its last entry, and 13 later installs read back every key of the fill after the power cut. A walk now writes those held writes into the file first (no fsync), as a checkpoint does. Tests: `in_use_after_kill` (real binary, killed with 40 values only in the WAL) and `usage_counts_the_writes_still_in_the_layers`. 04-disk-space.

## [v1.45.2] — 2026-11-26

### Added
- **feat:** Each member logs the addresses raft dials, from the replicated membership, at start and on every membership change: `routes follow the replicated membership (fastetcd#211) members=<id>=<peer url>[ learner] …` (ids in hex). #211's live proof (stormcentral#1275) reads it in the `etcd` pod's log; it also shows an operator what a member routes to after a `member add`, `update` or `remove`.

## [v1.45.1] — 2026-11-26

### Fixed
- **fix:** A new store's move to revision 1 is logged where it is applied, on every member: `this store starts at revision 1, as etcd's (fastetcd#160): start revision applied`. It was logged only by the leader's background proposer, so on a node, where the first write (kube-apiserver's) proposes the start revision, nothing said so. A store whose log has held the entry also logs `this store starts at revision 1, as etcd's (fastetcd#160)` on every start, so a restarted container's log shows it. #160's live proof (stormcentral#1275) reads it in the `etcd` pod's log. Numbering unchanged.

## [v1.45.0] — 2026-11-25

### Added
- **feat:** `Maintenance/Downgrade` ENABLE and CANCEL are served, in fastetcd's terms (#202). ENABLE sets a replicated downgrade target (a fastetcd version VALIDATE passes, 1.45 or later), kept with the data and in snapshots: while it is set no version gate turns on a feature the target could not read. CANCEL clears it (etcd's `no inflight downgrade job` when none is set), and so does the leader once every member runs the target. One target at a time (etcd's `cluster has a downgrade job in progress`). `Status.downgrade_info` reports it on every member. It is a new log entry, proposed only once every member runs 1.45 or later, and a new downgrade floor (1.45) once used. 03-deploy § Downgrades.

## [v1.44.7] — 2026-11-25

### Fixed
- **fix:** A new store's first write no longer logs a watch "revision gap" on every member (#223). The start revision (#160) moved an empty store from 0 to 1 with no event batch, and a watch stream, which takes a revision skipped by the batches for batches it missed, warned `watch stream saw a revision gap … expected=1 got=2` and resynced its watchers from history (losing nothing). The move is now published as an empty batch at revision 1, so the first write's batch follows it; watch clients receive nothing for it.

## [v1.44.6] — 2026-11-25

### Fixed
- **fix:** The leader no longer retries replication to a member it cannot dial in a tight loop (#226). openraft waits between attempts only after an `Unreachable` error, and fastetcd's peer transport reported every failure, a refused or lost connection included, as a plain network error, so a member added but never started (or whose address was wrong) was retried at once, with a WARN and an ERROR line each time: 88,515 errors in 5 s in `tests/replication_backoff.sh` on 1.44.5, 10 now. (A member stopped behind a connection already made was paced by the connection's reconnects before too.) A failed dial and a call failing `Unavailable` (it never reached the member) are now `Unreachable`, and the wait is 100, 200, 400 ms, then 500 ms, starting over on the first success. 03-deploy § A member that is down; `tests/replication_backoff.sh`.

## [v1.44.5] — 2026-11-25

### Fixed
- **fix:** The upgrade safety backup keeps acknowledged writes held only in the raft WAL (#231). It copied the data file before the WAL replays, so after a kill (the data file durable only to its last checkpoint) the last writes were only in the WAL, and `fastetcd restore` of the backup moved the WAL aside: those writes were lost. The backup now copies `wal/` beside it (`<backup>.wal/`), counted in its space check and rolled off with it, and `restore` puts it back, so the next start replays it as a restart after the kill would. Nothing of the new version runs before the backup, as before. A WAL with entries counts as data, so a data file still at revision 0 is backed up too. 05, 04, 01.

## [v1.44.4] — 2026-11-25

### Fixed
- **fix:** A member added with `member add` and started with `--initial-cluster-state existing`, without `--node-id`, runs as the id `member add` gave it (#232). `MemberAdd` derives a new member's id from its first peer URL, but the member derived its own from its `--name`, so the documented procedure (05 "Add it back") started a member under an id the membership did not have, which caught up from no one. With `existing` and no `--node-id`, a member with no raft state now takes the id of its advertised peer URL, as `member add` does (etcd finds a joining member by its peer URL too). A member records its id in `<data-dir>/member_id` and keeps it on later starts (as etcd keeps its id with its data), so it keeps it across `member update` even when its address changed while it was down; a data directory from before this finds its id in its own raft membership by its URL. The `--initial-cluster` entry at its own URL is taken as itself. Members started with `new`, `--node-id`, or whose membership has neither their URL nor their name are unchanged. `tests/member_join.sh`.

## [v1.44.3] — 2026-11-25

### Fixed
- **fix:** A voter `member add` no longer fails `the cluster is already undergoing a configuration change` right after a cluster comes up (#234). openraft checks a membership change against the serving member's own view before it checks leadership, so a follower that had received the learner's membership entry but not yet heard it committed refused the promotion instead of forwarding it (3 of 16 voter adds failed in `tests/member_add_voter.sh`); the learner stayed in the membership. Membership changes (add, remove, promote, update) are now sent straight to the leader when another member leads, and on the leader a change waits up to 5 s for one still in progress instead of failing. A voter `member add` on a follower also waits until the follower's view holds the learner it added before it computes the voter set. Computing the voter set on the leader instead is #252.

## [v1.44.2] — 2026-11-25

### Fixed
- **fix:** MoveLeader no longer fails under load because a write slipped in after the leader read its last log id (#237). The leader holds new proposals during a transfer, but its proposer checked the hold when it took a proposal off its queue, before waiting for its in-flight slot; a batch already past the check was proposed after the transfer had read the leader's log. The leader and the other member then held an entry the target lacked, refused its votes, and an ordinary election followed (often back to the old leader), so MoveLeader answered `leader transfer took too long` (`move_leader_hands_leadership_to_the_target` failed about 1 run in 5 on busy build hosts, 10 of 40 under load). The proposer now holds the guard from just before `client_write` until it is answered, so the transfer waits for proposals in flight; and the transfer re-checks the leader's last log id before asking the target, waiting for it again if an entry proposed outside the proposer (a lease expiry, a compaction) moved it. Each step of a transfer is logged at debug.

## [v1.44.1] — 2026-11-25

### Fixed
- **fix:** etcd's Go client no longer loops on a watch at a compacted revision (#222, found by etcd's robustness suite). A watch create below the compact revision was answered by one response both `created` and `canceled`, with `compact_revision` and a `cancel_reason`; clientv3 takes that for a failed create and re-creates the same watch at once, for ever (a tight loop against the member; the user never saw `ErrCompacted`, so an apiserver reflector never re-listed). It is now answered as etcd does: the created acknowledgement, then a cancel with `compact_revision` and no reason, which clientv3 delivers as `ErrCompacted` and closes the watch. Watches cancelled later because their history was compacted (replay, lag) also carry no reason on the wire; the reason is logged. `tests/clientv3_compacted.sh`.
- **fix:** A watch from the compact revision itself is served, as etcd's (#222, found by its clientv3 test). The replay asked storage for events after `start - 1`, and storage refused any bound below the compact revision, so a watch at exactly the compact revision got `ErrCompacted` although that revision is still readable; etcd refuses only `start < compact`. The event at the compact revision has no `prev_kv` (compacted), as in etcd.

## [v1.44.0] — 2026-11-24

### Fixed
- **fix:** A key's `version` is etcd's after a compaction (#220, found by etcd's robustness suite). A put's version was the number of revisions the key's index still held, and compaction drops those below the compact revision, so every later put stored a version too low (put 3 times, compact at the second, put: 3, not 4), seen by Range, txn ranges, watch events and `Compare(Version)`; a key imported by `fastetcd-migrate` went back to version 2 on its next put. A put's version is now the key's previous version + 1 (1 when it creates the key). The rule changes at a replicated `PutVersions` log entry, which the leader proposes once every member answers as 1.44 or later, so members and log replays agree; snapshots carry it (`mvcc_meta/put_versions`). Keys already stored too low continue from their version until deleted. New downgrade floor 1.44 once the log holds the entry. 03-deploy § Key versions.

## [v1.43.5] — 2026-11-21

### Fixed
- **fix:** Lock, Campaign and Observe follow a raft snapshot installed under the member (#216, finding 5bbfa8faa667). They waited for a DELETE event or a lagged stream, and an install broadcasts neither, so a predecessor deleted inside the snapshot was waited for forever and Observe kept following a leader that was gone. The store now counts installs (`MvccStore::installs()`), and the waits read again when it moves or when the events skip a revision; Observe does not repeat a leader value it already sent. Watch streams resync from history at the install instead of at the next write's revision gap.

## [v1.43.4] — 2026-11-21

### Fixed
- **fix:** A lease's keys are found by its own id's range for every id (#215, finding fb3adfe70c94). The end of the range was the id plus one as a signed number, but the table orders bytes: lease i64::MAX's range ran over the keys of every negative lease, so revoking or expiring it deleted them and its authorization checked them, and lease -1's range was inverted, so its keys were never revoked, listed or checked. The end is now the 8-byte prefix plus one as an unsigned number; only -1's runs to the end of the table.

## [v1.43.3] — 2026-11-21

### Fixed
- **fix:** `RoleGrantPermission` on a key and range_end a role already has replaces that permission's type, as etcd's does (#214, finding d7b5308df357). It added a second permission, and any covering one allowed an access, so granting READ over READWRITE left writes allowed. A role stored with such duplicates is read as its last grant of each key/range (authorization and RoleGet), and its next grant of that range collapses them.

## [v1.43.2] — 2026-11-21

### Fixed
- **fix:** A raft snapshot install left this member's index of a key of 64 0xFF bytes, or a longer key with that prefix, when the snapshot lacked it (#213, finding 8494731e320d): it cleared each table up to `[0xFF; 64]`, which is not the end of the byte keyspace, while the key's records went, so the index named records that were gone. Tables are now cleared whole (`WriteBatch::clear_table`, a new `BatchOp::ClearTable` in redb and the write-behind layer); the auth tables' replace (an auth snapshot trailer) uses it too.

## [v1.43.1] — 2026-11-20

### Fixed
- **fix:** A `LeaseGrant` of an id a lease already has is refused at apply and by the leader's precheck, `FailedPrecondition` `etcdserver: lease already exists`, as etcd's `ErrLeaseExist` (#212, finding 839965788fbf). It replaced the lease's record, so any logged-in user could reset the TTL and deadline of a lease whose keys it may not write (keep-alive and revoke check those keys). An id the server allocates skips any id a lease has. A member older than 1.43.1 cannot decode the new refusal (a write through it then answers `Unavailable`, as for #49's).
- **fix:** A watch replay could skip history while a compaction ran (#212, finding 9078e0ee4fdf): `range_events_until` read the compact revision before taking its engine snapshot, so a compaction finishing in between let it pass the check and find a deleted key's history gone, returning no events for it; the watcher moved past them. The snapshot and revisions are now one read view (as Range's), and a start below the view's compact revision is refused as compacted.

## [v1.43.0] — 2026-11-20

### Fixed
- **fix:** Raft dials each member at its address in the replicated membership (#211, finding 77b6d12bfcd4). It dialed through a map seeded from `--initial-cluster` and changed only by the Cluster calls the member served itself, so after a `member add` a different leader had no route to the new member and never replicated to it, and a restart with the original flags lost the route on the one that had it. The forwarder's routes and `MemberList` now follow the applied membership at start and on every change (a removed member leaves every member's list). `member update` replicates the new URL through the leader (`MembershipChange::SetNodeAddr`; #208's 0f514801e95b) and answers `NotFound` for an id not in the membership; the forwarder redials a member whose URL changed. `tests/member_routes.sh` (etcdctl `member add`, move-leader, restart with unchanged flags).
- **fix:** `fastetcd backup` (offline) missed acknowledged writes a killed member held only in its raft WAL (#210, finding 76dc21f6cb5f): it copied the data file, which is durable only as of its last checkpoint, and a restore moves the WAL aside. It now applies what the WAL holds beyond the data file first, by openraft's own startup with no peers (the sole voter applies its whole log; another member up to the commit index it saved), then copies. It takes the member's `--name`/`--node-id` and refuses one that is not a member.
- **fix:** `fastetcd-migrate --force` over a member's data dir left the member's raft WAL and snapshots in place (#209, finding 365ef68c637f): the next start took the old WAL's vote, entries and purge state for the imported store's, replaying old writes over it or finding a log purged past it. The import is now written as `fastetcd.redb.migrating` and moved into place only when whole; the old `fastetcd.redb`, `wal/` and `snapshots/` are moved aside as `*.replaced-<unix secs>` (the old data file was deleted before). A failed import leaves the directory as it was. `tests/migrate_e2e.sh` force-migrates over a member that ran, compacted and snapshotted.
- **fix:** `snapshots_and_purges_are_counted_in_proposals` failed when all 300 writes batched into one or two raft entries (#229): no purge could keep 100 proposals. The writes go in six rounds of 50, so they span at least six entries. Test only.
- **fix:** review findings (#227): a `keys_only` Range sorted by VALUE (direct, forwarded to the leader, or in a Txn) sorted empty values and so returned key order; the store now returns the values, which are dropped after the sort and limit. A cancelled Election Observe stream ended only after a later event, so idle streams kept their task and event receiver; it now ends when the client goes. `--wal-segment-bytes 0` (raised to 4096 by the WAL) made the WAL count as 0 bytes, so `--wal-max-bytes` never fired; it counts at 4096. `fastetcd_runtime_schedule_delay_max_seconds` could be set back to a smaller wait by concurrent probes; a new maximum is now published under a lock.

## [v1.42.0] — 2026-11-20

### Added
- **feat:** etcd's robustness suite runs against fastetcd (#195): `sc-build 'tests/robustness/run.sh'` fetches etcd v3.6.11 and Go, applies `tests/robustness/fastetcd-v3.6.11.patch` and runs `TestRobustnessExploratory` with a shim named `etcd` (02-testing 3b). For it: `--wal-keep-purged` (purged WAL segments stay on disk, not counted as live; raft still snapshots and purges); `fastetcd persisted-requests` (the raft log from its first entry as JSON lines in the suite's request shapes, read from a running member, with the lease ids apply allocates; read-only txns left out as etcd never logs them); etcd's `--snapshot-catchup-entries` (alias of `--max-in-snapshot-log-to-keep`) and `--watch-progress-notify-interval` (was a fixed 10 s; still the default); the log line `ready to serve client requests` once a member serves with a leader. Docs: 01-configuration, 02-testing.

### Fixed
- **fix:** Listen URLs may name a host, as etcd's do (#195): `--listen-client-urls http://localhost:2379` (and the peer and metrics listeners) failed with "invalid socket address syntax"; the host is now resolved, an IPv4 address first.
- **fix:** A flag given twice takes its last value, as etcd's Go flags do (#195); clap refused it ("cannot be used multiple times"), and etcd's e2e harness passes `--initial-cluster-token` and `--snapshot-count` twice.

## [v1.41.0] — 2026-11-20

### Added
- **feat:** A new store starts at revision 1, as an empty etcd store does, so its first write is revision 2 (#160; owner's decision (a) on #195). A replicated `StartRevision` log entry (appended last) moves a store with no revision yet to 1. Applied on a store that has a revision it changes nothing, so an upgraded store's revisions never move. The member serving the first write on a store at 0 proposes it and waits for it, and a leader of an empty store proposes it by itself, so an empty cluster reports revision 1. It is not proposed while a member answers with a version older than 1.41, which could not decode it: that store keeps 0-based numbering. A member that does not answer is not waited for. `fastetcd-migrate` without `--preserve-revisions` imports at revision 2. Once the log holds the entry, Downgrade VALIDATE refuses anything below 1.41 (a new floor). Docs: 03-deploy § Revisions, the floor table, Migration; README differences; 00-design.

### Breaking
- **BREAKING (revisions on new stores):** a client of a new 1.41 store sees every revision one higher than a pre-1.41 fastetcd store gave for the same history (etcd's numbering). Stores that already have revisions are unchanged.

## [v1.40.1] — 2026-11-19

### Fixed
- **fix:** Pre-release versions order per semver (#203). Downgrade VALIDATE cut a pre-release suffix off, so `1.33.0-rc1` passed the 1.33.0 floor as if it were 1.33.0, though a 1.33.0 pre-release need not read what 1.33.0 does; the member version gate (`MembersAtLeast`, #56/#92) did the same with a member's answered version. Both now compare with `version_gate::Version` (semver 2.0.0 §11: `X.Y.Z-pre` < `X.Y.Z`, numeric identifiers below alphanumeric, build metadata ignored), and VALIDATE's refusal names the pre-release target as given.
- **fix:** `tests/watch_load.sh` exits non-zero when a benchmark run fails (#203). Each run's output went through `grep … || true`, so a failed `tests/read_latency.sh` still exited 0. Every run is still made; a failed one prints its whole output, and the script names the failed runs and exits 1.
- **fix:** Downgrade ENABLE and CANCEL are no longer a stub (#201): they answered `Unimplemented` with a message saying why they were not done, and README listed them under "Not implemented". They now answer as any unknown action does (`InvalidArgument`, `unknown downgrade action N`); VALIDATE is unchanged. The gap is #202. README, 00-design, 03-deploy and the deck say only what is served.

## [v1.40.0] — 2026-11-18

### Added
- **feat:** `fastetcd_runtime_schedule_delay_seconds` (histogram) and `fastetcd_runtime_schedule_delay_max_seconds` (#194): how long a task woken on the shared tokio runtime waits before it runs, sampled every 10 ms by a probe thread of its own (`runtime_probe.rs`). The raft apply task shares that runtime with watch fan-out and the gRPC streams; this is what a dedicated apply thread would remove.
- **feat:** `fastetcd-bench --watchers N` (put mode): N watch streams on the key prefix, draining every event, during the puts; prints the events delivered. `tests/watch_load.sh`: put latency and the runtime's scheduling delay for 1 and 3 members, with 0, 100 and 1000 watchers (#194).

### Documentation
- **docs:** A dedicated raft apply thread measured and not built (#194): under 1000 watch streams a task woken on the shared runtime waits 2 ms on average (p99 10–25 ms, max 31–37 ms), and the apply task's wait is one of several hops in a write whose p99 (95–162 ms) is set by WAL fsyncs. `docs/benchmarks/apply-thread-194.md`, 00-design § Async runtime.

## [v1.39.1] — 2026-11-18

### Fixed
- **fix:** The `startup: listening` line carries the fastetcd `version` (#192): nothing a node logged or exported said which fastetcd it runs, so a release could not be told on a node from its log. `startup_phases.rs` checks it.

## [v1.39.0] — 2026-11-18

### Added
- **feat:** `Maintenance/Downgrade` is served in fastetcd's terms (#192). `etcdctl downgrade validate <fastetcd version>` (`1.33`, `1.33.0`, `v1.33.0`) says whether the cluster may go back to it: every version floor above the target that applies refuses it (`FailedPrecondition`, naming each and the lowest version allowed) — 1.10 once the log has batched, 1.12 (raft log in `wal/`), 1.22 (a nested txn's use is not recorded, #134), 1.23 (RAM keep-alives), 1.33 once the cluster id is replicated. An etcd version (`3.5`) or a target not older than the member is `InvalidArgument`; a pass answers with the member's fastetcd version. `enable`/`cancel` answer `Unimplemented` with why (no cluster version to lower). Root only while auth is on; the gateway's `/v3/maintenance/downgrade` is back. 03-deploy § Downgrades.

## [v1.38.0] — 2026-11-04

### Added
- **feat:** `--wal-max-bytes` (#182, P0): the raft log is bounded in bytes. A snapshot once the WAL's segments pass it (default an eighth of the volume or quota, 64 MiB to 1 GiB), and a purge keeps at most half, also for a log from before a restart. 5000 writes between snapshots and 1000 kept are more than a 1 GiB volume at 900 KiB a value. `fastetcd-bench --key-prefix`; `tests/large_values_space.sh`.

### Fixed
- **fix:** NOSPACE on a 1 GiB volume, then every write refused for good (#182). Measured at 351 MiB of 900 KiB values, 1 GiB limit: used ratio 1.47 → 0.77, WAL 382 → 32 MiB; after deleting every key the alarm stayed raised for 10 min and more, and now clears within a minute with the file at 7 MB (was 807 MB).
  - Occupancy counts allocated blocks: redb's file has holes, so lengths came to more than the volume.
  - The reclaim waits for its snapshot and purges all the log it covers; it writes no snapshot when nothing changed since the last one, and follows a defragment that frees little with the rewrite (#177).
  - While the alarm is raised the reclaim runs whatever the occupancy (between 70 and 80% nothing did) and compacts to the current revision: writes are refused, so a window counted back from it kept every value of the keys just deleted.

### Documentation
- **docs:** `docs/04-disk-space.md` § What fits on a volume: live data of up to about 40% of the volume.

## [v1.37.0] — 2026-10-28

### Added
- **feat:** The data file is kept small in the background (#177). A
  rewrite into a fresh file, switched to online: once
  `--defrag-free-percent` (50) of a file of at least
  `--defrag-min-file-bytes` (64 MiB) is free pages (checked every
  `--defrag-check-interval-secs`, 600), every table is copied from one
  read transaction into `fastetcd.redb.rewrite`, throttled
  (`--defrag-pace` 4: about a fifth of the disk), while every commit made
  meanwhile is recorded and applied after; then a short switch (commits
  and new reads wait about two fsyncs) renames it over the data file.
  Reads already open finish on the old file. Skipped when the copy would
  take the volume past the high-water mark. `RedbEngine::rewrite`,
  `KvStore::rewrite`, `space::spawn_rewrite`; metrics
  `fastetcd_defrag_rewrites_total{result}`,
  `fastetcd_defrag_rewrite_last_{seconds,pause_seconds,before_bytes,after_bytes}`;
  a log line per pass. `--snapshot-interval-secs` (1800): a raft snapshot
  and log purge also once the last one is that old and a write came
  since. Compaction: rustkube's apiserver already compacts every 5 min.
  `docs/04-disk-space.md` § Keeps the file small in the background.

### Fixed
- **fix:** A start after a kill or a power cut no longer walks the whole
  data file (#176, P0; stormcos#626). Every durable redb commit (each
  checkpoint, `sync`, a snapshot install, the commits around a
  defragment) is a redb quick-repair commit: the allocator state is saved
  with it, and a file left open by a kill reopens from it (about 0.1 MiB
  read, 9–83 ms on a build VM) instead of redb's full repair (179 to
  600+ s per start on server1's SMR disk). After a full repair (a file
  last written durably before this version) the engine commits once at
  open so the next kill is quick. The start logs which it was;
  `RedbEngine::unclean_at_open`. **Trade-off** (owner's decision on #176):
  quick-repair forces redb's two-phase commit, which #37 left off, so on
  a device that loses fsync'd writes a torn checkpoint makes the file
  unopenable instead of rolling back one commit: a lone member restores
  its newest backup (CORRUPT alarm), a cluster member is removed and
  re-added. Costs one extra fsync per checkpoint, not per write.
  `docs/05-backup-and-recovery.md` § redb quick-repair commits.

## [v1.36.1] — 2026-10-28

### Fixed
- A start that is repairing the data file answers its startup probe
  (#176). server1 (X9, drive-managed SMR, 12.55): after a warm reset the
  first start never answered `/livez`, was killed at the kubelet's 600th
  probe, and the next start repaired the file again from the beginning
  (176 s of a 210 s start, `data_file_open`); the apiserver was ready at
  1005 s. The metrics listener was bound only once the member served. Now
  it is bound first, before the data file is opened
  (`metrics::spawn_early_server`), and until the member serves it answers
  from the start's status (`startup::StartupStatus`): `/livez` 200 `ok`
  with the phase, its time and redb's repair progress while the start
  makes progress (a phase ends, a repair report, the process reads,
  writes or uses CPU), 503 once nothing has moved for 120 s;
  `/readyz` and `/health` 503 `starting`; `/metrics` the phase. The data
  file is opened on a blocking thread so the runtime's workers answer
  meanwhile. `RedbEngine::repair_progress`. Tests: `health_checks::
  the_metrics_listener_answers_while_the_member_starts`,
  `a_stalled_start_fails_livez`, startup unit tests. Docs: 03 § Probes
  while a member starts.
- `repair_cost` (ignored, `--ignored --nocapture`): redb's repair after a
  kill by file size, and redb's quick-repair commits for comparison.

## [v1.36.0] — 2026-10-28

### Added
- `MoveLeader` (`etcdctl move-leader`) hands leadership to
  another voter (#57); it answered `Unimplemented`. openraft 0.9 refuses
  every vote while the leader's lease is live, so a third patch to the
  vendored openraft adds `Trigger::accept_leader_transfer`: a member whose
  vote is still the leader's stops refusing votes by that vote's lease
  (that vote only, for twice the lease), and the target, if its log holds
  the leader's last log id, elects (`vendor/openraft/FASTETCD.md`).
  fastetcd's side (`crates/raft/src/leader_transfer.rs`): the leader holds
  new proposals (`Proposer::hold`), waits until the target's log matches
  its own, asks every other voter over the new `TransferLeader` peer RPC
  (a quorum with the target must accept; a member older than this
  answers `Unimplemented` and does not count), then the target, and
  answers once the target leads. etcd's errors: `etcdserver: not leader`,
  `bad leader transferee`, `request timed out, leader transfer took too
  long` (5 s + 2x `--election-timeout`). Tests: openraft engine tests,
  `multinode_fastpath::move_leader_*` (3 members under writes, there and
  back, nothing acknowledged lost; with a member older than the RPC).
  Docs: 03 § Multi-node, 00, README, deck. Downgrade stays
  `Unimplemented` (no cluster version). Verified on a build VM: openraft's
  suite 190 pass; workspace 464 pass, 0 fail; a transfer ~155 ms each way;
  with the waiver disabled the transfer times out.

## [v1.35.3] — 2026-10-21

### Fixed
- Peer connections have a connect timeout and a keepalive
  (#168). tonic sets neither, so a dial to a member that never answers
  (powered off, a TLS handshake that stalls) and a connection whose peer
  vanished without a reset held forwarded writes and reads, lease
  TimeToLive and membership changes for the OS's TCP timeout. Now
  `DialOptions` (`GrpcNetworkFactory::with_dial`,
  `WriteForwarder::with_dial`): the whole dial (TCP, TLS handshake,
  HTTP/2; tonic's own `connect_timeout` bounds only the TCP connect) and
  an unanswered HTTP/2 ping time out after 1 s + `--election-timeout`
  (etcd's `PeerDialTimeout`), a ping every second while idle too. Test `peer_dial.rs`: a silent peer, a TLS
  handshake that never completes, a peer frozen on an open connection.
  Docs: 03 (also a stale "heartbeat interval" timeout, #167).

## [v1.35.2] — 2026-10-21

### Fixed
- A follower whose fsync outlasts the heartbeat catches up
  (#167). openraft 0.9 gave each AppendEntries `heartbeat_interval`
  (250 ms) to be sent, appended and fsynced by the follower; on a slower
  disk (X9 blades: 0.3–0.8 s) every request with new entries timed out and
  was resent, and under steady writes the follower never caught up. A
  second vendored openraft patch adds `Config::replication_timeout`
  (`vendor/openraft/FASTETCD.md`); fastetcd sets it from the new
  `--replication-timeout` (ms; default `--election-timeout`; at least the
  heartbeat). Startup logs the three raft timeouts. Test:
  `multinode_fastpath::a_follower_slower_than_the_heartbeat_keeps_up`
  (600 ms fsyncs on one follower, continuous writes); the 3-member
  harness uses the server's default. Docs: 01, 03 § Timeouts and slow
  disks, with the flags for HDD nodes. Filed #171 (a pre-existing flake
  of the #97 lone-write test when the whole file runs at once).

## [v1.35.1] — 2026-10-21

### Changed
- The space monitor's live-bytes walk no longer blocks a tokio
  worker, and runs no more often than it can afford (#166).
  `RedbEngine::usage` called redb's `begin_write` on the async thread (a
  worker blocked while a checkpoint held redb's writer); it now runs, with
  the walk, on a blocking thread. The walk (redb's `stats()`, every page,
  writer held) ran every 300 s whatever it cost; now no sooner than 200x
  the last walk's duration as well, one at a time (a caller dropped
  mid-walk does not stop later ones), timed on the monotonic clock; a walk
  of 1 s or more is logged. Tests: `usage_does_not_block_the_runtime_while_the_writer_is_held`
  (redb_engine), `a_walk_waits_in_proportion_to_the_last_one`,
  `one_walk_at_a_time_and_paced_by_its_cost` (space). Docs: 04.

## [v1.35.0] — 2026-10-21

### Added
- A start logs where its time goes (#165): one `startup phase`
  line (target `fastetcd::startup`, `phase`, `took_ms`, `since_start_ms`)
  for each of `data_file_open` (with redb's repair noted), `index_load`,
  `state_machine_open`, `upgrade_backup`, `wal_open`, `format_recovery`,
  `raft_start` and `listening`; a `startup: listening` summary; and
  `raft_ready` when a leader is first known. The client and peer ports are
  now bound before their servers start (same socket options), so
  `listening` is when they really are. Test: `startup_phases.rs` (real
  binary, new store and restart). 03-deploy § Where a start's time goes.

## [v1.34.4] — 2026-10-21

### Changed
- An empty WAL opens without writing a segment first (#164).
  A member's first start zero-filled and synced the whole first segment
  (16 MiB) before the log opened: seconds on an SMR disk or ublk over an
  HDD. Segment 0 is now only preallocated (`fallocate`); the spare is
  zero-filled in the background as for every later segment, and the
  first append after it is ready moves the log to it (a preallocated
  segment's fdatasyncs are journal commits, #85), so that cost lasts only
  until the spare is filled. Tests in `raft_wal.rs`: after opening an empty
  log, segment 0 holds no written data (`lseek(SEEK_DATA)`, calibrated
  against a preallocated and a zero-filled file); the move to the spare happens once it is ready, the vote
  carries over, everything replays.

## [v1.34.3] — 2026-10-21

### Fixed
- The upgrade safety backup no longer fills the data volume
  (#163). On a version change, startup copied the whole data file into
  `<data-dir>/backups` whatever the free space: on a 1 GiB volume a file
  over ~330 MB ran out of space or left the store a full volume. Now the
  copy is skipped, with a WARN naming the sizes and the remedies, when it
  would take the backup directory's filesystem past
  `--space-high-water-percent` (80) after the roll-off; nothing is rolled
  off then. A copy that fails part-way is removed. Still on by default.
  Tests: `admin.rs` (the fit rule; a skipped backup copies and rolls off
  nothing). Docs: 01, 04.

## [v1.34.2] — 2026-10-21

### Fixed
- Lease deadlines are on the monotonic clock, as etcd's lessor
  (#162). The leader's RAM deadlines were unix seconds and the effective
  deadline the later of them and the persisted one, all against the wall
  clock: on a node with no RTC battery (X9 blades boot at 1970 until
  NTP) a forward step expired every lease at once, a backward step kept
  dead leases alive. Now the leader counts each lease's TTL from its
  promotion, its last RAM renewal, or when it applied the lease's grant or
  last Raft-logged keep-alive (`MvccStore::lease_applied_at`), all
  `Instant`s; the persisted deadline stays in the format for older
  members. TimeToLive truncates whole seconds, as etcd's. Test:
  `lease_clock_step.rs` (grants with a 1970 and a year-3000 clock live
  exactly their TTL; a Raft-logged keep-alive with a 1970 clock renews).

## [v1.34.1] — 2026-10-21

### Fixed
- SIGTERM stops a member cleanly (#161). Only SIGINT was
  handled, so every kubelet, systemd or podman stop killed the process:
  the write-behind layers were lost from RAM and redb's file left marked
  dirty, so every start walked the whole data file (redb's repair,
  seconds on a spinning disk) and replayed the WAL tail. Now SIGTERM and
  SIGINT stop raft, make the applied state durable in the data file and
  close it cleanly. A start after a kill logs `data file was not closed
  cleanly (killed, or crashed); redb is repairing it`
  (`RedbEngine::repaired_at_open`). Test: `clean_shutdown.rs` (real
  binary: after SIGKILL the next start repairs; after SIGTERM exit 0, no
  repair, every acknowledged revision in the data file). 03-deploy §
  Stopping a member.

### 2026-10-17
- **docs:** Deploy description matches stormcos: fastetcd runs as a kubelet
  static pod with mutual-TLS peers and `/livez`/`/readyz` probes on :2381
  (not a stormd-supervised plaintext-peer process with a TCP probe);
  `component build fastetcd` exists; `FASTETCD_DATA_DIR` awaits
  stormcluster#21; started by role; `fastetcd-backup` volume (03-deploy,
  deck, CLAUDE.md; #158, #140). Deck's open-issue list refreshed; CLAUDE.md
  notes on Lock/Election and the metrics listener corrected.

## [v1.34.0] — 2026-10-14

### Added
- etcd's Lock and Election services (#64): `v3lockpb.Lock` (Lock,
  Unlock) and `v3electionpb.Election` (Campaign, Proclaim, Leader,
  Observe, Resign), vendored from etcd v3.6.11, on the client port behind
  the auth interceptor and at etcd's `/v3/lock/*` and `/v3/election/*`
  gateway routes. As etcd's servers do, they run clientv3's `concurrency`
  Mutex and Election steps for the caller (`concurrency.rs`, through the
  KV and Lease services with the caller's identity, so its permissions
  apply): a 60 s session lease for lease 0, the owner by first create
  revision (#154), waits on this member's applied events, and a Lock or
  Campaign whose client goes away removes its key. Errors are etcd's
  texts. 03-deploy § Lock and Election.

### Fixed
- Found while doing it: a wait "for keys created before revision 0"
  meant no bound at all (`max_create_revision` 0), so a lock or campaign
  whose key was the store's first write (revision 1; etcd's first is 2)
  waited on itself.

### Documentation
- WebSocket upgrades of the v3 gateway are deferred (#66, decided):
  tonic 0.12's server completes no HTTP upgrade on the client port; the
  WebSocket code was built and reverted (6497472, 3e7fba7, 8cf93da) and
  can be restored once it does. 03-deploy, README.

## [v1.33.1] — 2026-10-14

### Fixed
- Range sorts and filters as etcd does (#154, P1). `sort_order`,
  `sort_target`, `min_mod_revision`, `max_mod_revision`,
  `min_create_revision` and `max_create_revision` were never read, so
  results came back in key order, unfiltered, and clientv3's
  `concurrency.Mutex` was **not mutually exclusive** on fastetcd: its
  owner is the first key under the prefix by create revision, and here
  that was the first key by name (`tests/clientv3_concurrency.sh v1.33.0`:
  a second session's `TryLock` succeeded while the first held the lock).
  `Election` likewise; Cilium's etcd kvstore locks this way. The server
  now applies etcd's `executeRange` rules (`range_options.rs`): read the
  range whole when sorting or filtering, drop records outside the
  filters, sort stably by the target (NONE with a target other than KEY
  is ascending), cut to `limit` with `more`; `count` stays the count
  before the filters. Same for a local read, a read forwarded to the
  leader and a Range in a Txn; no storage, raft or peer change.

### Tests
- `tests/clientv3_concurrency.sh [baseline]` (clientv3 v3.5.17: Get with
  each sort and filter option, `concurrency.Mutex` and `Election`);
  `range_options` unit tests.
- Spawned-binary tests can no longer lose their ports to another job,
  and keep the child's log for failures (#63, `tests/spawned`).

## [v1.33.0] — 2026-10-14

### Added
- The cluster id is replicated cluster state, and distinct by default
  (#38). Once a cluster has none and every member answers as 1.33 or
  later, the leader proposes its own id in a new log entry
  (`FastetcdLogEntry::ClusterId`, appended last); the first applied is
  the cluster's, kept in `mvcc_meta` and carried by snapshots. Every
  member reports it from then on and persists it as its own.
  - A member whose id differs adopts the cluster's, with a warning and
    `fastetcd_cluster_id_adoptions`; its pinned clients reconnect once.
  - A member started with an explicit `--cluster-id` that contradicts
    the cluster's refuses to start, naming both (and stops if it learns
    of it while running).
  - An existing cluster keeps its leader's id.
  - `fastetcd_cluster_id_replicated` (1 once replicated).

### Changed
- A new store with neither `--cluster-id` nor `--initial-cluster-token`
  gets a random 63-bit id instead of `1` (#38).

### Upgrade notes
- The id is proposed only once every member runs 1.33+, by the leader,
  within seconds. Until a snapshot and log purge have passed since then:
  do not add a member older than 1.33 (#134), and a downgrade below 1.33
  is safe only with clean stops and every member caught up (a 1.32
  member stops at the entry if it must apply it after a crash or send it
  to a member behind; 03-deploy § Cluster id). Tested:
  `tests/rolling_upgrade.sh v1.32.3` and `tree v1.32.3`, 0 failures.

## [v1.32.3] — 2026-10-14

### Changed
- A raft snapshot's build and install no longer hold a decoded copy of
  the database in RAM (#62). The same bytes are written from the engine
  snapshot 128 records at a time (each table's count patched in after)
  and decoded a record at a time into one streamed, durable engine
  commit (`KvStore::commit_stream`; redb: one write transaction filled
  as the ops arrive). A body that cannot be read to its end, or a
  decoder panic, ends the stream with an error and nothing is installed.
  redb's `DeleteRange` removes in place. **No format, wire or version
  change.** ~480 MiB of data (`tests/snapshot_memory.sh v1.32.2`):
  learner install peak RSS 666–679 → 83–91 MiB; leader build and send
  above its base +426–622 → +39–271 MiB (the rest is redb's page cache,
  `--engine-cache-bytes`).

### Tests
- `tests/snapshot_memory.sh [baseline]`; unit tests: the streamed body
  is the old encoder's bytes over several chunks, every older body shape
  decodes, a cut-off body installs nothing, a build never reads a whole
  table at once.

### Found
- #155: a restarted idle member's RSS tracks its data file (~480 MiB for
  480 MiB) on 1.32.2 and 1.32.3 alike.

## [v1.32.2] — 2026-10-14

### Changed
- `fastetcd-storage` no longer has the `wal` and `iouring` engines, the
  `wal-engine` / `iouring` features or the optional `tokio-uring`
  dependency (#55, decided): the server never used them (it always ran
  on redb and relies on its presync, corruption handling and defragment;
  the raft log is its own WAL since #85), only `benches/mvcc.rs` did.
  Cargo.lock loses `tokio-uring`, `io-uring`, `bitflags` 1 and `socket2`
  0.4. No server behaviour, flag or on-disk format changes. **Library
  only, breaking:** code that enabled those features of the (unpublished)
  crate no longer builds; `deploy/packaging/run-tests.sh` no longer runs
  their tests.

### Documentation
- `Downgrade` stays `Unimplemented` (decided on #57): fastetcd has no
  cluster version for it to lower; its answer and 03-deploy § Downgrades
  point at the per-version rules a downgrade must stay within.
- `--max-request-bytes` unset keeps the 4 MiB gRPC limit on purpose
  (owner's decision on #54); `--help`, 01 and the README say how to get
  etcd's limit (`--max-request-bytes 1572864`).
- redb two-phase commit measured on a real disk (#67): ~2x per durable
  commit (p50 10.0–10.7 → 16.4–20.3 ms); since #85 that would be per
  checkpoint, not per write. `docs/05-backup-and-recovery.md`.
- A lone write after idle (#102): one WAL fdatasync, idle or not; the
  penalty is the device's slower fsync after a quiet spell.
  `docs/benchmarks/idle-write.md`.

### Tests
- `fastetcd-bench --mode idle-put`, `tests/idle_write.sh [baseline]` (#102).
- #79 closed: the v1.9.0 member exit never recurred
  (`tests/read_latency.sh v1.9.0` 3x, `MEMBERS=3`).

### Chores
- Deleted the merged branch `wip/2026-09-29-paused-metrics` (#70).

## [v1.32.1] — 2026-10-14

### Fixed
- A read waits for no write in progress (#145). Every Range (`/readyz`'s
  and `/livez`'s, GETs, LISTs), the leader's Txn compare precheck and
  `current_revision` took the MVCC write-state mutex, which an apply
  holds through a run of up to 256 writes and its engine commit, and
  compaction through its walk of every key: one `/readyz` took 57 ms on
  pvetest1 during an install (stormd's budget: p99 50 ms). A commit now
  publishes its revision with its index changes under the index's write
  guard; a reader pairs an engine snapshot with that index when no commit
  was published since it counted the engine's commits (else retries, then
  takes the lock); compaction refuses reads below its revision before it
  deletes anything; snapshot installs and reloads exclude readers.
- A write-behind flush no longer holds every read and apply off through
  redb's commit (#145): it held the layers' write lock while redb
  committed the flushed layers (the checkpoint, every 100 ms, and
  back-pressure); it now commits first and takes the lock only to drop
  them. Build VM, 1000 put clients, a compaction every 2 s, `/readyz`
  every 20 ms (`tests/readyz_latency.sh v1.32.0`): v1.32.0 (7 rounds)
  p99 42–262 ms, 2–9 answers over 50 ms a round; v1.32.1 (11 rounds)
  p99 3.6–17 ms, one answer over 50 ms in all (a round whose disk
  stalled).
- Two clippy lints in the storage crate (#149); the rest of the
  workspace's: #152.

### Tests
- `tests/readyz_latency.sh [baseline] [rounds]` (`ROUTES`, `CONNS`).
- Store: a read during a held commit (before and after the engine
  commit) and during a held compaction answers at once; reads stay
  consistent under writes and compaction. Write-behind: a snapshot and a
  commit during a held flush answer at once and read every write. With
  the old locking each fails.
- The #138 watchdog test waits for the leader's first fsync before
  checking that nothing is in flight (since #97 it failed about half the
  time).

### Documentation
- `docs/benchmarks/blade-server3.md` § RSS and lease renewals over four
  hours: pvetest2 (fastetcd 1.31), 4 h with a write round every 30 min:
  RSS 70–382 MiB, inside budget, one process; hourly floor 70 → 102 MiB;
  every kube-system lease renewed in time (#84, blade run still to do).
- `tests/bench/blade_rss.py`: RSS and the RAM budgets every minute, and
  every kube-system Lease's renewal gaps and holder changes, over a long
  run on a node (#84); it writes its CSVs line by line and prints the
  process start time.
- `docs/benchmarks/acceptance-85.md`: #85 measured as #89 asks. SSD vs
  v1.11.0: writes 2.9–4.4x, linearizable p99 ~15x better. pve hard power
  cut: 301 of 300 committed objects survived. X9 blade (server3, 1.18):
  apiserver GET p99 8–10 ms under lease churn; renewal p50 32–37 ms, p99
  1.5–4 s with the checkpoint and the WAL sharing the spindle (#135)
  (#89).

## [v1.32.0] — 2026-10-13

### Changed
- On a multi-member cluster a lone write costs about one fsync, as in
  etcd, not the leader's then a follower's (#97). openraft 0.9.24 is
  vendored (`vendor/openraft`, crates.io sha256 checked, used through
  `[patch.crates-io]`) with one change: the leader submits its own log
  append and replicates at once, counts itself in the commit quorum when
  its flush returns (at most 16 unflushed), and holds all replication
  and heartbeats while a flush is a heartbeat interval old, as before, so
  a stalled leader still loses the leadership. The state machine applies
  an entry only once the local log holds it durably
  (`LogProgress::wait_durable`). 3 members, every fsync 200 ms: lone
  write median 215–246 ms (was 433–438). `vendor/openraft/FASTETCD.md`.

### Fixed
- `tests/rolling_upgrade.sh` no longer stops when both sides are the same
  version (no pre-version backups dir).

## [v1.31.0] — 2026-10-13

### Changed
- Writes at etcd's rate (#142). A batch's puts, deletes and txns that
  cannot be refused half-way are applied up to 256 per commit
  (`MvccStore::apply_many`), each at its own revision with its own
  events, and a key's index (its whole history) is written once per
  commit instead of on every put; compares read only the key's current
  revision. Before, a hot key cost O(its history) per write and each of
  a batch's proposals was its own write-behind commit. Build VM, 1000
  clients, etcd v3.7.2 `benchmark`: put 1.5–6.3k → 31.7k / 28.7k/s
  (etcd 25.5k / 23.8k), txn-put 3.0–20.5k → 20.2k / 25.6k/s (etcd
  26.8k / 22.2k); 3 members put 9.8k (etcd 9.2k), txn-put 9.0k (etcd
  8.4k). `docs/benchmarks/etcd-vs-fastetcd.md`.

### Added
- `tests/bench/compare.sh`: `FASTETCD_TAGS=tree` benches this checkout,
  `WORKLOADS` picks workloads, `PERF=1` records a profile around the
  1000-client put.

## [v1.30.0] — 2026-10-13

### Added
- The metrics listener (`--listen-metrics-url`) serves `/health`,
  `/livez`, `/readyz` and the per-check routes with the client port's
  answers, as etcd serves them on `--listen-metrics-urls`, so a probe
  holding no client certificate can check a member whose client port is
  mutual TLS (#133, stormcos#192). The listener is now an axum router;
  `/metrics` and `/` are unchanged, any other path is 404.
  `tests/metrics_health.sh`: an mTLS member, probed with no certificate.

## [v1.29.0] — 2026-10-08

### Added
- A watch created with `fragment` gets a large response in parts, as
  etcd's `sendFragments` (#58): a response of `--max-request-bytes`
  (unset: 1.5 MiB) or more with two or more events is split into whole
  events, in order, each part under it (an event over it goes alone), all
  but the last `fragment: true`; clientv3 joins them. Live events and
  history replay alike; watchers without `fragment` unchanged.
  `tests/clientv3_fragment.sh`: clientv3 v3.5.17 with a 2 MiB receive
  limit gets a 3.2 MiB response joined (without `fragment`: received
  message larger than max).

### Documentation
- Disk stalls (03-deploy): a fsync stuck on a stormblock ublk volume
  shows in the engine's `GET /api/v1/health` `ublk_stuck`; #138's stall
  on server3 was stormblock#334 (fixed in stormblock) (#138).

### Changed
- Test-fixture credentials marked `not a secret` (inline, or
  `.github/secret_scanning.yml` for files that cannot hold a comment) —
  owner.

## [v1.28.0] — 2026-10-08

### Added
- `--log-level` and `--max-request-bytes` do what etcd's do (#54); both
  were accepted and ignored. `--log-level` (`ETCD_LOG_LEVEL`): debug,
  info, warn, error, panic / fatal (logged as error); an unknown value
  stops startup; `RUST_LOG`, when set, still wins (logging is now set up
  after the flags are parsed). `--max-request-bytes`
  (`ETCD_MAX_REQUEST_BYTES`): a write whose log entry is larger is refused
  with `InvalidArgument` `etcdserver: request is too large` (gRPC and the
  v3 gateway), and the client port's gRPC receive limit is it + 512 KiB,
  as etcd's (`grpcOverheadBytes`). Unset: as before (the 4 MiB receive
  limit, no proposal check).

### Documentation
- 01 (logging goes to stdout, not stderr; the two flags), README.

## [v1.27.2] — 2026-10-08

### Fixed
- The build is warning-free (#78): the unused `RedbEngine` import in
  `crates/server/src/main.rs`, there in every build log since 1.8, is gone,
  and so is a needless `mut` in fastetcd-bench (from #104). A standing
  warning hid new ones, and sc-build's failure extraction had taken
  warnings for issue titles (stormcentral#40).

### Documentation
- 02-testing: the `-D warnings` check before a release.

## [v1.27.1] — 2026-10-08

### Fixed
- `fastetcd-bench` no longer panics on the first failed RPC (#104): every
  RPC was `unwrap()`ed, so a leader change in a 3-member run, or a broken
  connection at 1000 clients, ended the run with no numbers. Errors are
  counted by gRPC code; transient ones (`Unavailable`,
  `DeadlineExceeded`, `Aborted`, `Unknown` "transport error") are retried
  with a growing backoff (50 ms × try, up to 8); connects too; an
  operation that never succeeds counts as given up. The summary prints
  `errors: N attempts failed (…); M operations gave up` (put / get,
  read-under-load, keepalive; a broken keep-alive stream is opened again).

### Added
- `CHURN=1` for `tests/read_latency.sh`: the leader is restarted
  `CHURN_AFTER` seconds into each bench. Two 3-member put runs with it:
  416–1 547 puts/s, 320–448 `Unavailable` and 64 `Unknown` attempts
  retried, 0 given up.

### Documentation
- 01 (the bench's errors), 02 (`CHURN`).

## [v1.27.0] — 2026-10-08

### Added
- On server3 fastetcd wrote nothing for 70+ minutes and nothing
  said which operation had hung. Now a WAL fdatasync or a checkpoint that
  has run for 10 s is reported every 10 s at WARN (target
  `fastetcd::stall`), naming which and for how long, with the entries or
  applied index, and `fastetcd_wal_fsync_inflight_seconds` /
  `fastetcd_checkpoint_inflight_seconds` show it on `/metrics`. From the
  metrics captured during the stall (write-behind layers empty, the
  checkpoint's durable index 5 behind applied): a checkpoint's fsync of
  the data file was the one that never returned.

### Documentation
- 03 (a stuck fsync, the metrics).

## [v1.26.0] — 2026-10-08

### Added
- `--auth-token-ttl` (seconds, default 300, as etcd;
  `FASTETCD_AUTH_TOKEN_TTL` / `ETCD_AUTH_TOKEN_TTL`; 0 refused). A token
  expires that long after its last use on a member, as etcd's simple
  tokens do (`simpleTokenKeeper`): each use renews it, each member times
  its own copy (the token is replicated, its timer is not), expiry needs
  no raft entry, and expired tokens are purged at most once a second, so
  memory no longer grows with every login. An expired token gets
  `etcdserver: invalid auth token` (#105), on which clients authenticate
  again. They used to live until the user was deleted, its password
  changed, or the member restarted.

### Documentation
- 01 (the flag), 03 (auth: token lifetime; the no-token /
  bad-token codes since #105).

### 2026-10-08 — the test container on a test machine (#36)
- 02-testing: the first run through stormcentral's pipeline on
  a test machine (3070765391, pvetest2) passed; the node checks skip
  while the client port is mutual TLS and the Job has no client pair
  (stormcentral#555).

### 2026-10-08 — how the golden ships (#81)
- 03-deploy § How fastetcd reaches a StormCOS node, the README
  and the CLAUDE.md pillar said the golden is built from `/root/fastetcd`
  on dev at whatever `main` is. It is a special golden staged by
  stormcentral (`stormcentral component stage fastetcd`, stormcos's
  `build-goldens.sh` in stage mode, on a build VM, from fetched trees at
  `main`'s tip; no `/root`). Rewritten from stormcos 27add14: the stormd
  argv (mutual TLS on 2379, metrics on 0.0.0.0:2381, `FASTETCD_DATA_DIR`),
  the TCP liveness probe, the `fastetcd-data` (1G) and `fastetcd-backup`
  (2G) volumes with `FASTETCD_BACKUP_DIR`, the 30-kube start on
  sno/master. dev.g8.lo is retired: sc-build runs on build VMs (README,
  02, 03).

## [v1.25.1] — 2026-10-08

### Fixed
- An auth change made through one member right after one made through
  another could be refused as divergence (`FailedPrecondition`, "members
  hold different auth state", `fastetcd_auth_diverged` 1) when a member
  had not applied the first change yet: the gate compared digests once.
  It now surveys again, every 50 ms for up to 3 s, before calling it
  divergence (a member behind catches up; tables that differ from before
  1.5 do not). Found by the new rolling-upgrade test setting up auth
  through etcdctl over three endpoints (#65). Test
  `auth_replication::a_member_behind_by_an_entry_is_not_divergence`
  (a member answering two surveys late; without the re-survey, refused).

- The pre-version safety backup (`<data-dir>/backups`, taken when a new
  version first opens a data dir) is taken before anything writes again.
  From 1.12 it came after the raft log had moved into the WAL, which
  clears the data file's own log, so the copy meant for rolling back
  lacked the log entries not yet applied. Found by the rolling-upgrade
  test (the members' logs had the move first), which now checks the
  order (#65).

### Added
- `tests/rolling_upgrade.sh <from> [<to>]`: a real rolling upgrade or
  downgrade of three member processes under writes, with auth and a
  lease, checked end to end (#65). Run: v1.9.0 → this, v1.24.1 → this,
  this → v1.24.1.

### Documentation
- 02-testing (the script), 03 (tested rolling upgrades).

## [v1.25.0] — 2026-10-07

### Changed
- `/health`, `/livez` and `/readyz` check what etcd's check (#69,
  `crates/server/src/health.rs`; etcd release-3.5 `etcdhttp/health.go`).
  They always answered healthy. `/health`: an alarm on this member
  (`ALARM NOSPACE` / `ALARM CORRUPT`, `?exclude=` to skip), no leader
  (`RAFT NO LEADER`, unless `?serializable=true`), then a keys-only read,
  linearizable unless serializable, within 5 s + 2x the election timeout
  (`RANGE ERROR:…`): 503 `{"health":"false","reason":…}`, else 200
  `{"health":"true","reason":""}`. `/livez`: `serializable_read`.
  `/readyz`: `data_corruption`, `serializable_read`, `linearizable_read`,
  `non_learner`; per-check routes, `?exclude=`, `?verbose`; 503 with
  `[-]<check> failed: …` lines. A member restored from a backup (CORRUPT,
  #37) is unhealthy and not ready until disarmed, as etcd's.
- `grpc.health.v1` follows `/readyz` (every service and `""`, checked
  every second); it was SERVING from start to end.
- Helm chart: liveness `GET /livez`, readiness `GET /readyz` (were gRPC
  health probes, which would now restart members on quorum loss).

### Added
- `etcd_server_health_success_total` / `etcd_server_health_failures_total`.
- Tests `health_checks.rs` (healthy, NOSPACE, CORRUPT, no leader,
  excludes, verbose, per-check routes); `health_http.rs` checks the
  binary's bodies and grpc.health.v1.

### Documentation
- 03 § Health checks; 01, README.

## [v1.24.1] — 2026-10-07

### Fixed
- Write-behind back-pressure no longer waits behind the checkpoint's
  fsync (#93). The checkpoint (`WriteBehind::sync`) held the flush lock
  through redb's durable commit, an fsync of everything it had just
  written, so an apply over `--write-behind-bytes` (and the client
  waiting on it) waited for that whole fsync. Now it flushes the layers
  under the lock, fdatasyncs the data file with no lock held
  (`KvStore::presync`: redb 2.6.3's non-durable commit has already
  written its pages into the file), then flushes what came meanwhile and
  commits durably, which has little left to write. A commit over the
  budget waits only for a write-out. Test: with an engine whose fsync
  takes 1 ms per KiB written since the last (a 2 s checkpoint), the
  slowest over-budget commit during it is well under 0.5 s; with the
  old `sync` it waited 1.96 s.
- Back-pressure also when more than 1024 layers are held
  (`MAX_LAYERS`): every commit copies the layer list and every read walks
  it, so a checkpoint that could not keep up let thousands pile up.

### Added
- Metrics `fastetcd_write_behind_backpressure_seconds_total`,
  `fastetcd_write_behind_presync_seconds_total`; `tests/read_latency.sh`'s
  METRICS=1 prints the write-behind lines.

### Documentation
- 00 (write-behind), 03 (writes, metrics).

## [v1.24.0] — 2026-10-07

### Added
- etcd's process metrics on `/metrics`:
  `process_resident_memory_bytes`, `process_virtual_memory_bytes`,
  `process_cpu_seconds_total`, `process_start_time_seconds`,
  `process_open_fds`, `process_max_fds` (`crates/server/src/
  process_metrics.rs`, from `/proc/self`), so a member's RSS can be
  watched off the node (#84) and etcd dashboards' process panels work.
- `READ_ONLY=1` for `tests/bench/blade_getlatency.py`: GETs and
  LISTs of kube-system's Leases only, for a member that cannot write.
- `tests/bench/blade_getlatency.py <node>`: rustkube's
  get-latency / lease-churn load (40 clients renewing their own Lease and
  listing) against a test node's apiserver, with GET and renewal
  percentiles and fastetcd's WAL / checkpoint / write-behind metrics read
  off the node (:2381). Its first run on server3 found #138.

### Documentation
- `docs/benchmarks/blade-server3.md` § Reads: apiserver GET of
  the cilium-operator lease on server3, p99 2.9–6.4 ms idle, 9.4–12.1 ms
  at 4 300–4 700 GETs/s; value cache 99.8% hits over the day. 03 §
  Memory: the process metrics.

## [v1.23.1] — 2026-10-07

### Fixed
- Auth errors use etcd's codes and texts (#105, #127), so clientv3,
  etcdctl and client-go recognise them (they match by message). A token
  a member does not know (it restarted, or has not applied that
  `Authenticate` yet) is `Unauthenticated` `etcdserver: invalid auth
  token`, and no token `InvalidArgument` `etcdserver: user name is
  empty`: clientv3 now re-authenticates and retries by itself, where it
  used to fail for good. A denied call is `etcdserver: permission denied`
  (detail at debug); a bad name or password `InvalidArgument`
  `ErrAuthFailed`; `Authenticate` with auth off `ErrAuthNotEnabled`; a
  password change during `Authenticate` `ErrAuthOldRevision` (clientv3
  retries); user/role not found or existing and no root user on
  `AuthEnable`: etcd's `FailedPrecondition` texts; empty user/role name
  and a missing permission: etcd's `InvalidArgument` texts
  (`crates/server/src/etcd_errors.rs`). Behaviour changes, as etcd: a
  tokenless call is `InvalidArgument` (was `Unauthenticated`; on the
  gateway 400, was 401), and `Authenticate` is refused while auth is off.

### Added
- `tests/clientv3_reauth.sh [baseline-ref]`: etcd's Go client (v3.5.17)
  keeps one client across a member restart that loses every token. This
  tree passes; v1.23.0 fails with its own text.

### Documentation
- 03 § Auth errors.

## [v1.23.0] — 2026-10-07

### Changed
- A lease keep-alive is no longer a raft proposal (a WAL fsync
  and an apply each). As etcd's lessor: the leader confirms it still
  leads and renews the lease in RAM (`crates/raft/src/lessor.rs`); a
  follower forwards it (`ForwardWrite`, renewed there by a 1.23 leader);
  TimeToLive is answered by the leader (new peer RPC `LeaseTimeToLive`;
  a follower of an older leader answers itself, as before); expiry uses
  the later of the persisted deadline and the RAM renewal, and is still a
  `LeaseRevoke` through Raft.
- A new leader, or a restarted single
  member, gives every lease a full TTL from when it leads (etcd's
  `Promote`), since renewals live only in the old leader's RAM. A lease
  can outlive its TTL by up to one TTL across a leader change, which
  etcd's lease contract allows; it never expires early.

### Added
- RAM renewal waits until every member answers `ConfirmLeader`
  with 1.23 or later (the #56 version gate, now
  `fastetcd_raft::version_gate`): an older member made leader would
  expire every lease kept alive in RAM. Until then keep-alives go through
  Raft. Metrics `fastetcd_lease_renewals_total{path}`,
  `fastetcd_lease_promotions_total`.
- `fastetcd-bench --mode keepalive`, `tests/keepalive_bench.sh`
  (etcd's `benchmark lease-keepalive`); `BENCH_ARGS` for
  `tests/read_latency.sh`.
- `tests/bench/blade_pods.py`, the 5-pod run against a node's
  apiserver and fastetcd metrics.

### Documentation
- 00 (design rule 5), 03 (leases, mixed versions, metrics),
  presentation.

### 2026-10-07 — #95 measured on an X9 blade (#101)
- `docs/benchmarks/blade-server3.md`: the kubelet's status
  report on server3's spinning disk with fastetcd v1.18.0 (release
  11.91), 6 runs of 5 pods: p50 39.5 ms (v1.12: 236–1,040 ms; target
  < 30 ms not met), 7 of 30 at 0.29–0.82 s, each in a window of 300–550 ms
  WAL fsyncs; fastetcd not queueing (1.0–1.4 proposals per fsync).
  Follow-up: #135. Raw data in `docs/benchmarks/data/blade-server3/`.

## [v1.22.0] — 2026-10-07

### Added
- A `Txn` whose success or failure ops include a `Txn` runs, as
  in etcd since 3.3, instead of answering `Unimplemented`. As etcd's
  release-3.5 `applyTxn`: every compare, nested ones included, is
  judged on the state before the txn; the ops run in order in one write,
  at one revision, sub-revisions in execution order, and a Range sees
  earlier writes inside or outside a nested txn; a nested `ResponseTxn`
  carries its `succeeded` and its branch's responses. A refusal anywhere
  inside refuses the whole txn. The leader's precheck (#19, #49) follows
  the nested branches. Storage: `TxnOp::Txn(NestedTxn)` and
  `TxnOpResult::Txn`, appended last.
- A member older than 1.22 cannot decode a nested txn, so one
  is proposed only once every member answers `ConfirmLeader` with 1.22
  or later (`version_gate.rs`, cached per membership): an older member
  gets `FailedPrecondition` naming it, an unreachable one `Unavailable`.
  Flat txns are not gated.

### Documentation
- 00, 03 (mixed versions), README, presentation.

## [v1.21.0] — 2026-10-07

### Added
- `fastetcd-ctl` takes etcdctl's `--cacert`, `--cert` and
  `--key` (and `ETCDCTL_CACERT`/`_CERT`/`_KEY`), so `status`, `defrag`,
  `alarm`, `snapshot-save` and `auth members`/`adopt` work against a
  member with `--cert-file`, and with `--client-cert-auth` (the
  certificate's CN is the user when auth is on). `--cacert` is required
  for `https://`; TLS options with `http://`, or `--cert` without
  `--key`, are refused naming the flag. A scheme-less endpoint is
  `https://` with TLS options, else `http://`, as in etcdctl. All
  commands share one connection, and `--user`'s token now goes on every
  command (it went only on `auth`). `tests/ctl_tls.sh`: real binaries,
  an openssl CA, 31 checks.

### Documentation
- 01 (ctl options), 02 (`ctl_tls.sh`; #45 no longer a known
  flake), 03 (TLS note), presentation.

## [v1.20.1] — 2026-10-07

### Fixed
- Beginning to receive a snapshot rolled off the retained one,
  before anything was known about the transfer (#45). openraft resends a
  snapshot whose `InstallSnapshot` timed out, even once the first copy is
  installed, and then drops the duplicate (`snapshot last_log_id <=
  committed`), so the resend deleted the snapshot just installed and the
  member was left with none (rebuilt on demand, at a cost). Caught in the
  logs of `snapshot_transfer_grpc` on dev (the "flaky" test, ~1 in 5 on a
  loaded box): install took 1.4 s, the leader's RPCs timed out and
  resent, `rolled off an old snapshot index=199`, then `No need to
  install snapshot`. Retention is now enforced when a received snapshot
  is adopted; a full disk is still handled by the receive's ENOSPC path
  (discard retained, write again). A member receiving a snapshot holds
  one extra copy while the disk has room.

## [v1.20.0] — 2026-10-07

### 2026-10-07 — older members kept from a batched log (#77)
- **feat:** A member records that its log has held a batched entry
  (`mvcc_meta` `batched`, set by the first applied batch, carried by
  snapshots, never cleared; gauge `fastetcd_log_has_batched`), so "has
  this cluster batched?" has an answer (#77). Only docs guarded against
  putting a member older than 1.10, which cannot decode a batch and stops
  at the first, behind such a log.
- **feat:** With that set, `MemberAdd` asks the new member `ConfirmLeader`
  first and refuses one older than 1.10 (FailedPrecondition, naming it);
  one not reachable yet is added as a learner (the usual `member add`,
  then start order), and `MemberPromote` (or adding it as a voter) needs
  it to answer as 1.10 or later.
- **feat:** The leader asks every member every 30 s while the log holds
  batches; one answering as older (a downgrade) is logged as an error and
  counted in `fastetcd_members_unable_to_read_batches`.

## [v1.19.0] — 2026-10-07

### 2026-10-07 — fastetcd-migrate imports leases and auth (#60)
- **fix:** `fastetcd-migrate` read only etcd's `key` bucket (#60): keys
  kept lease ids no lease backed, so they never expired, and users, roles
  and `auth enable` were lost. It now grants every lease in the `lease`
  bucket (id kept; the TTL etcd restores with, remaining if recorded,
  else full; at least 2 s) before the keys, imports a key whose lease the
  snapshot lacks without one (counted, warned), and imports roles,
  permissions, users (roles, `no_password`, bcrypt hash as is) and the
  enabled flag through the server's own auth operations. The summary
  line gives leases, users, roles and whether auth is on.
- **feat:** `Authenticate` also verifies bcrypt password hashes (etcd's),
  so users migrated from etcd keep their passwords; passwords set in
  fastetcd stay argon2. New dependency `bcrypt` 0.15.
- **fix:** `fastetcd-migrate` could not read any file etcd wrote
  (`open bolt: invalid database`); its tests passed only because their
  BoltDB files were written by the same crate that read them. The
  bbolt-rs crate uses its own magic number unless built with `compat`,
  and even then refuses a file without a freelist ("PGID_NO_FREE_LIST not
  currently supported"), which is how etcd always writes (`NoFreelistSync`).
  The tool now reads BoltDB itself (`crates/migrate/src/bolt.rs`,
  read-only: meta pages with their checksum, branch and leaf pages,
  overflow pages, inline buckets; positioned reads, so a large snapshot is
  not held in memory). bbolt-rs only writes the tests' fixtures, with Go
  bbolt's magic. And `etcdctl snapshot save` writes the database followed
  by its 32-byte SHA-256: as etcd's own restore does, a file whose
  size % 512 == 32 has its hash checked (a mismatch is refused) and cut
  off, through a temporary copy; a file without one (a member's
  `member/snap/db`) is read as it is.
- **fix:** `--preserve-revisions` attached a key to every lease any of
  its records named, deleted generations included; `bulk_load_records`
  now attaches only a live key's latest record.
- **test:** `tests/migrate_e2e.sh` (real etcd v3.5 → snapshot → migrate →
  fastetcd, checked with etcdctl); round-trip test with leases, an
  orphaned lease id and auth, in both modes; bcrypt verify unit test.

## [v1.18.0] — 2026-10-07

### 2026-10-07 — `--snapshot-count` counts writes (#80)
- **fix:** `--snapshot-count` and `--max-in-snapshot-log-to-keep` count
  writes (proposals), as etcd's do, not raft log entries (#80). Since
  1.10 an entry can be a batch of hundreds of writes, and openraft's
  policy counts entries, so the log between snapshots, and what a purge
  kept, held far more than the flags (and `fastetcd sizing`) say. The
  state machine now counts the writes in each entry it applies
  (`snapshot_policy::ProposalLog`), and a task on every member triggers a
  snapshot once `--snapshot-count` writes are applied since the last,
  and after it purges the log to about `--max-in-snapshot-log-to-keep`
  writes (`Raft::trigger().snapshot()` / `purge_log`). openraft's
  entry-counted policy stays as a backstop. Test: 300 writes batched into
  few entries snapshot at 200 writes and purge to >= 100.

### 2026-10-07 — election timeouts are settable (#103)
- **feat:** `--heartbeat-interval` and `--election-timeout` (ms, etcd's
  names; `ETCD_HEARTBEAT_INTERVAL` / `ETCD_ELECTION_TIMEOUT`), defaults
  unchanged (250, 1000; the election range is [t, 2t)). The timeouts were
  fixed, and a 3-member cluster lost its leader under heavy writes on a
  stalling disk (#103). The cause, from openraft 0.9.24: a leader's
  heartbeats come from RaftCore's tick, and RaftCore waits for each
  append's fsync, so a leader is silent for as long as its fsync stalls,
  and past the followers' timeout plus openraft's leader lease (3–4 s by
  default) they elect another. Raising `--election-timeout` above the
  disk's worst stall keeps the leader. The election timeout must be at
  least 2x the heartbeat (etcd asks 5x; the defaults predate it) and at
  most 50 s.
- **feat:** A WAL fsync longer than the election timeout is logged as
  such (`slow raft WAL fdatasync, longer than the election timeout`),
  naming the flag.
- **test:** `multinode_fastpath`: with the leader's fsyncs stalled 6 s
  (`WalLogStore::set_sync_delay`), a 1 s election timeout elects again;
  a 10 s one keeps the leader and term, with the leader's disk alone or
  every member's stalled. (With every disk stalled at a 1 s timeout the
  outcome depends on timing, from no election to 40 terms of churn with
  no leader, so it is not asserted.)

### 2026-10-07 — 3-member write maxima attributed (#83)
- **docs:** The multi-second write maxima on a 3-member cluster under
  `tests/read_latency.sh` are the shared build disk's, not fastetcd's
  (#83). Measured on main (v1.17.1), disk vs tmpfs interleaved, twice:
  on disk the max was 1.57–2.18 s with every member's longest WAL fsync
  0.80–1.13 s at the same moment; on tmpfs (`DATA_ROOT=/dev/shm`) the max
  was 32–81 ms through the leader and a follower alike, at 4–7k
  writes/s, with no election. A write pays the leader's fsync and then a
  follower's in series (#97), which is why a stall shows doubled.

## [v1.17.1] — 2026-10-07

### 2026-10-07 — online defragment after a non-durable commit (#119)
- **fix:** `Maintenance.Defragment` (and the space monitor's reclaim)
  failed with "A transaction is still in progress" whenever the newest
  redb commit was non-durable, which every apply has been since #71:
  always on 1.9–1.11, and on a member taking writes since 1.12 (until
  the next checkpoint). redb refuses to compact then. The defragment now
  makes one empty durable commit under its exclusive lock before
  compacting. Found by the new test container's `medium` and `long`
  (#36).

### 2026-10-07 — test containers (#36)
- **test:** fastetcd's test container per stormcentral's test standard
  (#36): `test/` (crate `fastetcd-test`, a workspace member but not a
  default member, so the golden's build is unchanged), `test/build.sh`
  (static musl test binary + the commit's static `fastetcd`),
  `test/Containerfile` (`FROM scratch`), `test/requires.toml` (nothing
  beyond the namespace), `test/README.md`. `short`: the node's fastetcd
  (health, status, no alarms; KV, watch and lease round trips under
  `/storm-test/<run id>/`, removed; never anything cluster-wide on the
  live store) and the commit's binary serving. `medium`: compaction and
  watch history, lease expiry, RBAC, NOSPACE recovery, snapshot restore,
  SIGKILL durability, 3-member leader loss, all on the suite's own
  members. `long`: night waves (ramp, hold, drain) sized from the pod's
  cgroup, with a throughput and residue trend. `tests/test_container.sh`
  runs all three in an sc-build job.

## [v1.17.0] — 2026-10-07

### 2026-10-06 — a batch takes what queued, bounded by bytes (#94)
- **perf:** A batch of proposals takes everything that queued, up to
  4096 (was 256) or 512 KiB (unchanged), so with 1000 clients waiting
  one fsync carries hundreds of writes instead of at most 256 (#94, P1;
  etcd carries ~350–450 there). Test: 1000 writers on a 200 ms fsync.
- **fix:** A follower far behind on large log entries could never catch
  up: openraft put as many entries as the log reader returned (up to
  300) in one AppendEntries, the peer port decoded at most 4 MiB, the
  follower refused the message, and the leader sent it again, forever
  (8 full batches of 512 KiB were enough); and openraft gives each
  AppendEntries one heartbeat interval (250 ms) to be sent, appended and
  fsynced, resending a slower one at the same size. The WAL reader now
  hands replication at most 1 MiB of entries per AppendEntries (always at
  least one entry), and the peer
  port decodes up to 16 MiB (`PEER_MAX_DECODE_BYTES`), for one client
  write near the client port's own 4 MiB limit.

## [v1.16.1] — 2026-10-06

### 2026-10-06 — lease RPCs are authorized (#47)
- **fix:** With auth on, the lease RPCs are checked against the keys
  attached to the lease, as etcd's are (#47, P1). Any logged-in user
  could revoke any lease (deleting keys it cannot write), renew it, list
  its keys or every lease, and attach keys to a lease whose other keys it
  cannot write. Now, root exempt: `LeaseRevoke` and `LeaseKeepAlive` need
  write on every attached key (a denied keep-alive ends the stream);
  `LeaseTimeToLive` with `keys: true` needs read on each; `LeaseLeases`
  needs read on every key of every lease; a `Put` naming a lease, and
  every put in either branch of a `Txn`, needs write on the keys already
  on it. Rules from etcd release-3.5's source (`checkLeaseRenew` and
  `checkLeaseLeases` were not in the issue's list). New
  `MvccStore::lease_attached_keys` / `all_lease_attached_keys`. Tests:
  `crates/server/tests/authz_lease.rs`.

## [v1.16.0] — 2026-10-06

### 2026-10-06 — leases in raft snapshots (#41)
- **fix:** Raft snapshots carry the lease tables (#41, P1). A snapshot
  held the MVCC and auth tables only, so a member caught up by one had
  no record of leases granted before it and kept stale ones of its own:
  its keys on those leases never expired there, and a revoke deleted
  them on every other member but not on it. A snapshot now carries
  `lease` and `lease_keys` (`LeaseTables`) in a second trailer after the
  auth trailer, and an install replaces every lease row the member had.
  Compatible both ways: a 1.5–1.15 member reads the payload and the auth
  trailer and ignores the new one; a snapshot from an older leader
  leaves the lease tables alone, as before. Members caught up by a
  snapshot before this keep wrong lease tables until re-added
  (03-deploy § Leases in raft snapshots). Moving #19's lease check to
  apply is #115.

### 2026-10-06
- **docs:** The presentation's open-issues slide no longer lists #61.

## [v1.15.0] — 2026-10-06

### 2026-10-06 — a live snapshot can be restored (#61)
- **fix:** A live snapshot can be restored (#61, P1). `Maintenance.Snapshot`
  (`etcdctl snapshot save`, `fastetcd-ctl snapshot-save`) streamed the
  raft snapshot body, which `fastetcd restore`, `fastetcd-migrate` and
  etcdctl all refuse, and which lacks leases and node metadata anyway.
  It now streams the `--backup-dir` backup format: every table (through
  the write-behind layer, so every applied write), one point in time,
  SHA-256 at the end, encoded straight into the stream (no temp file,
  no second copy in memory). `fastetcd restore <file>` restores it.
  `fastetcd-ctl snapshot-save` writes `<file>.part`, checks the
  checksum, then renames it. `fastetcd restore` on an old raft-snapshot
  file says what it is. **Changed:** the bytes `Maintenance.Snapshot`
  streams are a different format (neither was BoltDB).

## [v1.14.1] — 2026-10-06

### 2026-10-06 — boolean flags take values; the chart's pods start (#53)
- **fix:** Boolean flags take values as etcd's do (#53, P1). They were
  clap switches, so `--auto-defrag=false` and `--upgrade-backup=false`
  were parse errors (only the env var set to exactly `false` turned
  them off), and the Helm chart's `--auto-defrag=true` stopped every pod
  at argument parsing; `--client-cert-auth=true` failed the same way.
  Now `--flag` alone is true, `--flag=true|false|1|0` sets it, and the
  env vars take true/false, 1/0, yes/no, on/off. For
  `--auto-defrag`, `--upgrade-backup`, `--enable-grpc-gateway`,
  `--client-cert-auth`, `--peer-client-cert-auth`,
  `--force-new-cluster` and `--enable-pprof`. Every form accepted
  before still works (`--enable-grpc-gateway false` too).
- **test:** `tests/chart_args.sh` renders the Helm chart and starts the
  rendered pod command (defaults, `space.autoDefrag=false`, bool flags
  in `extraArgs`), checking it serves.

## [v1.14.0] — 2026-10-06

### 2026-10-06 — a request that cannot apply stops no member (#49)
- **fix:** A request that cannot apply no longer stops every member
  (#49, P0). A put with `ignore_value`/`ignore_lease` on a missing key
  (alone, in a Txn, or in a batch with other clients' writes), `Compact`
  at a future revision, at 0 or below the compacted one, a keep-alive of
  a lease that does not exist, a `LeaseGrant` with TTL <= 0 and a Txn
  `Range` at a compacted or future revision failed inside raft apply,
  which openraft turns into a storage error that stops the state machine
  on every member, and again on every restart as the entry replays. Each
  is now a refusal (`Refusal`, raised before anything is written; a new
  `FastetcdLogResponse::Refused`): the state machine answers it and keeps
  applying, the rest of a batch included. The leader also refuses them
  before proposing (`precheck.rs`). Clients get etcd's errors:
  `etcdserver: key not found` (InvalidArgument), `etcdserver: mvcc:
  required revision has been compacted` / `is a future revision`
  (OutOfRange, also on a plain Range, which used to carry fastetcd's
  own text), lease not found (NotFound); a keep-alive of a missing lease
  answers TTL 0, and a grant of TTL <= 0 gets 2 s, as in etcd. A member
  older than 1.14 still stops on such an entry (03-deploy).
- **feat:** A raft WAL fdatasync of 1 s or more is logged at WARN
  (`slow raft WAL fdatasync`, `took_ms`), as etcd logs a slow fdatasync,
  so a write stall can be matched to the disk (#83).
- **test:** `fastetcd-bench --mode read-under-load` prints when its
  slowest writes started (UTC); `tests/read_latency.sh` with `METRICS=1`
  prints leader-change and proposal metrics and the members' election
  and slow-fsync lines, and `DATA_ROOT=/dev/shm` runs it on tmpfs (#83).

### 2026-10-05
- **docs:** `docs/presentation.md`, a 12-slide Marp deck of fastetcd's
  purpose and functionality (#27): the problem, its place in StormCOS
  (stormcentral's graph), one architecture diagram, what works today
  from the code, measured performance, interfaces, how it ships (special
  golden, stage mode) and runs (stormd), open issues that matter, and
  planned work on its own slide. Linked from the README.

## [v1.13.0] — 2026-10-03

### 2026-10-03 — group commit on a slow disk (#95, #94)
- **perf:** Group commit: concurrent writes share one WAL fsync. openraft
  0.9's RaftCore appends one log entry at a time and waits for its fsync
  (`append_to_log` awaits `LogFlushed`; #85 assumed it did not), so the
  proposer is where writes are grouped. It now keeps one batch in RaftCore
  (was three): the next is formed when the previous is answered, from
  everything that arrived meanwhile. With three, batches queued in
  RaftCore behind each other, RaftCore could not answer one while it
  waited on the next one's fsync, and a write waited ~4 fsyncs; on a slow
  disk 20 writers got ~4 writes per fsync, now ~10.
- **perf:** Checkpoints are paced: after one that took `d`, the next waits
  at least `4·d`. On a slow disk a checkpoint took about the 100 ms
  interval, so they ran back to back and every WAL fsync queued behind
  the data file's writes (fsync 35 → 119 ms on benchslow). Unchanged on
  a fast disk.
- **feat:** Metrics `fastetcd_wal_entries_synced_total`,
  `fastetcd_wal_proposals_synced_total` (writes per fsync = their rate /
  the fsync rate) and `fastetcd_checkpoint_pace_seconds`.

### 2026-10-03 — upstream etcd vs fastetcd, side by side (#90)
- **docs:** `docs/benchmarks/etcd-vs-fastetcd.md`: etcd v3.7.2 vs fastetcd
  v1.11.0 and v1.12.0 on three disks (build box SSD, a pve VM on SSD, a
  pve VM throttled to ~6 fsyncs/s), 1 and 3 members: etcd's own
  `benchmark` workloads, SIGKILL durability, resources, and rustkube's
  apiserver rig. Raw CSVs and summaries in `docs/benchmarks/data/`.
  In short: under Kubernetes-shaped load v1.12's GET p99 is 10–800x lower
  than etcd's (1.0 vs 835 ms on the slow disk) at a similar write rate;
  etcd keeps more raw write throughput (1.3–6x), most on the slow disk
  (#94), and much faster lease keepalives (#92). No server lost an
  acknowledged write in 21 crash-restarts.
- **test:** `tests/bench/compare.sh <etcd-version>` (downloads and checks
  etcd, builds its `benchmark` with a downloaded Go, builds fastetcd tags;
  `MEMBERS`, `PARTS`, `BENCH_TIMEOUT`, sizes), `tests/bench/extract.py`,
  `tests/bench/report.py`. `fastetcd-bench --mode durability-write` /
  `durability-check`.
- **chore:** `.gitignore` no longer hides `docs/benchmarks/data/`.

## [v1.12.0] — 2026-10-02

### 2026-10-02 — streaming writes: the raft log is a sequential WAL (#85, P1)
- **perf:** The raft log moved out of the data file into a write-ahead
  log in `<data-dir>/wal/`: checksummed records appended to segments
  written full of zeros in the background before use
  (`--wal-segment-bytes`, 16 MiB), so a sync converts no extents. A client's write now waits
  for one sequential append-and-`fdatasync` instead of a durable redb
  commit, which also wrote every B-tree page the applies since the last
  one had dirtied (seeks on a spinning disk). One writer thread syncs
  everything appended while the previous sync ran (group commit), and
  openraft is told each append is durable afterwards, so RaftCore does
  not wait on the disk.
- **perf:** Applies no longer touch the data file. A write-behind layer
  in front of redb (`crates/storage/src/write_behind.rs`) holds each
  applied batch in RAM, visible to reads at once (a snapshot is the
  held batches plus a redb snapshot, merged). A checkpoint every
  `--wal-checkpoint-interval-ms` (100) or `--wal-checkpoint-entries`
  (10000) applied entries writes them into redb as one commit and makes
  it durable; applies never wait on that fsync. Past
  `--write-behind-bytes` (64 MiB) held, an apply writes them out first.
  A crash loses at most the applies since the last checkpoint, and the
  WAL replays them. WAL segments are deleted only once a checkpoint
  covers every entry in them.
- **feat:** `--wal-cache-bytes` (64 MiB): recent raft entries kept in RAM
  for replication. Metrics `fastetcd_wal_*`, `fastetcd_checkpoint*` and
  `fastetcd_write_behind_*`. `tests/read_latency.sh` with `METRICS=1`
  prints them after a run.
- **perf:** Measured with `tests/read_latency.sh v1.11.0` on dev's disk,
  one member, two rounds: writes 601 → 1662/s and 693 → 1513/s, write
  p50 44 → 18 ms, p99 135 → 111 and 125 → 135 ms, linearizable read p99
  50 → 0.6 ms.
- **feat:** In-place upgrade: on the first start the log is copied from
  redb's `raft_log`/`raft_meta` into a new WAL (built in `wal.tmp/`,
  renamed), then `raft_log` is cleared. One-way: do not downgrade a
  member below this version afterwards. The vote and purge point stay
  mirrored in `raft_meta`, so a backup restores to a consistent log.
- **fix:** Restoring a data file (corruption recovery, `fastetcd restore`)
  moves `wal/` and `snapshots/` aside with the replaced file
  (`*.corrupt.<ts>` / `*.replaced-<ts>`); `fastetcd restore` used to leave
  newer raft snapshots in place.
- **docs:** 00-design, 01-configuration (new flags), 03-deploy (storage
  layout, write path, upgrade note), 04-disk-space (three WAL segments
  in the sizing model; ladder unchanged), 05-backup-and-recovery, README.

## [v1.11.0] — 2026-10-02

### 2026-10-02 — a GET of a hot key reads nothing from disk (#82, P1)
- **perf:** Every key's index is resident in RAM, as etcd's `treeIndex`
  is: loaded from `mvcc_idx` at open (in chunks), changed only after the
  engine commit it describes and under the store's write lock, so it is
  never ahead of the disk. Range, Txn compares, apply and compaction use
  it; compaction no longer reads the whole index table. A Range with a
  limit now reads only the records it returns.
- **feat:** A latest-value cache: the newest record of recently used
  keys, a sharded LRU bounded by `--value-cache-bytes` (default the
  smaller of 128 MiB and 5% of the cgroup limit or RAM; `0` = off).
  Writes put what they wrote in it, deletes remove it, a latest-revision
  read that missed fills it. An entry is used only at the exact revision
  the index names, so a read can come out faster but never different.
  Values over `--value-cache-max-entry-bytes` (256 KiB) are not cached.
- **feat:** `--engine-cache-bytes` sets redb's page cache, 256 MiB by
  default (redb's own default is 1 GiB), so memory is about the two
  budgets plus the index.
- **feat:** Metrics `fastetcd_value_cache_{hits,misses,evictions}_total`,
  `fastetcd_value_cache_{bytes,entries,budget_bytes}`,
  `fastetcd_key_index_{keys,bytes}`, and the histogram
  `fastetcd_mvcc_get_duration_seconds{cache=hit|miss}`.
- **fix:** A raft snapshot install commits the new tables and reloads
  the revision counters (and now the index) under the store's write
  lock (`MvccStore::install_tables`); before, a read could run between
  the commit and the reload and see new data at the old revision.
- **perf:** The leader's lease precheck (#19) no longer holds the
  store's write lock while it evaluates a Txn's compares, and skips them
  when neither branch names a lease. Holding it queued every CAS Txn with
  the apply loop (found benchmarking this change: writes -15%, 4-6 s
  stalls).
- No change to the data file or the wire: any version opens the file.
- **docs:** `docs/03-deploy.md` § Memory, `docs/01-configuration.md`
  § Memory, README.

### 2026-10-02 — documentation from the code, since 2026-09-25
- **docs:** `--snapshot-count` counts raft log entries, and since 1.10
  an entry can be a batch of up to 256 writes, so it is not etcd's
  per-proposal count (`docs/01-configuration.md`, `docs/04-disk-space.md`).
- **docs:** the sizing model's raft-log term assumes 2 KiB per entry;
  batched entries can be up to 512 KiB, so a busy cluster can carry more
  log between snapshots than `fastetcd sizing` shows (filed #80).
- **docs:** README architecture shows the read index (`ConfirmLeader`)
  and the proposer (group commit); CLAUDE.md architecture, layout and
  plan status (#24, #26 shipped in v1.9.0; #21's decision is #68).

## [v1.10.0] — 2026-10-01

### 2026-10-01 — multi-member reads off RaftCore, batched proposals (#75, P1)
- **perf:** A leader with other voters serves linearizable reads without
  openraft's RaftCore queue. It confirms leadership itself over a new
  peer RPC, `ConfirmLeader`, which each member answers from the vote term
  its log store last saved (openraft saves a vote before granting it, so
  a quorum answering a term no newer than the leader's means no newer
  leader existed when the read arrived). One round at a time; reads that
  arrive meanwhile share the next. Followers' forwarded reads use it too.
  Any failure, older member or lost quorum falls back to
  `ensure_linearizable`.
- **perf:** The read index is the first index of the leader's term, not
  the commit index: the leader answers a write only after applying it,
  and earlier terms' writes lie below its blank entry. Reads no longer
  wait for the apply pipeline (about one fsync per read on one data
  file). Single members too.
- **perf:** Group commit. Proposals go through a `Proposer`: up to three
  `client_write`s in flight; what queues meanwhile goes as one
  `FastetcdLogEntry::Batch` (≤ 256 proposals, ≤ 512 KiB), one append and
  one fsync, each proposal at its own revision with its own answer.
  Forwarded writes are batched on the leader. Batches only once every
  member answers `ConfirmLeader`; re-checked on membership changes.
- **feat:** A batch's apply records `(index, done)` in `mvcc_meta` with
  each proposal's commit, so a crash mid-batch replays exactly what did
  not reach disk. New metrics: `fastetcd_read_index_total{path}`,
  `fastetcd_proposal_batches_total`, `fastetcd_proposals_batched_total`,
  `fastetcd_proposals_single_total`.
- **BREAKING (mixed versions):** once batched entries are in the log, a
  member older than this release cannot read it: do not add one, do not
  downgrade below it (docs/03-deploy.md § Multi-node). Rolling upgrades
  are safe: nothing is batched until every member is upgraded.
- **test:** `crates/raft/tests/batch_apply.rs`,
  `crates/server/tests/multinode_fastpath.rs`; `MEMBERS=3
  tests/read_latency.sh` for a local three-member cluster.
- Measured on dev (`tests/read_latency.sh v1.9.0`, 40 GET+CAS clients):
  one member, writes 170 → 540/s (mean 235 → 58 ms); three members,
  writes 141 → ~300/s (mean ~250 → ~97 ms), linearizable Range p50
  31.8/17.2 → 0.69/0.55 ms and p99 298 → 66/57 ms through two members.

## [v1.9.0] — 2026-10-01

### 2026-10-01 — linearizable reads stop queueing behind writes (#71, P0)
- **perf:** A linearizable Range on a single-member cluster no longer
  waits for the writes queued ahead of it. It went through openraft's
  `ensure_linearizable`, a message to RaftCore, which handles one client
  write at a time and awaits that write's log fsync before the next
  message; under ~58 writes/s that was p50 157 ms, p99 6.9 s, with
  serializable reads at 0.2 ms (rustkube#177). A leader that is the only
  voter now takes its read index from the log store (the larger of the
  committed index and the last durable log index) and waits on the
  state machine's own applied index, never entering RaftCore
  (`crates/raft/src/read_index.rs`). Leadership, a single-voter
  non-joint membership and no unshown membership change are checked
  first; otherwise the read uses openraft's read-index as before.
- **perf:** A write costs one fsync instead of three. State-machine
  applies (with the `last_applied_log_id` folded into each) and openraft's
  committed index commit without an fsync (redb `Durability::None`):
  visible at once, persisted by the next durable commit, normally the
  next log append. A crash loses at most the last few applies and their
  applied position together, and they replay from the durable log into
  the same state. Snapshot installs, bulk loads and startup recovery
  stay durable. `KvStore::sync` on redb is now a real flush, run on a
  ctrl-c shutdown.
- **perf:** `RedbEngine::commit` opens its write transaction inside
  `spawn_blocking`; redb's `begin_write` blocks the thread until the
  previous writer finishes, which used to stall a tokio worker.
- **feat:** `fastetcd-bench --mode read-under-load` (the #71 load: GET +
  CAS Txn loops, a probe of linearizable and serializable Ranges) and
  `tests/read_latency.sh [baseline-ref]` to run it on a real disk.
- **test:** `crates/raft/tests/read_barrier.rs` (slow-fsync engine, 30
  queued writes: the local barrier stays under 3 fsyncs and sees every
  acknowledged write; openraft's own barrier, the control, queues for
  seconds); `crates/server/tests/apply_replay.rs` (SIGKILL after
  acknowledged puts loses unsynced applies on disk; a restart replays
  them with the same revisions).

### 2026-09-29 — documentation from the code (#26)
- **docs:** `docs/01-configuration.md`: every server flag with its
  default, `FASTETCD_*` variable and `ETCD_*` fallback, the ports, the
  offline subcommands and the other binaries, taken from the binaries'
  own `--help`.
- **docs:** README: current status (v1.8.0) and what it does not do;
  ports; the server is redb-only (it claimed runtime-selectable engines);
  no CI claim; real test count (271 in 34 binaries).
- **docs:** 00-design marks design vs code (storage engines, apply-thread
  pinning, OTLP, migration scope, wire-compat table); 02-testing
  describes sc-build and the real test files; 03-deploy: storage engine,
  backups that actually restore, multi-node flags, a Helm chart section
  (PVCs are stormblock volumes on StormCOS), peer-TLS fix version
  (v1.4.1, not v1.5.0).
- **docs:** `--help` text: `--initial-advertise-peer-urls` and
  `--advertise-client-urls` are used (help said they were not);
  `--log-level` / `--max-request-bytes` say they are ignored; the
  subcommand list is complete. `fastetcd-migrate`'s module doc.
- **docs:** Filed what the docs promised and the code does not do: #53
  (the Helm chart's `--auto-defrag=true` stops every pod), #54, #55, #56,
  #57, #58, #59, #60, #61 (a live snapshot cannot be restored).

### 2026-09-29
- **docs:** Deploy docs say how fastetcd really ships, and drop GHCR,
  which this platform deliberately does not use (#24).
  `docs/03-deploy.md` § How fastetcd reaches a StormCOS node describes
  the golden stormcos's `build-goldens.sh` builds from `main` (`cargo
  build --release --locked`, musl, three binaries, the `fastetcd` and
  `fastetcd-data` goldens and the flags it runs with), what that asks of
  this repo, and links stormcos `docs/goldens.md`. The GHCR push steps
  are gone; container images are build-your-own. The packages section
  no longer claims every release is on GitHub Releases (they stop at
  v1.2.0).
- **chore:** Helm chart 0.2.0: the default image is `fastetcd` (build
  and push your own) instead of `ghcr.io/glennswest/fastetcd`;
  `appVersion` 1.8.0 (was 0.4.0).

## [v1.8.0] — 2026-09-29

### 2026-09-29
- **feat:** etcd's v3 JSON gateway on the client port (#28). `POST
  /v3/kv/range`, `/v3/maintenance/status`, `/v3/cluster/member/list`
  and every other KV, Lease, Watch, Cluster, Maintenance and Auth
  method, at etcd v3.6's routes and with its JSON (proto field names,
  64-bit numbers as strings, base64 bytes, enums by name). Errors map to
  grpc-gateway's HTTP statuses with `{"code","message"}` bodies.
  Snapshot, watch and keepalive stream a JSON line per message. Each
  call goes through the same auth interceptor and service code as gRPC,
  with the token in the `Authorization` header, and counts in
  `grpc_server_*_total`. `--enable-grpc-gateway` (default on,
  `ETCD_ENABLE_GRPC_GATEWAY`). Docs: `docs/03-deploy.md` § v3 JSON
  gateway.
- **feat:** The gRPC API also accepts the auth token as `authorization`
  metadata, as etcd does, not only `token`.

## [v1.7.1] — 2026-09-29

### 2026-09-29
- **build:** `Cargo.lock` lists `fastetcd-server`'s `http-body` dependency (added for #29 without a lock update), so `cargo build --locked` works again.

## [v1.7.0] — 2026-09-29

### 2026-09-29
- **feat:** `/metrics` shows traffic (#29), with etcd's names so
  existing dashboards work:
  - `grpc_server_started_total` / `grpc_server_handled_total{grpc_type,
    grpc_service,grpc_method[,grpc_code]}` for every call on the client
    port (an axum middleware reads `grpc-status` from the headers or
    trailers; a call whose client leaves first is `Canceled`).
  - `etcd_debugging_mvcc_{put,delete,range,txn}_total`, counted in
    `MvccStore` (writes as applied on every member).
  - `etcd_debugging_mvcc_watch_stream_total`, `…_watcher_total`,
    `…_slow_watcher_total` (resyncing from history, or blocked on a
    client that is not reading).
  - `etcd_server_proposals_committed_total` / `…_applied_total` (the
    raft indexes; committed from the log store's `save_committed`),
    `etcd_server_proposals_pending`, `etcd_server_is_leader`,
    `etcd_server_id{server_id}`.
  - `fastetcd_engine_info{engine}`, documented before but never
    registered; `fastetcd_watch_resyncs_total` /
    `fastetcd_watch_lag_cancels_total` now registered too.
- **fix:** A watch stream's tasks end as soon as its client goes away,
  not at the next event they fail to send, which might never come.
- **docs:** Metrics reference in `docs/03-deploy.md` § Metrics.

## [v1.6.1] — 2026-09-29

### 2026-09-29
- **fix:** A Range's header revision is the revision its contents were
  read at (#50, P0). The handler read `current_revision()` *after* the
  range, so a commit in between stamped the response with a later
  revision than its contents. Kubernetes uses that header as its LIST
  snapshot and WATCHes from after it, so the write in between was
  skipped for good (rustkube's LIST probe: 165 of 255 LISTs
  inconsistent). A follower's forwarded read also took the follower's
  own revision instead of the leader's.
  - `MvccStore::range_with_revision` returns the revision the read was
    taken at; the engine snapshot is now taken under the write-state
    lock, so a compaction can't land between the two.
  - `ForwardRead` replies carry the leader's read revision after the
    result, so a follower older than this still decodes them. A reply
    from an older leader has none: the follower falls back to its own
    revision (the old answer) and warns once, only during an upgrade.
  - Tests: concurrent writers + LIST readers against MVCC, a single
    node over gRPC, and a 3-member cluster (leader and follower) with
    LIST → WATCH from the next revision on the same member; the
    forwarded-read wire both ways between versions.

## [v1.6.0] — 2026-09-28

### 2026-09-28
- **feat:** A client certificate's Common Name is its etcd user (#20).
  Under `--client-cert-auth`, a request with no `token` is made by the
  user named by the verified client certificate's CN, as in etcd
  (`AuthInfoFromTLS`). No `Authenticate` call or password is needed,
  and roles scope what each mTLS client may read, write and watch. This
  is the ClusterMesh model: one etcd user per remote cluster.
  - A token still wins over the certificate, and an invalid token is
    refused rather than replaced by the certificate.
  - A CN with no user is refused, and a certificate with no CN names
    no one.
  - The Auth service, which is not behind the interceptor, resolves
    its caller the same way.
  - New dependency: `x509-parser`.

  Tests: `crates/server/tests/client_cert_auth.rs`, over a real mTLS
  client port built as `main.rs` builds it. Docs: `docs/03-deploy.md`
  § Users by client certificate.

## [v1.5.2] — 2026-09-28

### 2026-09-28
- **fix:** A `Put` naming a lease that does not exist is refused (#19),
  with etcd's `etcdserver: requested lease not found` (NotFound).
  Nothing is written. It used to be accepted, and the key recorded the
  dangling lease id and never expired. This is the error a client uses
  to learn its lease expired between grant and use. Details:
  - Applies to a standalone `Put` and to the puts of the branch a
    `Txn` takes (the other branch is not checked, as in etcd).
    `ignore_lease` puts are not checked.
  - The check runs on the leader just before proposing
    (`crates/raft/src/precheck.rs`). A follower forwards, and on a miss
    the leader runs a read barrier first, so a lease granted through
    any member can be used at once through any other.
  - etcd checks at apply; that would let members diverge while raft
    snapshots lack the lease tables (#41) and while older members
    accept such puts. The one difference left: a lease that expires
    between the check and the apply still gets the key attached.

  Tests: `crates/server/tests/lease_put.rs` and
  `a_put_names_a_lease_through_any_member` in `multinode_grpc.rs`.
  Found alongside: #49 (P0).

## [v1.5.1] — 2026-09-28

### 2026-09-28
- **fix:** Admin RPCs are root-only while auth is on (#31). Any
  authenticated user could grant itself the root role, disable auth,
  change root's password, stream a snapshot of the whole keyspace, or
  add and remove members. The rules now match etcd's release-3.5 source
  (`needAdminPermission`, `authMaintenanceServer`,
  `checkMembershipOperationPermission`):
  - Auth: every change, `AuthStatus`, `UserList` and `RoleList` need
    root. A user may `UserGet` itself and `RoleGet` a role it holds.
    `Authenticate` is open.
  - Maintenance: `Snapshot`, `Defragment`, `Hash`, `HashKV`,
    `MoveLeader`, `Downgrade`, and `Alarm` other than list need root.
    `Status` and `Alarm` list need a login.
  - Cluster: member add / remove / update / promote need root.
    `MemberList` needs a login.
  - `Compact` stays open to any logged-in user, as in etcd. Changing
    your own password needs root, as in etcd.

  The Auth service now resolves its caller from the `token` metadata
  itself, since it is not behind the interceptor. With auth off,
  everything stays open. Tests: `crates/server/tests/authz_admin.rs`.
  Docs: `docs/03-deploy.md` § What needs root. The remaining gap, lease
  RPCs, is filed as #47.

## [v1.5.0] — 2026-09-28

### 2026-09-28
- **feat:** Auth state is replicated through Raft (#32). Every auth
  change used to commit to the serving member's engine only, and tokens
  were a per-member set, so on a multi-member cluster RBAC held on some
  members and not others, and a token from one member was rejected by
  the next. Now, as in etcd:
  - every change (users, roles, permissions, `AuthEnable`/`Disable`) is
    a log entry (`FastetcdLogEntry::Auth`) that every member validates
    and applies, with the same result everywhere. Passwords are hashed
    before proposing;
  - `Authenticate` proposes its token, so any member accepts it. The
    entry carries the hash the password was checked against, and is
    refused if the password changed meanwhile. Tokens stay in memory
    only, as with etcd's "simple" tokens;
  - raft snapshots carry the auth tables, in a trailer after the
    unchanged payload. An older member still decodes the payload, and
    a snapshot from one leaves the auth tables alone;
  - the serving member waits until it has applied the change itself,
    so it is in effect there when the call returns.
- **feat:** A gate in front of replicated auth (#32). Before the first
  auth change, each member asks every other one over a new peer RPC
  (`AuthSync`):
  - a member that is older (it answers `Unimplemented`) or unreachable
    refuses the change with `Unavailable`, naming it. An older member
    cannot decode the entry, and two such in three would lose quorum;
  - members holding different auth tables (kept from 1.4.x, when each
    wrote its own) refuse changes with `FailedPrecondition`, and
    `fastetcd_auth_diverged` is 1. New client-port service
    `fastetcd.admin.FastetcdAdmin` and `fastetcd-ctl auth members` /
    `auth adopt <member>` (root only while auth is on) show each
    member's state and replicate the chosen one to all. Nothing is
    chosen automatically.
- **refactor:** (internal crate API, not published) `ServerState::new`
  no longer takes an `AuthState`. It uses the store's own
  (`MvccStore::auth_memory`). `AuthService::new` takes only the state.
  `AuthState` is now `AuthMemory` from the storage crate.
- **perf:** `Authenticate` is now a raft write, one fsync per login, as
  in etcd.
- **test:** `crates/server/tests/auth_replication.rs` covers:
  - a change made on a follower is enforced on every member;
  - a token from one member is accepted by the others;
  - revoking a role or deleting a user takes effect everywhere;
  - a snapshot-installed learner gets the auth state;
  - an unreachable member and an older one both refuse changes;
  - diverged members are refused until an adopt;
  - adopt needs root.

  Also unit tests for apply and for snapshot trailer compatibility in
  both directions.
- **docs:** `docs/03-deploy.md` § Auth on a multi-member cluster;
  README.

## [v1.4.2] — 2026-09-28

### 2026-09-28
- **fix:** `Watch` is authorized (#33). A watch create had no permission
  check, so with auth enabled any authenticated user could watch any key
  or range, with a past `start_revision` and `prev_kv`, and receive
  values RBAC denies to `Range`. Each create now needs read on
  `[key, range_end)`, checked against the user who opened the stream
  (etcd's `isWatchPermitted`). A denied create is answered as etcd
  answers it: `created` and `canceled`, `watch_id` -1, `cancel_reason`
  `etcdserver: permission denied`. Nothing is registered or replayed,
  and the stream stays open for other creates. As in etcd, the check is
  made at create only. Tests: `crates/server/tests/authz_watch.rs`.
  Docs: `docs/03-deploy.md`.

## [v1.4.1] — 2026-09-28

### 2026-09-28
- **test:** `membership_changes_forward_from_a_follower` raced the
  initial membership commit (#44): a follower learns the leader from its
  first AppendEntries, before membership index 0 is committed, and a
  MemberAdd sent then is refused with "already undergoing a configuration
  change". The test now waits for the leader to apply its first entry.
  All of #44 comes down to leadership moving mid-test on a loaded
  build box (per-job volumes, six builds at once, slow fsync) under the
  harness's 400-900 ms election timeout. The multi-node harnesses
  (`multinode_grpc`, `snapshot_transfer_grpc`, `peer_tls`) now use
  1.5-3 s, the single-node leader wait allows 30 s, and the replication
  test polls followers instead of sleeping a fixed 300 ms, and the #10
  CAS loop retries an `Unavailable` (as an etcd client does) while still
  failing on any CAS conflict. Test-only;
  server defaults are unchanged.

### 2026-09-27
- **fix:** Peer TLS is honoured, with its own identity and trust root
  (#23). `--peer-cert-file`, `--peer-key-file`, `--peer-trusted-ca-file`
  and `--peer-client-cert-auth` (and their `ETCD_PEER_*` env vars) were
  parsed and discarded. The peer port served the *client* identity
  whenever `--cert-file` was set, so any certificate trusted by the
  client port was trusted by raft too. Members also dialled each other
  with no TLS at all, so a multi-member cluster with `--cert-file` could
  not form. Now, as in etcd:
  - the peer port's TLS comes only from the `--peer-*` flags.
    `--peer-client-cert-auth` refuses any caller without a certificate
    from `--peer-trusted-ca-file`, including one the client CA signed;
  - members dial each other over TLS, verifying against the peer CA and
    presenting their peer certificate, which gives mutual TLS between
    members. `--peer-trusted-ca-file` is required with peer TLS;
  - peer URLs must be `https://` with peer TLS and `http://` without
    it. A mismatch is a startup error naming the flag and URL, never a
    silent fallback;
  - client TLS on with peer TLS off logs a warning that raft traffic is
    plaintext;
  - Helm chart: a separate `peerTls` block.
  **Behaviour change:** `--cert-file` alone no longer puts TLS on the
  peer port. No known deployment relied on it: multi-member clusters
  could not form with it, and every known one uses `http://` peer URLs.
  Tests: `crates/server/tests/peer_tls.rs`. Docs: `docs/03-deploy.md`.

## [v1.4.0] — 2026-09-27

### Added
- **feat:** Survive a corrupt data file (#37). After a power cut on a
  device that lost fsync'd writes, redb refused to open the store ("All
  roots are corrupted") and the node crash-looped with nothing to
  recover from. Now:
  - **Periodic backups** with `--backup-dir` (off unless set; put it on
    a separate volume, a warning says so when it is not): every table of
    the store from one engine snapshot, one checksummed file (SHA-256),
    temp file + fsync + rename + directory fsync. Taken every
    `--backup-interval-secs` (900) and every `--backup-every-revisions`
    (10000) when anything changed, and on every raft membership change.
    The newest `--backup-retain` (4) are kept.
  - **Restore instead of crash-looping.** A lone member whose data file
    is corrupt restores the newest backup whose checksum verifies,
    keeps the corrupt file as `fastetcd.redb.corrupt.<ms>` (never
    deleted), and raises the CORRUPT alarm (`Maintenance.Alarm`,
    `Status` errors) until `etcdctl alarm disarm`. Metrics
    `fastetcd_recovered_from_backup_total`, `fastetcd_recovered_revision`.
    A member of a multi-node cluster refuses and leaves the file: its
    raft vote was in it. `--on-corruption=refuse` never restores.
  - A damaged file is reported as corruption, not an I/O error,
    including an existing empty file (redb would have silently created a
    fresh store over it) and a file whose repair makes redb 2.6.3
    **panic** (`unreachable!` walking a zeroed page), which it does
    rather than returning an error when a device loses whole pages.
    The reason recorded with the recovery says "corrupt" in both cases.
  - The restore is crash-safe: the new store, recovery record included,
    is complete before anything is renamed, and a restore cut short
    between renames is finished on the next start rather than leaving
    an empty store.
  - The offline `fastetcd restore` accepts the new backup files.
  - redb two-phase commit is **not** enabled: in 2.6.3 it makes repair
    trust the primary commit slot, so on a device that lies about fsync
    a torn commit becomes an unopenable file instead of a one-commit
    rollback. See `docs/05-backup-and-recovery.md`.
    Measured with `crates/storage/tests/two_phase_commit_cost.rs` on
    dev.g8.lo (500 single-key commits, twice each): on tmpfs, where
    fsync is free, 2PC adds ~4% (p50 11.1 → 11.5 µs), which is pure
    bookkeeping; on the shared ext4 build disk, per-commit fsync ran
    0.36-2.4 s p50 under other builds' load and swamped any difference
    (the runs did not even order consistently). No trustworthy disk
    number yet: its cost is one extra fsync per write, at most doubling
    commit latency on a quiet disk. The decision does not rest on it.
### Fixed
- **fix:** A `Range` inside a `Txn` now sees the txn's own earlier
  writes, as in etcd (#35). The ops of the branch that runs are applied
  strictly in order, and once the txn has changed anything a range
  reads at the txn's pending revision (etcd's `storeTxnWrite.Range`),
  so `[Put(b, "v"), Range(b)]` returns `v` with `mod_revision` equal to
  the txn's revision, and `[DeleteRange(b), Range(b)]` returns nothing.
  A range with an explicit older `revision` still reads history. Stored
  state, sub-revisions and the raft wire format are unchanged; only the
  range results in a `TxnResponse` differ.

## [v1.3.0] — 2026-09-26

### Added
- **cluster-id:** A deployment-distinct, stable `cluster_id` (#17). The
  `cluster_id` in every response header was `--cluster-id`, which
  defaulted to `1` for every deployment, so a client pinning it could
  not notice an endpoint repointed at a different store. It is now
  chosen on a store's first start and persisted in the data directory:
  an explicit `--cluster-id`, else FNV-1a-64 of
  `--initial-cluster-token` masked to 63 bits and never 0, else `1`
  with a startup warning. Later starts use the persisted id, so a
  restart or an upgrade never changes it. Stores created before this
  keep reporting `1` unless `--cluster-id` is given.

### Fixed
- **cluster-id:** `--cluster-id 0` is rejected at startup; etcd treats
  0 as "no cluster id".
- **tests:** The multinode test harness keeps each reserved peer port
  bound until its node takes it, instead of closing and rebinding it,
  which another process could win on a shared build box (#40).

### Documentation
- `docs/03-deploy.md` documents `--cluster-id` and how the id is
  chosen. Replicating it, so members cannot disagree and it is
  distinct by default, is #38.

## [v1.2.4] — 2026-09-25

### Changed
- **perf:** Raft snapshots move through files instead of RAM (#30).
  `SnapshotData` was a `Cursor<Vec<u8>>`, so a lagging follower cost the
  leader a whole database copy of RAM per transfer and the follower up
  to ~3x. Now a snapshot is serialized straight into its file, sent by
  reading that file a chunk at a time, received into a temp file, and
  installed by decoding from the file and renaming it into place. The
  on-disk format and the wire format are unchanged, so there is no
  upgrade step and mixed-version clusters keep working.
- **perf:** `Maintenance.Snapshot` (`etcdctl snapshot save`) streams
  from the snapshot file instead of copying it into memory first.

### Fixed
- **raft:** A node never reports "no snapshot" while it has applied
  state. openraft purges the log against every snapshot it is handed,
  even one that could not be written to disk, and then fails
  replication to a lagging follower with a storage error when the
  snapshot is missing. A missing or unwritten snapshot is now rebuilt
  on demand, and held in memory if the disk still cannot take it.
- **raft:** Snapshot bodies and metas are fsynced before they are
  renamed into place, and the directory after, so a snapshot that is
  reported written survives a power loss.

### Documentation
- `docs/04-disk-space.md` describes how snapshots move and the two
  transient disk costs.

## [v1.2.3] — 2026-09-24

### Fixed
- **kv:** Each op in a `TxnResponse` now has the variant of the request
  op at the same position in the branch that ran (#18). The variant
  used to be guessed from the result's shape, so a `DeleteRange` that
  removed exactly one key came back as a `ResponsePut` (with no
  `deleted` count), misleading any client that switches on the
  variant. A mismatch between request and result is now an internal
  error instead of a guess.

### Known issues
- A `Range` inside a txn reads the state from before the txn, not the
  txn's own earlier writes as etcd does (#35).

## [v1.2.2] — 2026-09-24

### Fixed
- **auth:** `Txn` is now authorized (#22). It had no permission check,
  so any authenticated user could read or write keys outside their
  roles by wrapping the operation in a transaction. A txn now needs
  read on every compare target and the permission of every op in both
  the success and failure branches (nested txns included), checked
  all-or-nothing before anything is proposed, as in etcd.
- **auth:** `prev_kv` on `Put`/`DeleteRange` (standalone or in a txn)
  now also requires read permission, as in etcd: returning the old
  value is a read.

### Documentation
- `docs/03-deploy.md` documents what each operation needs and that
  auth is not yet a security boundary (#31, #32, #33).

## [v1.2.1] — 2026-09-24

### Fixed
- **watch:** A watch no longer silently drops revisions when it falls
  behind (#16). A stream whose client read too slowly overflowed the
  1024-batch event broadcast; the forwarder logged `Lagged` and carried
  on, so consumer caches drifted with no error. Each watcher now keeps a
  revision cursor, and on lag — or on a gap in batch revisions, such as
  a follower installing a raft snapshot — is caught up from MVCC history
  to the current revision. If that history has been compacted the watch
  is cancelled with `compact_revision` set (etcd `ErrCompacted`), so the
  client re-lists. Consumers no longer need a periodic full re-list.
- **watch:** Creating a watch with a past `start_revision` could deliver
  live events ahead of, or duplicated in, the history replay; replay now
  runs under the stream lock and hands off at an exact revision. A
  future `start_revision` now withholds events below it.

### Documentation
- #15 (stream snapshots from a pinned read transaction to drop the
  on-disk copy) declined — safety first, performance next, disk savings
  last; the saving is ~14% of the minimum volume, not ~40%. Performance
  follow-up filed as #30 (file-backed snapshot transfer, no RAM-whole
  buffering).
- `docs/00-design.md`: "Watch delivery guarantee".

## [v1.2.0] — 2026-09-02

### Added
- **sizing:** `fastetcd sizing --nodes N [--pods-per-node P]` turns a
  cluster shape into a recommended volume size and prints the
  arithmetic behind it, so the estimate can be argued with rather than
  trusted. The ladder at default density (30 pods/node): **512 MiB** for
  1-10 nodes, **1 GiB** at 100, **2 GiB** at 500, **4 GiB** at 1000,
  **16 GiB** at 5000.
- **sizing:** `--expected-nodes N` / `--expected-pods-per-node P`. At
  startup the server checks the real volume against that estimate —
  while the store is still empty and the answer is actionable — and
  logs an error naming the shortfall if it is too small. It warns
  rather than refuses: an operator who knows their cluster better than
  the model should not be blocked from booting a control plane. It also
  enables revision-mode auto-compaction when
  `--auto-compaction-retention` was left at `0`, scaled so the retained
  window is roughly constant in *time* (~16 minutes) at any cluster
  size, since node leases write ~6 revisions per node per minute.
- **deploy:** the chart exposes `space.expectedNodes` /
  `space.expectedPodsPerNode` and documents `persistence.size` against
  the ladder; the systemd `EnvironmentFile` example gains the same.

### Documentation
- **docs:** `docs/04-disk-space.md` gains a sizing section explaining
  why the volume runs ~10x the live data (MVCC history, copy-on-write
  overhead, a raft snapshot that is a *full copy* of the database, the
  raft log, and the upgrade backups), and why clusters below ~50 nodes
  all land in the same bucket — the fixed cluster overhead (CRDs, RBAC,
  API priority-and-fairness config) dominates until the pod term takes
  over around 100 nodes.

## [v1.1.0] — 2026-09-02

### Added
- **space (#14):** disk-space accounting, pressure reclaim and etcd's
  `NOSPACE` alarm, so a bounded data volume stays bounded. Occupancy —
  data file, retained snapshots, and the filesystem's real free space
  via `statvfs` — is sampled every `--space-check-interval-secs`
  (default 30). Effective capacity is the smaller of
  `--quota-backend-bytes` and what the volume can actually hold, so an
  oversized quota can no longer hide a small volume. Above
  `--space-high-water-percent` (80) the store reclaims: compact MVCC
  history to `--space-reclaim-retention` revisions (even with
  auto-compaction off), trigger a raft snapshot so the log can be
  purged, then defragment if enough would come back.
- **space (#14):** raft snapshots are now a retained set with roll-off.
  `--max-snapshots` (default 1, etcd's flag name) is enforced
  oldest-first *before* a new snapshot is written, so a write never
  needs room for `retain + 1` copies. Leftover temp files and
  half-written pairs are reclaimed on startup, and the pre-v1.1
  single-file `current.snap` layout is migrated in place.
- **admin (#14):** `fastetcd defrag --data-dir <dir>` — an offline
  escape hatch that works on an already-full volume. It needs no
  quorum, no read barrier and no snapshot write, which is exactly what
  fails when the volume is full, and redb's compaction shrinks the file
  in place rather than needing free space.
- **maintenance (#14):** `Alarm` returns the real alarm set and honours
  `DEACTIVATE`; `Status` reports `dbSizeInUse` (live bytes, measured
  behind a 60s cache) and `dbSizeQuota` (effective capacity), and lists
  `NOSPACE` under `errors`.
- **metrics (#14):** `etcd_mvcc_db_total_size_in_use_in_bytes`,
  `etcd_server_quota_backend_bytes`,
  `fastetcd_store_snapshot_size_in_bytes`, `fastetcd_disk_total_bytes`,
  `fastetcd_disk_available_bytes`, `fastetcd_store_space_used_ratio`,
  `fastetcd_nospace_alarm_active`.
- **storage (#14):** `KvStore::usage()` reports file / live /
  fragmented bytes (redb via an aborted write-txn stats walk), and
  `fs_space::probe()` reads the data directory's real free space.
- **ctl (#14):** `fastetcd-ctl status`, `defrag`, `compact <rev>`,
  `alarm [--disarm]`.
- **docs:** `docs/04-disk-space.md` — what grows, what fastetcd does
  about it, every flag and metric, and the dig-out procedures.
- **sizing:** `fastetcd sizing --nodes N [--pods-per-node P]` turns a
  cluster shape into a recommended volume and shows the arithmetic. The
  ladder at default density: 512 MiB for 1-10 nodes, 1 GiB at 100,
  2 GiB at 500, 4 GiB at 1000, 16 GiB at 5000. The volume is roughly 10x
  the live data and that is not waste — MVCC history, copy-on-write
  overhead, a raft snapshot that is a full copy of the database, the
  raft log, and the upgrade backups each multiply it. Small clusters all
  land in the same bucket because fixed cluster overhead dominates below
  ~50 nodes.
- **sizing:** `--expected-nodes N` (with `--expected-pods-per-node`)
  checks the real volume against that estimate at startup, while the
  store is still empty and the answer is actionable, and enables
  auto-compaction when it was left off. Warns rather than refuses.

### Changed
- **BEHAVIOR (#14):** above `--space-alarm-percent` (95) the `NOSPACE`
  alarm is raised and writes — `Put`, a `Txn` containing a put, and
  `LeaseGrant` — are refused with gRPC `ResourceExhausted` and etcd's
  message `etcdserver: mvcc: database space exceeded`. Reads, deletes,
  compaction and defragment are deliberately **not** gated: refusing
  those is what turns a full volume into an unrecoverable one. The
  alarm clears itself below `--space-clear-percent` (70), or via
  `etcdctl alarm disarm`.
- **raft (#14):** a snapshot write that still hits `ENOSPC` now
  discards every retained snapshot and retries, instead of returning a
  storage error that openraft surfaces on every subsequent read and
  write. openraft rebuilds a snapshot on its next tick; a node with no
  snapshot is worth more than a node that cannot write one.
- `--quota-backend-bytes` is no longer a no-op compat flag.

### Fixed
- **storage (#14):** `usage()` reported redb's `stored_bytes` — the key
  and value payload — as bytes in use, rather than the pages holding
  them. A store full of live 4 KiB values looked three-quarters empty,
  so `Status`, `/metrics` and `fastetcd defrag` told an operator 22 MB
  was recoverable from a store where a defragment freed nothing. Now
  `allocated_pages * page_size`, matching etcd's `dbSizeInUse`
  semantics. (redb releases a delete's pages on a later commit, so the
  figure lags a large delete by a commit or two; the reclaim path
  compacts before it measures.)
- **storage (#14):** an online defragment failed outright with "a
  transaction is still in progress" on any loaded node. redb refuses to
  compact while a read transaction is live, and a snapshot holds one for
  as long as its caller does — long after the lock used to create it was
  released — so under steady traffic one essentially always was.
  Defragment now takes the engine's exclusive lock (stopping new
  snapshots) and waits for the outstanding readers to drain, with a 30s
  timeout that names the reader count and points at the offline path.
- **space (#14):** `Maintenance.Status` could report more bytes in use
  than the file contained, because the cached live-bytes measurement
  described the pre-defragment file. Both defragment paths now
  invalidate it, and the reported figure is clamped to the file size.
- **#14:** a full data volume wedged the store in both directions —
  every read failed at the linearizable barrier behind a pending
  snapshot write, every write failed at the same place, and the one
  recovery a client could attempt (deleting keys so the next snapshot
  fits) was refused for the same reason. Every process healthy, cluster
  down. The store now refuses writes early, while it still works.

## [v1.0.7] — 2026-07-21

### Added
- **ctl:** `fastetcd-bench`, a concurrent gRPC load generator (put /
  linearizable get / serializable get; throughput and latency
  percentiles), bundled in the release tarball. No server change.

## [v1.0.6] — 2026-07-20

### Changed
- **raft (#13):** bounded memory and log size. Snapshot bodies live on
  disk instead of RAM (only `SnapshotMeta` is kept in memory) and are
  reloaded on restart so purge is not stalled; `purge`/`truncate` use a
  keys-only `delete_range` instead of loading the purged prefix;
  `--snapshot-count` and `--max-in-snapshot-log-to-keep` are now real
  flags.

### Added
- **server:** `--auto-compaction-retention` (revision mode) and
  `--auto-compaction-interval-secs`; a leader-side ticker proposes
  `Compact` through Raft. Off by default.

## [v1.0.5] — 2026-07-20

### Fixed
- **raft (#13):** startup no longer loads the whole raft log into RAM.
  `get_log_state` did an unbounded range over `raft_log` just to read
  the last entry, which hung every member of a 3-master cluster before
  it could bind its peer port. Added `Snapshot::last` (an O(log n)
  reverse B-tree lookup in redb) and gated/windowed the #11
  membership-recovery scan so a healthy cluster never scans on startup.

## [v1.0.4] — 2026-07-20

### Fixed
- **server:** the automatic pre-version safety backup was fatal on
  failure, so a full disk or an unwritable `backups/` directory
  crash-looped the node — a failed safety net taking down the control
  plane. It is now best-effort: log the error with the remedy and start.

## [v1.0.3] — 2026-07-19

### Added
- **admin:** data-directory safety toolkit. Automatic pre-version
  backup before any recovery/conversion write, plus offline `fastetcd
  backup`, `restore` and `fsck [--repair]` (each opens the redb file
  exclusively and refuses if the server holds it).

## [v1.0.2] — 2026-07-19

### Fixed
- **server (#11):** the upgrade recovery now recovers the *actual*
  membership from the retained raft log (newest `Membership` entry) and
  falls back to `--initial-cluster` only when the log has been purged
  clean of it. The startup log states which source was used.

## [v1.0.1] — 2026-07-19

### Fixed
- **server (#11):** a rolling upgrade from v0.8.2 could strand a
  cluster — every member came up with an empty voter set and never
  elected a leader. Detects the pre-v1.0.1 on-disk format and rebuilds
  the voter set in place, persisting it before Raft starts. Added
  `--force-new-cluster` (etcd parity) and a `format_version` marker.

## [v1.0.0] — 2026-07-19

### Fixed
- **kv (#10):** linearizable reads. `serve_range` ignored
  `serializable` and always read local state, so a lagging follower or
  a leader that had silently lost leadership answered a default read
  with stale data — surfacing as ~25% spurious CAS failures in
  read-modify-write loops. A default Range now runs a read barrier
  first: `ensure_linearizable` on the leader, `RaftPeer.ForwardRead` to
  the leader on a follower. `serializable=true` still opts out.

## [v0.8.3] — 2026-07-18

### Fixed
- **raft (#9):** a single node could not survive a reboot —
  `last_applied_log_id` / `last_membership` were rebuilt as `None` on
  every open, so openraft replayed from index 0 (crash-looping once a
  snapshot had purged the early entries, or silently double-applying
  every mutation). Both now persist into `mvcc_meta`, folded into the
  same `WriteBatch` as the mutation they describe.
- **raft (#8):** a rejoined member stayed at an old MVCC revision:
  `rebuild_mvcc` wrote through the engine while `MvccStore` kept
  serving the counters it cached at open. Added
  `MvccStore::reload_write_state`.
- **cluster (#7):** `member add/remove` against a follower returned
  openraft's raw `ForwardToLeader`; added `RaftPeer.ForwardMembership`.

## [v0.8.2] — 2026-07-16

### Fixed
- **raft (#8):** atomic snapshot build — the MVCC handle and
  `last_applied` are captured together under the state-machine lock, so
  a concurrent apply cannot produce a snapshot whose data predates its
  own `last_applied_log_id`.

## [v0.8.1] — 2026-07-06

### Fixed
- **security (#6):** `--client-cert-auth` is now actually enforced.
  The flag had no `env` binding, and the `ETCD_*`→`FASTETCD_*` compat
  shim had no entry for it, so `ETCD_CLIENT_CERT_AUTH=true` (and
  `FASTETCD_CLIENT_CERT_AUTH`) were silently ignored — the flag stayed
  `false`, TLS was built with no client-CA verifier, and any client
  could complete the handshake and read/write anonymously. Wired
  `env = "FASTETCD_CLIENT_CERT_AUTH"` onto the flag, added the
  `ETCD_CLIENT_CERT_AUTH` compat pair (same fix for
  `peer-client-cert-auth`), and set `client_auth_optional(false)`
  explicitly so mandatory client auth doesn't depend on a tonic
  default. Verified: certless TLS clients are now rejected at the
  handshake on both the gRPC port and the `/health` route; clients
  presenting a CA-signed cert still succeed.

## [v0.8.0] — 2026-07-06

### Changed
- **ci:** Root cause of the stalled release pipeline found: GitHub
  Actions is disabled at the repo-settings level
  (`repos/.../actions/permissions` → `enabled: false`), not broken —
  confirmed off since 2026-05-24, so the `v0.6.0`/`v0.7.0` tag
  pushes never ran anything and `v0.7.0` shipped no GitHub Release.
  Decision: leave Actions disabled; `dev.g8.lo` is now the sole
  build+test path. Deleted `.github/workflows/ci.yml`. Added
  `deploy/packaging/run-tests.sh` (workspace + `wal-engine` +
  `iouring` feature tests) and `deploy/packaging/build-release.sh`
  (rpm/deb/tarball) to script that path. Published the missing
  `v0.7.0` GitHub Release from `dev.g8.lo`.

### Documentation
- **test:** Verified the v0.7.0 rpm and deb end-to-end on
  `dev.g8.lo`: both create the `fastetcd` system user, enable, and
  start the service; `fastetcd-ctl put`/`get` round-trips through
  Raft. Documented a Fedora-specific caveat — `dpkg`'s maintainer
  scripts fail under SELinux `Enforcing` on Fedora (missing SELinux
  context for dpkg scripts, not a package defect); works under
  `setenforce 0` and is a non-issue on real Debian/Ubuntu.

## [v0.7.0] — 2026-07-01

### Fixed
- **fix(raft):** Multi-node client writes sent to a non-leader no
  longer fail. `raft.initialize()` was defaulting every member's
  `BasicNode.addr` to empty (a bare `BTreeSet<NodeId>` instead of a
  `BTreeMap<NodeId, BasicNode>`), and — more fundamentally — fastetcd
  never actually forwarded a write to the leader; it just relayed
  openraft's `ForwardToLeader` error (with that empty address baked
  in) straight to the client. Added a `RaftPeer.ForwardWrite` RPC
  (`crates/raft/src/network.rs`'s new `WriteForwarder`) that hands
  the write off to the leader over the same peer channel already
  used for AppendEntries/Vote/InstallSnapshot, and a single shared
  `ServerState::propose()` that every write path (KV, Lease grant/
  revoke/keepalive) now goes through. Regression test: a `PUT` sent
  to a follower in the 3-node integration test now succeeds and
  replicates. Closes #4.

### Added
- **feat(server):** Serve etcd's plain-HTTP `GET /health` (and
  `/livez`, `/readyz`) on the client gRPC port itself, so load
  balancers and Kubernetes httpGet probes already pointed at etcd's
  client port work unchanged against fastetcd — no second port
  needed. Built on tonic 0.12's `Routes`↔`axum::Router` interop
  (`tonic::service::Routes::builder()...routes().into_axum_router()`),
  preserving TLS. Closes #5.

### 2026-07-01
- **ci:** Add a `build-packages` job that builds the rpm/deb/tarball
  (static `x86_64-unknown-linux-musl`) on every `v*` tag push and
  publishes them straight to the GitHub Release via
  `softprops/action-gh-release`, mirroring the manual v0.6.0 release
  process. Future tags no longer need a manual build-and-upload
  pass.

### 2026-06-30
- **docs:** Replace the stale hand-written systemd unit template in
  `docs/03-deploy.md` with the real `deploy/systemd/fastetcd.service`
  shipped in the rpm/deb, document the rpm/deb/tarball install paths
  released to GitHub Releases, and update the `README.md` deployment
  quick-paths list to match.

## [v0.6.0] — 2026-06-30

### Added
- **feat(server):** Read `ETCD_*` environment variables as a fallback
  for every `FASTETCD_*`-prefixed CLI arg (name, data-dir, listen/
  advertise URLs, initial-cluster*, TLS cert/key/CA paths, metrics
  URL, snapshot-count, quota-backend-bytes, max-request-bytes,
  log-level). An unmodified etcd `EnvironmentFile` (systemd,
  container, Kubernetes) now boots a fastetcd cluster identically —
  `FASTETCD_*` still takes precedence when both are set. Closes #2.
- **feat(deploy):** Add a systemd unit (`deploy/systemd/fastetcd.service`)
  with `Restart=always` and an unbounded restart-rate limit
  (`StartLimitIntervalSec=0` in `[Unit]`) so the service both
  autostarts (`WantedBy=multi-user.target`) and keeps retrying after
  any exit, plus an example `EnvironmentFile` at
  `deploy/systemd/fastetcd.conf.example`. Closes #3.
- **feat(deploy):** rpm (`cargo-generate-rpm`) and deb (`cargo-deb`)
  packaging metadata in `crates/server/Cargo.toml`, bundling
  `fastetcd` / `fastetcd-ctl` / `fastetcd-migrate` into a single
  `fastetcd` package built statically against
  `x86_64-unknown-linux-musl` — avoids baking in a glibc-version
  requirement tied to whichever host built the package. Maintainer/
  post-install scripts (`deploy/packaging/debian/`, inline rpm
  scriptlets) create the `fastetcd` system user, own
  `/var/lib/fastetcd`, and `enable --now` the unit on install.
  Verified end to end on dev.g8.lo (Fedora 43): both `dnf install`
  and `dpkg -i` bring up a working single-node server with
  `fastetcd-ctl put`/`get` round-tripping through it.

### 2026-06-29
- **docs:** Add a detailed "fastetcd vs etcd" comparison section to
  `README.md` covering runtime (Go/GC vs Rust/no-GC), storage engines
  (BoltDB vs pluggable redb/iouring), latency profile, the v3-only
  compatibility boundary, migration, and a decision guide. v3 clients
  (etcdctl, kube-apiserver) use gRPC natively, so no HTTP gateway is
  in scope; only the deprecated v2 HTTP API is called out as out of
  scope.

### 2026-05-24
- **fix(storage):** iouring tests now skip gracefully when
  io_uring is blocked in the test environment (most commonly
  docker's default seccomp profile rejecting `io_uring_setup`
  with EPERM) rather than panicking. Tests use a new
  `iouring_available()` probe at entry. Closes #1.

### 2026-05-23
- **chore:** Note that fastetcd is now mirrored on a local Forgejo
  instance (`forcicd.g8.lo:3000`) for faster CI feedback on the LAN.
  Github Actions remain authoritative; the mirror runs the same
  `.github/workflows/ci.yml` unmodified. Local runner uses
  forgejo/runner:7 (supports node24-based actions like
  Swatinem/rust-cache@v2).

### 2026-05-19
- **feat(server):** etcd-compat CLI flag aliases. fastetcd now
  accepts etcd's plural URL forms (`--listen-client-urls`,
  `--listen-peer-urls`, `--advertise-client-urls`,
  `--initial-advertise-peer-urls`) — comma-separated lists with
  the singular forms kept as aliases. Each is parsed for the
  first entry to bind. Also accepts the no-op flags etcd's e2e /
  robustness harness passes when launching the binary
  (`--snapshot-count`, `--quota-backend-bytes`,
  `--max-request-bytes`, `--log-level`, `--log-outputs`,
  `--logger`, `--metrics`, `--enable-pprof`,
  `--initial-cluster-token`, peer-TLS flags
  `--peer-cert-file`/`--peer-key-file`/`--peer-trusted-ca-file`/
  `--peer-client-cert-auth`); their values are logged at debug
  level but otherwise ignored. This makes fastetcd a drop-in
  binary for any tooling that already knows how to launch etcd
  (including downstream robustness suites).

## [v0.5.0] — 2026-05-19

Kubernetes-ready additions on top of v0.4.0's production hardening.

### Added

- **gRPC health service** (`grpc.health.v1.Health`) on the client
  port. All fastetcd services (KV / Cluster / Maintenance / Watch
  / Lease / Auth) report `SERVING` at startup. Service meshes and
  k8s `readinessProbe.grpc` / `livenessProbe.grpc` work out of
  the box.
- **Helm chart** at `deploy/charts/fastetcd/`. StatefulSet of N
  replicas with stable peer DNS via a headless Service;
  auto-generates `--initial-cluster` from the replica set
  (override-able). Persistent `volumeClaimTemplates` per replica.
  Optional TLS via a referenced Secret. Optional `ServiceMonitor`
  for the Prometheus operator.
- **Real `fastetcd-ctl`** with subcommands `put`, `get [--prefix]`,
  `del [--prefix]`, `snapshot-save <path>` (streams
  `Maintenance.Snapshot` to a local file). Useful for end-to-end
  smoke without needing the Go etcdctl binary.

### Changed

- **README rewrite** for v0.4/v0.5 reality. Architecture diagram
  includes AuthInterceptor + per-key authz; quick-start uses
  both etcdctl and fastetcd-ctl; testing section cross-references
  the three-ring strategy doc; deployment section points at the
  Kubernetes / systemd / container paths.

### Remaining gap

- **openraft 0.10 upgrade** (waiting on its stable release) for
  real `MoveLeader.transfer_leader()`.

## [v0.4.0] — 2026-05-19

### 2026-05-19
- **feat(ctl):** `fastetcd-ctl` is now a real (small) client.
  Subcommands: `put`, `get [--prefix]`, `del [--prefix]`,
  `snapshot-save <path>` (streams `Maintenance.Snapshot` to a local
  file). Useful for smoke-testing fastetcd without the Go
  toolchain.
- **docs:** README rewrite for v0.4.0. Updated architecture
  diagram includes the AuthInterceptor + per-key authz; quick
  start uses both `etcdctl` and `fastetcd-ctl`; testing section
  cross-references `docs/02-testing.md`'s three rings; deployment
  section pointers at `docs/03-deploy.md`.
- **feat(server):** gRPC health service. Adds the standard
  `grpc.health.v1.Health` to the client port so service meshes
  and k8s gRPC probes work out of the box. All fastetcd services
  (KV / Cluster / Maintenance / Watch / Lease / Auth) are
  reported as `SERVING` at startup.
- **chore(deploy):** Helm chart at `deploy/charts/fastetcd`.
  StatefulSet of N replicas with stable peer DNS via a headless
  Service; auto-generates `--initial-cluster` from the replica
  set (override with `cluster.override`). Persistent
  volumeClaimTemplates per replica. Optional TLS via a referenced
  Secret. Optional `ServiceMonitor` for the Prometheus operator.
  k8s-native readiness/liveness via the new gRPC health service.

## [v0.4.0] — 2026-05-19

Production-grade hardening since v0.3.0: TLS, full Auth enforcement
(Phase 2 + Phase 3), Prometheus metrics, GitHub Actions CI,
distroless container, deployment guide.

### Added

- **TLS** for the client and peer gRPC listeners
  (`--cert-file` / `--key-file` / `--trusted-ca-file` /
  `--client-cert-auth`, matching etcd's flag shape).
- **Auth Phase 2** — per-request token enforcement.
  `AuthInterceptor` wraps every non-Auth gRPC service via
  `with_interceptor`; when auth is enabled, requests must carry a
  valid `token` metadata field. `AuthState` is now backed by
  `std::sync` primitives so the sync tonic interceptor can read
  live state. 4 enforcement tests.
- **Auth Phase 3** — per-key permission enforcement. New `authz`
  module checks every KV request against the authenticated user's
  roles + permissions. `Range` requires Read; `Put` /
  `DeleteRange` require Write. `root` user / `root` role bypass.
  3 enforcement tests.
- **Prometheus `/metrics`** endpoint on a side port
  (`--listen-metrics-url`, default `127.0.0.1:2381`). Exports
  etcd-compatible names: `etcd_server_has_leader`,
  `etcd_server_leader_changes_seen_total`,
  `etcd_mvcc_db_total_size_in_bytes`,
  `etcd_debugging_mvcc_current_revision`,
  `etcd_debugging_mvcc_compact_revision`. Lazy-refreshed on each
  scrape; no background task.
- **GitHub Actions CI** at `.github/workflows/ci.yml`. Matrix:
  Linux + macOS × default features, plus Linux-only `wal-engine`
  + `iouring` jobs. On tag push: builds release Linux binary and
  pushes a container image to `ghcr.io/glennswest/fastetcd`.
- **Container** images: `Dockerfile` (build-from-source) and
  `Dockerfile.ci` (consume pre-built artifact). Distroless
  runtime; runs as `nonroot`; exposes 2379 (client) + 2380 (peer)
  + 2381 (metrics).
- **`docs/03-deploy.md`** — production deployment guide covering
  container, systemd unit, TLS, Auth bootstrap, multi-node config,
  backups, and migration from upstream etcd.

### Remaining gap

- **openraft 0.10 upgrade** (waiting on its stable release) for
  real `MoveLeader.transfer_leader()`.

## [v0.3.0] — 2026-05-19

### 2026-05-19
- **feat(server):** Prometheus `/metrics` endpoint on a side port
  (`--listen-metrics-url`, default `127.0.0.1:2381`). Exports
  metric names that match etcd's where they map directly so
  existing dashboards and alerts work unchanged:
  `etcd_server_has_leader`,
  `etcd_server_leader_changes_seen_total`,
  `etcd_mvcc_db_total_size_in_bytes`,
  `etcd_debugging_mvcc_current_revision`,
  `etcd_debugging_mvcc_compact_revision`. Lazy-refreshed on every
  scrape — no background task — so the endpoint always reports
  current truth. Served via a minimal `hyper` HTTP/1 handler.
- **chore(ci):** GitHub Actions workflow at `.github/workflows/ci.yml`.
  Test matrix: Linux + macOS × default features, plus a
  Linux-only `wal-engine` job and a Linux-only `iouring` job
  (since `tokio-uring` is target-gated to Linux). On tag pushes
  (`vX.Y.Z`), builds a release Linux binary, pushes it to
  `ghcr.io/glennswest/fastetcd:tag` and `:latest` using
  `Dockerfile.ci` (which expects the binary as build context).
- **chore(container):** Two-Dockerfile setup. `Dockerfile` builds
  fastetcd from source in `rust:1.82-slim` then copies the binary
  into `gcr.io/distroless/cc-debian12`. `Dockerfile.ci` skips the
  build stage and copies a pre-built binary (the artifact from
  the CI job) for faster image production. Distroless gives us
  glibc without the full Debian userland; image runs as
  `nonroot`.
- **docs:** New `docs/03-deploy.md` covers container, systemd
  unit, TLS, Auth bootstrap, multi-node config, backups, and
  migration from upstream etcd.
- **feat(server):** Auth Phase 3 — per-key permission enforcement.
  New `authz` module checks every KV request against the
  authenticated user's roles. `Range` requires Read, `Put` and
  `DeleteRange` require Write. `root` user / `root` role bypass.
  Permission ranges follow etcd semantics (single key, prefix,
  `[key, range_end)`). The `AuthInterceptor` now inserts a typed
  `UserIdentity` into request extensions on every authenticated
  call; KV handlers read it and call `authz::authorize(...)`. 3
  new tests pass: out-of-range write is denied; in-range write is
  allowed; read-only role can't write.
- **feat(server):** TLS support for the client and peer gRPC
  listeners. New flags `--cert-file`, `--key-file`,
  `--trusted-ca-file`, `--client-cert-auth` matching etcd's
  shape. When `--cert-file` + `--key-file` are both set, the
  server listens over TLS (via tonic's `rustls` backend);
  `--client-cert-auth` additionally requires every client to
  present a TLS certificate signed by `--trusted-ca-file`. The
  same identity is used on both the client port and the peer
  port. Flag-parsing rejects the asymmetric case
  (`--cert-file` without `--key-file` etc.) with a clear error.
- **feat(server):** Auth Phase 2 — per-request token enforcement.
  `AuthState` refactored to use std::sync primitives (`AtomicBool`
  for the enabled flag, `std::sync::Mutex` for the token registry)
  so the sync tonic interceptor can read live state without an
  async runtime. `AuthInterceptor` now wraps every non-Auth gRPC
  service via `with_interceptor`; when auth is enabled it requires
  a valid `token` metadata field on every request and returns
  `Unauthenticated` otherwise. The Auth service itself stays
  unauthenticated so clients can still call `Authenticate`. 4 new
  enforcement tests pass: rejected-without-token,
  succeeds-with-valid-token, rejected-with-invalid-token,
  disable-restores-passthrough.

## [v0.3.0] — 2026-05-19

Closes Auth, Defragment, and the real iouring engine from the v0.2.0
"remaining known gaps" list. The only gap from v0.1.0 still open is
the openraft 0.10 upgrade (waiting on its stable release).

### Added

- **Auth gRPC service — Phase 1**: full surface of every Auth RPC
  (`AuthEnable` / `Disable` / `Status`, `Authenticate`, complete
  User / Role CRUD plus grant/revoke). Passwords hashed with
  `argon2`. `Authenticate` returns a 32-byte hex-encoded token
  tracked in an in-memory session registry. `AuthEnable` refuses
  unless a `root` user exists (matches etcd). `RoleDelete`
  cascade-drops the role from every user that referenced it.
  Persisted in dedicated `auth_state` / `auth_users` / `auth_roles`
  tables outside the MVCC revisioned space.
- **Real `Maintenance.Defragment`**: new `KvStore::defragment()`
  trait method (default no-op). redb wraps its `Database` in a
  `tokio::sync::RwLock` and runs `compact()` under the write
  lock; commits/reads share the read lock so defragmentation
  serializes against writers without starving readers.
  WAL-engine compacts by replaying its in-memory index to a tmp
  WAL and atomic-renaming. Tested end-to-end via the
  `Maintenance.Defragment` gRPC handler.
- **Real `IouringEngine`** (Linux-only, behind cargo feature
  `iouring`). A dedicated OS thread (`fastetcd-iouring`) hosts a
  `tokio_uring::start` runtime that owns the WAL file and the
  in-memory MVCC index. The public engine forwards every
  operation through a bounded `mpsc` channel and awaits results
  on per-call oneshots. Same on-disk format as `WalEngine` so a
  file written by one can be read by the other. The conformance
  suite ports verbatim (6 tests, gated `cfg(target_os = "linux")`).
  Non-Linux builds with `--features iouring` compile cleanly
  because `tokio-uring` is target-gated to Linux in `Cargo.toml`.

### Changed

- **`Maintenance.MoveLeader`** continues to return `Unimplemented`
  pending the openraft 0.10 upgrade (alpha-only, not safe to
  depend on yet). It now validates the target is a current voter
  before bailing.

### Known gaps remaining

- **openraft 0.10 upgrade** (waiting on stable release) — unlocks
  real `MoveLeader` via `Trigger::transfer_leader`.
- **iouring tuning**: `O_DIRECT` + aligned buffers (page-cache
  bypass) and group-commit windowing are follow-ups; the current
  iouring engine delivers the io_uring submission path but not
  yet the tail-latency wins those features unlock.
- **Auth Phase 2**: per-request token enforcement. tonic 0.12's
  sync interceptor signature can't `.await` the async token
  registry; the right shape is a `tower::Layer` wrapper, which
  is the next follow-up.

## [v0.2.0] — 2026-05-19

### 2026-05-19
- **feat(storage):** Real `IouringEngine` implementation
  (Linux-only, behind cargo feature `iouring`). A dedicated OS
  thread hosts a `tokio_uring::start` runtime that owns the WAL
  file and the in-memory MVCC index; the public engine forwards
  every operation through a bounded `mpsc::channel<Command>` and
  awaits results on per-call oneshots. Same on-disk format as
  `WalEngine` (length-prefixed bincode batches) so the two are
  binary-compatible. Conformance suite ports verbatim — six
  tests gated by `cfg(target_os = "linux")` exercise the engine
  on Linux CI. macOS/Windows builds with `--features iouring`
  compile cleanly because the `tokio-uring` dep is also
  target-gated to Linux. **Known gaps** vs a full production
  io_uring engine: `O_DIRECT` + aligned-buffer plumbing
  (page-cache bypass) and group-commit windowing (coalescing
  commits within ~1ms into one fsync) are both follow-ups; the
  current commit lands the io_uring submission path, not yet
  the tail-latency wins those features deliver.
- **feat(storage + server):** `Maintenance.Defragment` is real.
  New `KvStore::defragment()` trait method (default no-op for
  engines that don't compact). redb engine wraps its
  `Database` in a `tokio::sync::RwLock` and runs `compact()`
  under the write lock; commit/snapshot take the read lock so
  defrag serializes against writes without starving reads. WAL
  engine compacts by replaying its in-memory index into a fresh
  WAL file and atomically renaming. `Maintenance.Defragment`
  delegates to the active engine's implementation.
  Test: write+overwrite 50 keys, defragment, verify the latest
  value is still readable.
- **feat(server):** Auth gRPC service — Phase 1. Implements every
  Auth RPC (`AuthEnable` / `Disable` / `Status`, `Authenticate`,
  full User / Role CRUD, grant / revoke). Passwords hashed with
  `argon2` (default cost). Authenticate validates the stored hash
  and returns a 32-byte hex-encoded random token; tokens live in
  an in-memory registry on the local node. AuthEnable refuses
  unless a `root` user has been added (matches etcd's
  precondition). RoleDelete cascade-drops the role from every
  user that referenced it. New `mvcc/auth.rs` defines persisted
  `StoredUser` / `StoredRole` / `StoredPermission` types; auth
  data lives in dedicated tables outside the MVCC revisioned
  space (matching etcd's split). 6 new gRPC tests pass.
- **Phase 2 (not in this commit):** per-request token enforcement
  via a tower::Layer wrapper. The Phase 1 `AuthInterceptor`
  placeholder is wired but accepts every request — tonic 0.12's
  sync interceptor signature can't await the token registry
  cleanly; switching to a tower::Layer is the right shape.

## [v0.2.0] — 2026-05-19

Closes every known gap from v0.1.0 except the iouring kernel-bypass
backend (which remains genuinely multi-week follow-up work). 84
tests pass workspace-wide (+9 since v0.1.0). The `etcd-client`
third-party Rust client successfully drives a fastetcd server
through put / get / range / delete / txn / lease / watch /
member-list / status without modification — the strongest
wire-compat signal we can ship in CI.

### Added

- **Lease auto-expiry ticker** (`crates/server/src/lease_expiry.rs`).
  Background task runs on the leader only, once per second walks
  the persisted lease set, and proposes `LeaseRevoke` entries for
  any whose `deadline_unix_secs < now`. Cascade-delete fires through
  the same path explicit revokes use, so watchers see the delete
  events normally. Closes the v0.1.0 "no auto-expiry" gap.
- **Real cluster membership handlers** (`crates/server/src/cluster.rs`).
  `MemberAdd` derives a stable node id from the peer URL, registers
  the URL with the live `PeerEndpoints` map, calls openraft's
  `add_learner`, and (for non-learner) `change_membership` to
  promote. `MemberRemove` rebuilds the voter set minus the target
  and drops peer/directory entries (refuses self-removal).
  `MemberUpdate` rewrites the peer URL. `MemberPromote` lifts a
  learner to voter. `MemberList` returns the live directory with
  name + URLs + learner state. Replaces the v0.1.0 `Unimplemented`
  stubs.
- **Revision-preserving migration**
  (`MvccStore::bulk_load_records`, `MigrationMode::PreserveRevisions`).
  `fastetcd-migrate --preserve-revisions` writes `mvcc_kv` +
  `mvcc_idx` (+ `lease_keys`) directly so source records retain
  their original `create_revision`, `mod_revision`, `version`, and
  `lease`. After migration with the flag, `Range(rev)` and
  `Watch(start_rev)` behave identically to the source server's
  history.
- **Third-party Rust client compatibility tests**
  (`crates/server/tests/etcd_client_compat.rs`). Uses the
  `etcd-client` crate (etcdv3/etcd-client) — which shares no code
  with fastetcd — to drive fastetcd through put / get / range with
  prefix / delete-range with prev_kv / Txn compare-and-set / lease
  grant+attach+revoke with cascade-delete / Watch / MemberList /
  Status. 8 tests, ~0.5s, runs in normal CI without needing the
  Go toolchain.
- **`tests/etcdctl_smoke.sh`** — optional out-of-tree wire-compat
  smoke using the canonical `etcdctl` client. Boots a release-mode
  fastetcd, runs a representative command set, tears down. Skips
  with a clear message when etcdctl isn't installed.
- **`docs/02-testing.md`** — three-ring testing strategy: workspace
  tests, third-party client, upstream etcd suites (with concrete
  pointers at the robustness suite + Jepsen + K8s e2e for higher
  rings).

### Changed

- `Maintenance.MoveLeader` now validates the target is a current
  voter (`FailedPrecondition` if not — matches etcd) and returns a
  typed `Unimplemented` with a precise explanation of the
  openraft-0.9 limitation. Real leader transfer arrives with an
  openraft 0.10 upgrade.

### Remaining known gaps

- **iouring kernel-bypass file I/O.** `WalEngine` ships the
  architecture; swapping the file-I/O layer for glommio + `O_DIRECT`
  remains the right next step for sub-ms p99 on Linux.
- **openraft 0.10 upgrade** — needed for `MoveLeader`'s real
  implementation and potentially other primitives.
- **Auth gRPC service**.
- **`Defragment` / `Downgrade`**.

## [v0.1.0] — 2026-05-19

### 2026-05-19
- **test(server):** Third-party Rust client compatibility tests.
  New `tests/etcd_client_compat.rs` uses the widely-used
  `etcd-client` crate (etcdv3/etcd-client) — which shares no code
  with fastetcd — to validate the wire protocol end-to-end: put /
  get / range with prefix / delete-range with prev_kv / Txn
  compare-and-set / Lease grant+attach+revoke with cascade-delete /
  Watch (drop create-ack + progress notifies) / MemberList /
  Status. 8 tests, runs in ~0.5s. This is the strongest in-repo
  wire-compat signal.
- **test(harness):** `tests/etcdctl_smoke.sh` — optional shell
  harness that boots a release-build fastetcd and runs `etcdctl`
  through a representative command set (put/get/del/range/txn/
  lease/member/endpoint-status). Skipped when etcdctl isn't on
  PATH.
- **docs:** New `docs/02-testing.md` lays out the three-ring
  testing strategy (workspace tests → third-party Rust client →
  upstream etcd robustness / etcdctl / Jepsen / Kubernetes e2e)
  and points future correctness work at etcd's robustness suite
  as the highest-ROI investment.
- **feat(storage + migrate):** Revision-preserving migration. New
  `MvccStore::bulk_load_records(BulkKey[], next_rev)` writes
  `mvcc_kv` + `mvcc_idx` (and `lease_keys`) directly so source
  records retain their original `create_revision`, `mod_revision`,
  `version`, `lease`, and tombstone state. `fastetcd-migrate`
  gains `--preserve-revisions` (and a corresponding
  `MigrationMode::PreserveRevisions` library API). After migration
  with the new flag, `Range(rev)` and `Watch(start_rev)` behave
  identically to the source server's history. Multi-generation
  per-key is collapsed to "everything up to the most recent
  tombstone + its generation"; multi-generation history support
  is a follow-up.
- **feat(server):** `Maintenance.MoveLeader` now validates the
  target is a current voter and returns a typed
  `FailedPrecondition` for invalid targets; for valid ones it
  surfaces openraft 0.9's lack of an explicit `transfer_leader`
  primitive via `Unimplemented` with a precise message. Real
  transfer arrives with the openraft 0.10 upgrade.
- **feat(server):** Real cluster membership handlers. `MemberAdd`
  derives a stable node id from the peer URL (FNV-1a hash, masked
  to 63 bits), registers the URL with the live `PeerEndpoints` map
  used by `GrpcNetworkFactory` (so the leader can dial the new node
  immediately), and calls openraft's `add_learner`; voting members
  additionally call `change_membership` to promote. `MemberRemove`
  removes from voters via `change_membership(remaining, false)` and
  drops the peer/directory entries (refuses to remove self).
  `MemberUpdate` rewrites the peer URL entry; `MemberPromote` lifts
  a learner to voter. `MemberList` returns the live directory which
  also tracks `name`, `client_urls`, and `is_learner` per member.
  The directory is seeded from `--initial-cluster` on bootstrap.
  Replaces the previous `Unimplemented` stubs. New test verifies
  MemberAdd-as-learner appears in MemberList.
- **feat(server):** Lease auto-expiry ticker. Background task runs
  on the leader only (followers are no-ops) and once per second
  walks the persisted lease set; any lease with
  `deadline_unix_secs < now` is auto-revoked via the same
  `FastetcdLogEntry::LeaseRevoke` path explicit revokes use, so
  attached keys cascade-delete through Raft. Leadership transitions
  hand the work to the new leader on its next tick. Closes a known
  gap from v0.1.0. End-to-end test (`lease_expiry_grpc.rs`) grants
  a 1-second lease, attaches two keys, waits 2.5s, and verifies the
  lease is gone and both keys are deleted.

## [v0.1.0] — 2026-05-19

Initial usable release. fastetcd boots a single-node or multi-node
cluster, serves the full etcd v3 KV / Watch / Lease / Cluster /
Maintenance gRPC surface, and persists state through openraft.

### Added

- **Project scaffold and Cargo workspace** with six crates: `proto`,
  `storage`, `raft`, `server`, `migrate`, `ctl`. Apache 2.0 license.
- **Vendored etcd v3.6.11 `.proto` files** (`rpc.proto`, `kv.proto`,
  `auth.proto`) with a reproducible `vendor.sh` pipeline that strips
  gogoproto / grpc-gateway / versionpb annotations. `tonic-build`
  codegen emits stubs under `fastetcd_proto::{etcdserverpb, mvccpb,
  authpb}`.
- **Engine-agnostic `KvStore` trait** with concrete `WriteBatch`
  value, `Snapshot` trait, `WriteOptions`, and a conformance test
  suite reusable by any backend.
- **`redb` storage engine** (default; cross-platform). Single-file
  ACID B-tree. Passes the conformance suite (6 tests).
- **`WalEngine` storage engine** (opt-in via `wal-engine` feature).
  Append-only WAL + in-memory `BTreeMap` index, replay-on-open.
  Passes the conformance suite + persistence-across-reopen.
- **MVCC state machine** over `KvStore`: revisions
  (`Revision { main, sub }` packed 16-byte BE), per-key
  generation index, revision-keyed value table, atomic
  multi-mutation `apply`. `Range` supports current/historical
  reads, `limit` (with `more`), `keys_only`, `count_only`.
  `Compact(rev)` walks `KeyIndex` and prunes generations whose
  tombstone is `<= rev`; preserves the floor record per key for
  exact-rev historical reads. `Txn` with `Compare`
  (Version/CreateRev/ModRev/Value/Lease × Equal/NotEqual/Greater/
  Less, single-key or range) and atomic success/failure branches
  sharing one revision. `range_events()` backs Watch historical
  replay.
- **Lease layer** on `MvccStore`: lease records persisted in the
  `lease` table, `lease_keys` reverse index updated on every
  Put/DeleteRange with non-zero lease, `apply_lease_grant`,
  `apply_lease_revoke` cascade-deletes attached keys, `lease_ttl`
  computes remaining seconds, `lease_list`.
- **openraft integration**: `FastetcdLogEntry` (Apply / Txn /
  Compact / LeaseGrant / LeaseRevoke / LeaseKeepAlive / Noop),
  `FastetcdLogResponse`, `FastetcdStateMachine` wrapping
  `MvccStore`, `KvLogStore` (persistent `RaftLogStorage` over
  `KvStore`), `FastetcdSnapshotBuilder`.
- **Multi-node Raft peer transport**: internal proto
  `fastetcd.raft.RaftPeer` (AppendEntries / Vote / InstallSnapshot)
  carrying bincode-serialized openraft messages.
  `GrpcNetworkFactory` lazily dials peers over tonic;
  `RaftPeerService` handles inbound RPCs.
- **KV gRPC service**: Range, Put, DeleteRange, Txn, Compact.
  Routes mutations through Raft; reads served from `MvccStore`
  (serializable; on single-node this is linearizable since there
  are no replicas). `OutOfRange` on compacted-rev reads.
- **Watch gRPC service** (Phase 1 + 2): live event fan-out via a
  `broadcast::channel` on `MvccStore` plus historical replay from
  `start_revision`. Range filters, NOPUT/NODELETE filters,
  `prev_kv`, progress-notify timer, compacted-rev cancellation.
- **Lease gRPC service**: Grant, Revoke, KeepAlive (bidi stream),
  TimeToLive (with optional attached-keys list), Leases.
- **Cluster gRPC service**: `MemberList` returns self;
  Add/Remove/Update/Promote return `Unimplemented` (membership
  changes via openraft are tracked as follow-up work).
- **Maintenance gRPC service**: Status (real raft + MVCC values),
  Hash / HashKV (SHA-256 folded to u32), Snapshot (streaming),
  Alarm, Defragment (no-op), MoveLeader / Downgrade unimplemented.
- **`fastetcd-migrate` tool**: reads an etcd v3 BoltDB snapshot
  (via `bbolt-rs`), keeps the latest record per user-key, bulk-
  applies into a fresh `MvccStore`. Tombstones detected via the
  trailing `b't'` on bolt keys.
- **`fastetcd` server binary** with etcd-shaped flags:
  `--name`, `--node-id`, `--cluster-id`, `--data-dir`,
  `--listen-client-url`, `--listen-peer-url`, `--initial-cluster`,
  `--initial-cluster-state`. Multi-port serving: client services
  on one socket, RaftPeer service on the peer socket. Single
  `redb` file in `--data-dir` backs both MVCC state and Raft log.
- **Criterion benchmark harness** for the MVCC layer: put-single,
  range-single, batched put, delete-range, comparable across
  engines (`redb` vs `wal`).
- **75 tests pass workspace-wide.** All gRPC services have
  end-to-end tests through real tonic clients; a 3-node multinode
  test validates Raft replication over the gRPC peer transport.

### Known gaps

These are documented and tracked as follow-up work:

- **iouring kernel-bypass file I/O.** The `iouring` cargo feature
  exists and depends on `wal-engine`, but the glommio + `O_DIRECT`
  file-I/O layer that delivers the actual sub-ms p99 is not yet
  implemented. `WalEngine` provides the architectural shape that
  swap will live under.
- **Lease auto-expiry.** Deadlines are persisted and
  `LeaseTimeToLive` returns correct remaining seconds, but no
  leader-side ticker auto-revokes expired leases. Clients must
  explicitly revoke for cascade-delete to fire.
- **Cluster membership changes** (`MemberAdd` / `Remove` / `Update`
  / `Promote`). The peer transport is in; the gRPC handlers
  currently return `Unimplemented`. Wiring through openraft's
  `change_membership` API is straightforward follow-up.
- **Auth gRPC service** is deferred. Common deployments use TLS
  client-cert authentication outside the etcd Auth subsystem.
- **`MoveLeader` / `Defragment` / `Downgrade`** return
  `Unimplemented`.
- **Migration tool revision history**: currently imports only the
  latest record per user-key. Revision-preserving import is a
  follow-up (it requires direct mvcc_kv / mvcc_idx writes
  bypassing the public `apply` path).

### Storage architecture (recap)

```
┌──────────────────────────────────────────────────────────────────┐
│ tonic gRPC: KV / Watch / Lease / Cluster / Maintenance           │
└──────────────────────────────┬───────────────────────────────────┘
                               │ (writes proposed through Raft)
                               ▼
┌──────────────────────────────────────────────────────────────────┐
│ openraft — consensus, log replication, membership, snapshots     │
│ KvLogStore over KvStore   ·   FastetcdStateMachine over MvccStore │
└──────────────────────────────┬───────────────────────────────────┘
                               │ (apply)
                               ▼
┌──────────────────────────────────────────────────────────────────┐
│ MVCC state machine: revisions, generations, leases, events       │
└──────────────────────────────┬───────────────────────────────────┘
                               │ (KvStore trait, runtime-selectable)
                               ▼
                ┌──────────────┴──────────────┐
                │                             │
            redb engine                  wal-engine
        (default, B-tree)         (append-only WAL +
                                   in-memory BTreeMap;
                                   iouring backend below
                                   this is future work)
```

## [v0.0.0] — pre-release

See git history for individual commits prior to v0.1.0.

