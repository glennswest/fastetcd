# Disk space: keeping a bounded volume bounded

fastetcd is normally deployed onto a fixed-size volume. This document
covers what makes the store grow, what fastetcd does about it on its
own, what you can tune, and how to dig out a volume that has already
filled.

Background: fastetcd#14, where a single-node cluster filled a 64 MB data
volume after about a day of ordinary control-plane traffic and then
wedged in both directions.

## Why a store grows

Four things accumulate, and only the first is your data:

| What | Grows because | Bounded by |
|---|---|---|
| MVCC history | every write keeps the previous revision of the key | compaction |
| Raft log | every proposal is appended (concurrent ones as one batch entry, #75) | a snapshot, then purge |
| Raft snapshot | it is a full serialized copy of the database | retention (`--max-snapshots`) |
| Free pages inside the data file | a copy-on-write B-tree reuses freed pages but does not shrink the file | defragment |

A store can therefore be mostly empty and still occupy the whole volume:
deleting every key frees pages inside the file without returning a byte
to the filesystem. `dbSize` (the file) and `dbSizeInUse` (the pages
actually held) are reported separately for exactly this reason.

`dbSizeInUse` costs a walk of every page of the data file, which redb
can only do holding its writer (checkpoints wait for it). So it is a
cached figure: re-measured by the space monitor at most every 5
minutes, and since 1.35.1 (#166) no sooner than 200 times as long as the
last walk took (a 3 s walk: every 10 minutes), one walk at a time, on a
blocking thread. `Maintenance.Status` and `/metrics` read the cached
figure; a walk of a second or more is logged (`measuring the data file's
live bytes held the engine's writer`). The NOSPACE alarm and the reclaim
do not depend on it: they use the file and directory sizes and the
filesystem's free space, and the reclaim measures afresh before it
defragments.

The gap between them is an **upper bound** on what a defragment can
return, not a promise. The allocator can usually only give back whole
regions at the end of the file, so a store whose live pages are spread
across it frees less — sometimes nothing. Read the figure as "is a
defragment worth the pause", never as "I will get this many bytes".
Two related things to know:

- Deleting a lot of keys does not immediately move bytes from
  `dbSizeInUse` to the gap: the engine releases those pages on a later
  commit. The figure catches up within a commit or two, which is why the
  reclaim path compacts *before* it measures.
- If a defragment frees nothing, the live data itself is what fills the
  volume. Compact history to turn live pages into free ones, then
  defragment again.

## Why running out is a deadlock, not a slowdown

When the volume fills, the snapshot write fails with `ENOSPC`. openraft
surfaces that storage error on the linearizable read barrier *and* on
every proposal, so:

```
status: Unavailable, message: "linearizable read barrier: when Write Snapshot(...): No space left on device"
status: Unavailable, message: "raft client_write: when Write Snapshot(...): No space left on device"
```

Reads fail. Writes fail. And the one recovery a client could attempt —
deleting keys so the next snapshot fits — is refused for the same
reason. Every process is healthy and the cluster is down.

So the design goal is not to fail gracefully at 100%; it is to never
arrive there.

## What fastetcd does on its own

**Measures the real thing.** Occupancy is sampled every
`--space-check-interval-secs` (default 30): the data file, the retained
snapshots, and the filesystem's actual free space via `statvfs`. The
effective capacity is the *smaller* of `--quota-backend-bytes` and what
the store can really reach on the device. A 2 GiB quota on a 64 MB
volume is not a limit, it is a fiction — and it is that fiction that let
the store run into `ENOSPC` with every threshold reporting healthy.
What the data directory holds is counted in allocated blocks (since 1.38.0,
#182): redb grows its file ahead of what it has written, and those holes
take no space, so `dbSize` can be twice what the file holds on the device.

**Bounds the raft log in bytes** (since 1.38.0, #182), not only in writes:
once the WAL's segments pass `--wal-max-bytes` (default an eighth of the
volume or the quota, 64 MiB to 1 GiB) a snapshot is taken at once, and a
purge keeps at most half of that, whatever `--max-in-snapshot-log-to-keep`
allows. With small objects the counts are what bind; at 900 KiB a value,
5000 writes between snapshots are 4.5 GiB of log. A follower further behind
than the log gets a snapshot.

**Rolls snapshots off before writing new ones.** Snapshots are retained
as a numbered set and pruned oldest-first *ahead* of the next write, so
writing snapshot N+1 never needs room for `--max-snapshots + 1` copies at
once. Leftover temp files and half-written pairs are reclaimed on
startup. If a snapshot write still hits `ENOSPC`, every retained
snapshot is discarded and the write is retried — openraft can always
rebuild one, and a node with no snapshot is worth more than a node that
cannot write one.

A snapshot *received* from the leader is the exception (since 1.20.1,
#45): the retained one is kept until the received one is installed, and
rolled off then. openraft resends a snapshot whose transfer timed out,
and drops the copy if the first was installed meanwhile; rolling off
when a transfer began deleted the snapshot just installed. So while a
member receives a snapshot it holds one extra copy if the disk has room;
if it has not, the first chunk that hits `ENOSPC` discards the retained
snapshots and is written again, as before.

**Moves snapshots through files, not memory.** A snapshot is serialized
straight into its file and fsynced; sent to a lagging follower by
reading that file a chunk at a time; received into a temp file in the
follower's `snapshots/` directory; and installed by decoding from that
file and renaming it into place as the follower's retained snapshot. At
no step is the encoded database held in RAM, and a received snapshot is
never written twice. Since 1.32.3 its tables are not held decoded either
(#62): a build writes them from the engine 128 records at a time, and an
install decodes them a record at a time into one durable engine commit
(still atomic: a body that cannot be read to its end installs nothing).
The format is unchanged. Receiving follows the same rules as any other
snapshot write: the follower's retained snapshots are rolled off before
the first chunk lands, and on `ENOSPC` they are discarded and the chunk
retried. If the disk still cannot take it, the snapshot is received,
built or kept **in memory** instead. That was how every snapshot worked
before 1.2.4, and it keeps a full volume from becoming a storage error.
A transfer that is cut off leaves nothing behind: its temp file is
deleted, or reclaimed on the next start, and the live database is not
touched until install.

Two transient costs to size for. A snapshot rolled off *while it is
being sent* keeps its disk blocks until that transfer ends, because the
sender still has it open. And a node asked for a snapshot when it has
none on disk (it just rolled its own off to receive one, or could not
write one) builds one on the spot rather than fail replication. Both are
bounded by one extra snapshot, and both fall back to memory rather than
fail if the disk cannot hold it.

**Reclaims at the high-water mark** (default 80% of capacity), in the
order that actually frees bytes:

1. Compact MVCC history to `--space-reclaim-retention` revisions (1000
   by default). This runs even with `--auto-compaction-retention 0`: an
   unbounded history is the usual reason a bounded volume fills.
2. Trigger a raft snapshot, so openraft can purge the log it has
   already applied instead of waiting for the next `--snapshot-count`
   boundary.
3. Defragment, if at least a few MB would come back. This is the only
   step that returns space to the filesystem, and it pauses reads and
   writes while it runs — so it is skipped when the live data itself is
   what fills the volume. In place it often frees nothing (see above), so
   it is followed by the rewrite below. Here the rewrite is admitted on
   whether the copy fits on the filesystem, not on the high-water mark
   the store is already above (since 1.43.6, #221; before, a store at
   the alarm never rewrote, and the alarm stayed raised after its keys
   were deleted): the live bytes plus an eighth, with 1% of the
   filesystem (at least 1 MiB) left free, and at least
   `--defrag-min-reclaim-bytes` to come back. Not without a filesystem
   probe, and not with `--defrag-free-percent 0`. A rewrite it skips is
   logged at `warn` (`no rewrite under disk pressure`, with why).

The snapshot step waits for its snapshot and purges the whole log it covers
(since 1.38.0, #182), and is skipped when nothing was applied since the last
one. While the alarm is raised the reclaim runs whatever the occupancy, and
step 1 compacts to the current revision: writes are refused, so the revision
stands still, and any window before it keeps every value live at its start,
including those of the keys just deleted. A client that wanted an older
revision relists.

**Keeps the file small in the background** (since 1.37.0, #177), before
any mark is reached:

- **Compaction.** Under Kubernetes the apiserver compacts: rustkube's
  kube-apiserver every 5 min (`--etcd-compaction-interval`, upstream's
  default, one apiserver per interval). A store with no apiserver sets
  `--auto-compaction-retention`.
- **Raft snapshot + log purge** every `--snapshot-count` writes (#80), and
  since 1.37.0 also once the last snapshot is `--snapshot-interval-secs`
  old (1800) and any write was applied since, so a quiet member's raft log
  and WAL segments are purged too.
- **A rewrite of the data file into a fresh one**, every
  `--defrag-check-interval-secs` (600) once at least
  `--defrag-free-percent` (50) of a file of at least
  `--defrag-min-file-bytes` (64 MiB) is free pages, and the copy (about
  the live bytes) fits under the high-water mark. Free pages are what
  compaction and purges leave behind: a copy-on-write B-tree never gives
  them back on its own. Reads and writes go on during the rewrite:
  1. a read transaction is taken, and from that moment every commit to
     the data file is also recorded (in RAM, at most 256 MiB: more and
     the rewrite gives up);
  2. every table is copied from it into `fastetcd.redb.rewrite`, 4 MiB at
     a time, sleeping `--defrag-pace` (4) times as long as each chunk
     took, so the copy uses about a fifth of the disk (an HDD keeps
     serving); the new file is then compacted;
  3. the recorded commits are applied to it in passes, until little is
     left;
  4. **the switch**: commits and new reads wait while the rest is
     applied, the new file is committed durably, closed, reopened and
     renamed over `fastetcd.redb`, and the directory synced. That pause
     is about two fsyncs. Reads already running finish on the old file,
     whose blocks are freed when the last of them ends. The rename is
     the switch: from it on the member uses the new file. If the
     directory sync after it fails, the member refuses writes (each
     retries the sync first) until the directory syncs, so no write is
     acknowledged that a restart might not find (1.43.6, #217; the error
     is logged at `error`).

  The volume needs room for the copy while it runs, which is why it is
  checked against the high-water mark first; above the mark the reclaim
  above does the job (its in-place defragment, then this rewrite if the
  copy fits on the filesystem). A raft
  snapshot installed during the copy abandons it (the copy is out of
  date). A kill at any point leaves `fastetcd.redb` as it was: an
  unfinished `fastetcd.redb.rewrite` is removed at the next start. Each
  pass logs `data file rewritten and switched` (target
  `fastetcd::space`) with the sizes before and after, the live bytes, the
  free share, the records copied, the commits caught up, the time taken
  and the switch's pause; skipped checks log why at debug.

**Alarms at the alarm mark** (default 95%), while the store still works.
`NOSPACE` is raised, and writes — `Put`, a `Txn` containing a put,
`LeaseGrant` — are refused with gRPC `ResourceExhausted` and etcd's
message, `etcdserver: mvcc: database space exceeded`. Reads, deletes,
compaction and defragment are deliberately **not** gated: refusing those
is what turns a full volume into an unrecoverable one. The alarm clears
itself once occupancy falls back below `--space-clear-percent` (70): delete
keys, and the reclaim (within `--space-check-interval-secs`, at most once a
minute) brings the store down with no `alarm disarm`.

## What fits on a volume

The store needs, at its peak, the data file (the live data, about 1.15x with
the engine's overhead), a snapshot (1x, a full copy) and the raft log (up to
`--wal-max-bytes`, an eighth of the volume). So **live data of up to about
40% of the volume** stays out of the alarm; anything more cannot hold its own
snapshot beside it for long. Measured with `tests/large_values_space.sh`
(900 KiB values, one member, a 1 GiB limit):

| Written | Data file on the device | WAL | Snapshot | Used |
|---|---|---|---|---|
| 281 MiB | 322 MiB | 82 MiB | 281 MiB | 67% |
| 351 MiB | 402 MiB | 32 MiB | 351 MiB | 77% |
| 421 MiB | 482 MiB | 98 MiB | 351 MiB | 91% |
| 457 MiB | 522 MiB | 132 MiB | 351 MiB | 98%: NOSPACE |

Above 80% the reclaim runs at every sample, without changing what the data
needs. For Kubernetes-sized objects use `fastetcd sizing`, which also allows
for MVCC history and upgrade backups.

## Flags

| Flag | Default | What it does |
|---|---|---|
| `--quota-backend-bytes` | `0` | Ceiling on the footprint. `0` = the volume is the limit. |
| `--space-high-water-percent` | `80` | Start reclaiming here. |
| `--space-alarm-percent` | `95` | Raise `NOSPACE` and refuse writes here. |
| `--space-clear-percent` | `70` | Clear the alarm below here. |
| `--space-check-interval-secs` | `30` | Sampling cadence. `0` disables the monitor entirely. |
| `--space-reclaim-retention` | `1000` | Revisions kept when compacting under pressure (none under the alarm). |
| `--auto-defrag` | `true` | Let the reclaim path defragment. |
| `--max-snapshots` | `1` | Snapshots retained on disk. |
| `--auto-compaction-retention` | `0` | Steady-state compaction (off; Kubernetes drives its own). |
| `--snapshot-count` | `5000` | Applied writes between raft snapshots (a batched log entry counts each write in it, #80). |
| `--max-in-snapshot-log-to-keep` | `1000` | Writes kept in the log after a purge. |
| `--wal-max-bytes` | `0` | Snapshot once the WAL's segments hold more; a purge keeps at most half. `0` = an eighth of the volume or quota, 64 MiB to 1 GiB. |
| `--snapshot-interval-secs` | `1800` | Also snapshot once the last one is this old and a write came since. `0` = by count only. |
| `--defrag-free-percent` | `50` | Rewrite the data file in the background once this share of it is free pages. `0` = off. |
| `--defrag-min-file-bytes` | `64 MiB` | Leave a smaller file alone. |
| `--defrag-check-interval-secs` | `600` | How often to check. |
| `--defrag-pace` | `4` | The copy sleeps N times each chunk's time: about 1/(1+N) of the disk. |

Each has an `ETCD_*` environment fallback where etcd has the same flag,
so an unmodified etcd `EnvironmentFile` keeps working.

`--max-snapshots` defaults to 1 rather than etcd's 5 because a fastetcd
snapshot is a full copy of the database: on a fixed-size volume each
extra retained copy is another whole database. Raise it only if you
have the room and want older copies as a safety net.

## Metrics

```
etcd_mvcc_db_total_size_in_bytes           # the file
etcd_mvcc_db_total_size_in_use_in_bytes    # pages actually held
etcd_server_quota_backend_bytes            # effective capacity
fastetcd_store_snapshot_size_in_bytes      # retained snapshots
fastetcd_disk_total_bytes                  # the volume
fastetcd_disk_available_bytes
fastetcd_store_space_used_ratio            # 0-1; 0.8 reclaims, 0.95 alarms
fastetcd_nospace_alarm_active              # 1 while writes are refused
fastetcd_defrag_rewrites_total{result}     # background rewrites, ok / failed
fastetcd_defrag_rewrite_last_seconds       # the last one's duration
fastetcd_defrag_rewrite_last_pause_seconds # how long its switch held reads and writes
fastetcd_defrag_rewrite_last_before_bytes  # the file before and after it
fastetcd_defrag_rewrite_last_after_bytes
```

Bytes in use come from a walk of the whole file, so the figure is kept for
at least 5 minutes (longer when a walk is slow). Each walk first writes the
applied writes still held in RAM into the file, so it counts them; before
1.45.3 it did not, and right after a crash restart, with the WAL's replay
still in RAM, the store read tens of MB smaller than before the crash
(#259). To check that a restart kept the data, read the keys back: bytes in
use also fall when freed pages are reclaimed.

A useful alert fires well before the alarm does:

```yaml
- alert: FastetcdDiskFillingUp
  expr: fastetcd_store_space_used_ratio > 0.7
  for: 15m
```

## Digging out

**While the server is running** — the alarm has fired but the store is
still serving:

```bash
fastetcd-ctl status                    # dbSize vs dbSizeInUse vs capacity
fastetcd-ctl compact <revision>        # accepted under NOSPACE
fastetcd-ctl del <prefix> --prefix     # accepted under NOSPACE
fastetcd-ctl defrag                    # returns the freed pages
fastetcd-ctl alarm                     # list
fastetcd-ctl alarm --disarm            # clear (re-raised if still over)
```

`etcdctl` works for all of these too — `endpoint status`, `compact`,
`defrag`, `alarm list`, `alarm disarm`.

A defragment on a busy node does not fail: it stops handing out new
read snapshots, waits up to 30 seconds for the in-flight ones to finish,
then compacts. Writes continue during that wait — blocking them would
deadlock, since an apply holds its read snapshot across its own commit.
If a scan or watch holds a snapshot open past the timeout, the error
says so and points at the offline path below.

**When the volume is already full** and the server can no longer do
anything, stop it and defragment offline:

```bash
systemctl stop fastetcd
fastetcd defrag --data-dir /var/lib/fastetcd
systemctl start fastetcd
```

The offline path needs no quorum, no read barrier and no snapshot write
— which is the point, since those are exactly what fails on a full
volume. It also needs no free space to work: redb's compaction moves
live pages toward the front of the existing file and truncates it.

If the offline defrag reports nothing reclaimable, the live data itself
is what fills the volume. Compact history (or set
`--auto-compaction-retention`) and defragment again, or give the volume
more room.

## Sizing

Ask the binary rather than guess:

```bash
fastetcd sizing --nodes 100                 # or --pods-per-node 110 for a dense cluster
```

It prints the arithmetic, not just a number. The ladder at the default
30 pods/node:

| Nodes | Live data | DB file | Minimum volume | Provision |
|---:|---:|---:|---:|---:|
| 1 | 32 MiB | 67 MiB | 377 MiB | **512 MiB** |
| 10 | 35 MiB | 73 MiB | 403 MiB | **512 MiB** |
| 100 | 63 MiB | 130 MiB | 663 MiB | **1 GiB** |
| 500 | 185 MiB | 386 MiB | 1.8 GiB | **2 GiB** |
| 1000 | 339 MiB | 704 MiB | 3.2 GiB | **4 GiB** |
| 5000 | 1.5 GiB | 3.2 GiB | 14.5 GiB | **16 GiB** |

Two things in that table are worth understanding before trusting it.

**The volume is ~10x the live data, and that is not waste.** A 100-node
cluster stores 63 MiB of Kubernetes objects and wants a 1 GiB volume.
The multipliers, in order of size: MVCC history between compactions
(+30%), the engine's copy-on-write overhead (x1.6), a raft snapshot
(another *full copy* of the database), the raft log, and up to
`--upgrade-backup-retain` safety backups (a full copy each). Sizing for
the 63 MiB is how a volume fills.

**The upgrade safety backup never fills the volume** (since 1.34.3,
#163). It is taken at startup, synchronously, when a different version
opens the data file, into `<data-dir>/backups` by default: the volume
the store runs on. It copies the data file and, since 1.44.5, the raft
WAL beside it (#231). Before copying, fastetcd checks that the copy (both), less
the old backups it would roll off, leaves that filesystem at or below
`--space-high-water-percent` (80%); if not, it skips the backup with a
WARN (`skipped the pre-version safety backup`) and rolls nothing off.
On a 1 GiB volume that is a data file of roughly a third of the volume
or more. To keep a backup for large files, point `--upgrade-backup-dir`
at another volume, or take one with `fastetcd backup --out <path>`
while the node is stopped. The copy costs a read and a write of the
whole file once per version change (tens of seconds for a large file on
a spinning disk); `--upgrade-backup=false` skips it.

The raft-log term assumes 2 KiB per write (`--snapshot-count` x
2 KiB, 10 MiB at the default), plus three WAL segments (48 MiB): since
1.12 the log is in segments in `wal/` written full size up front (#85):
the one being written, a zero-filled spare ready behind it, and a purged
segment that stays until a checkpoint covers it. A leader under
concurrent writes batches up to 4096 proposals (512 KiB) into one log
entry (#75, #94); since 1.18 `--snapshot-count` and
`--max-in-snapshot-log-to-keep` count those writes, not entries, as etcd's
do (#80), so the estimate holds under batching too. (1.10–1.17 counted
entries, and a busy cluster could carry far more log between snapshots
than it shows.)

**Small clusters all land in the same bucket.** 1 node and 10 nodes both
provision at 512 MiB, because below roughly 50 nodes the estimate is
fixed cluster overhead — CRDs, RBAC, ServiceAccounts, API
priority-and-fairness config, none of which scale with node count —
multiplied by those same terms. There is nothing to shave by counting
nodes at that size. Past ~100 nodes the pod term takes over and the
estimate tracks the cluster.

Pod density, not node count, is what actually drives the variable part:
100 nodes at 110 pods/node stores more than twice what 100 nodes at 30
does. If your clusters run dense, pass `--pods-per-node`.

### Letting the server check

```bash
fastetcd --expected-nodes 100 ...
```

At startup this computes the same estimate against the real volume and
says so in the log — while the store is still empty and the answer is
still actionable:

```
ERROR DATA VOLUME IS TOO SMALL for the declared cluster size
      volume=64.0 MiB needs=602.8 MiB provision=1.0 GiB
```

It warns rather than refuses: an operator who knows their cluster better
than the model should not be blocked from starting, and a control plane
that will not boot is worse than one that needs attention later. It also
enables MVCC auto-compaction if `--auto-compaction-retention` was left
at `0`, since an unbounded history is what fills a bounded volume.

### Substituting your own numbers

Every constant in the model is a named value in
`crates/server/src/sizing.rs` with the reasoning attached —
`PER_NODE_BYTES` (10 KiB: a `Node` with up to 50 reported images, its
`Lease`, its `CSINode`), `PER_POD_BYTES` (8 KiB), `FIXED_CLUSTER_BYTES`
(32 MiB), `HISTORY_FRACTION_PCT`, `COW_OVERHEAD_PCT`. If you have
measured your own cluster, those are the numbers to argue with.
