//! fastetcd#259 on the real binary: a member killed with writes only in
//! the raft WAL comes back with every key, and its bytes in use count
//! them. The figure used to be measured on the data file alone, right
//! after the replay put those writes in RAM, and was then kept for
//! minutes, so it read as lost data.

use std::ffi::OsStr;
use std::time::Duration;

mod spawned;

use fastetcd_proto::etcdserverpb as pb;
use fastetcd_proto::etcdserverpb::kv_client::KvClient;
use fastetcd_proto::etcdserverpb::maintenance_client::MaintenanceClient;

const KEYS: usize = 40;
const VALUE: usize = 200 * 1024;

fn key(i: usize) -> Vec<u8> {
    format!("blob-{i:03}").into_bytes()
}

/// Different for every key, so a value under the wrong key is seen.
fn value(i: usize) -> Vec<u8> {
    (0..VALUE).map(|b| (b * 31 + i * 7 + b / 251) as u8).collect()
}

async fn serving(member: &spawned::Spawned) -> KvClient<tonic::transport::Channel> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        if let Ok(mut kv) = KvClient::connect(member.client_url()).await {
            if kv.range(pb::RangeRequest { key: b"x".to_vec(), ..Default::default() }).await.is_ok() {
                return kv;
            }
        }
        assert!(tokio::time::Instant::now() < deadline, "no read in 30 s:\n{}", member.log_tail());
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bytes_in_use_after_a_kill_count_the_replayed_writes() {
    let data = tempfile::tempdir().unwrap();
    // No checkpoint while the test runs: the writes stay in the WAL.
    let args = [
        OsStr::new("--data-dir"),
        data.path().as_os_str(),
        OsStr::new("--wal-checkpoint-interval-ms"),
        OsStr::new("600000"),
        OsStr::new("--wal-checkpoint-entries"),
        OsStr::new("1000000"),
    ];

    let mut member = spawned::spawn_fastetcd(&args).await;
    let mut kv = serving(&member).await;
    for i in 0..KEYS {
        kv.put(pb::PutRequest { key: key(i), value: value(i), ..Default::default() }).await.unwrap();
    }
    member.child.kill().await.unwrap();

    let member = spawned::spawn_fastetcd(&args).await;
    let mut kv = serving(&member).await;
    for i in 0..KEYS {
        let r = kv.range(pb::RangeRequest { key: key(i), ..Default::default() }).await.unwrap().into_inner();
        assert_eq!(r.kvs.len(), 1, "blob-{i:03} is gone after the kill");
        assert!(r.kvs[0].value == value(i), "blob-{i:03} changed across the kill");
    }

    let written = (KEYS * VALUE) as i64;
    let mut status = MaintenanceClient::connect(member.client_url()).await.unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        // The first walk may still run, and the figure is capped by the
        // file size sampled before it, until the monitor's next sample.
        let s = status.status(pb::StatusRequest {}).await.unwrap().into_inner();
        if s.db_size_in_use >= written {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "{} bytes in use (file {}) with {written} bytes of values held:\n{}",
            s.db_size_in_use,
            s.db_size,
            member.log_tail()
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}
