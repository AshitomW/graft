use graft_core::{ConfChange, ConfChangeKind, QuorumModel, RaftConfig, Role};
use graft_health::HealthSignal;
use graft_multigroup::GroupStatus;
use graft_node::GraftServer;
use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tempfile::tempdir;
use tokio::sync::Mutex;

async fn setup_3_node_cluster() -> (
    Vec<Arc<Mutex<GraftServer>>>,
    HashMap<u64, SocketAddr>,
    Vec<tempfile::TempDir>,
) {
    let peers = vec![1, 2, 3];
    let mut addrs = HashMap::new();
    let mut temp_dirs = Vec::new();
    let mut listeners = Vec::new();

    for &id in &peers {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        addrs.insert(id, listener.local_addr().unwrap());
        listeners.push((id, listener));
        temp_dirs.push(tempdir().unwrap());
    }

    let mut servers = Vec::new();
    for (i, (id, listener)) in listeners.into_iter().enumerate() {
        let config = RaftConfig {
            id,
            peers: peers.clone(),
            learners: Vec::new(),
            witnesses: HashSet::new(),
            quorum_model: QuorumModel::Majority,
            election_tick: 5,
            heartbeat_tick: 1,
            pre_vote_enabled: true,
            check_quorum: true,
        };

        let wal_path = temp_dirs[i].path().join(format!("wal-{id}.log"));
        let server =
            GraftServer::start_with_listener(config, wal_path, listener, addrs.clone()).unwrap();
        servers.push(server);
    }

    (servers, addrs, temp_dirs)
}

async fn wait_for_leader(servers: &[Arc<Mutex<GraftServer>>], group_id: u64) -> usize {
    for _ in 0..120 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        for (idx, s) in servers.iter().enumerate() {
            let s_guard = s.lock().await;
            if s_guard.group_role(group_id) == Some(Role::Leader) {
                return idx;
            }
        }
    }
    panic!("leader was not elected in time for group {group_id}");
}

#[tokio::test]
async fn test_real_tcp_multi_node_cluster_replication() {
    let (servers, _, _dirs) = setup_3_node_cluster().await;
    let leader_idx = wait_for_leader(&servers, 1).await;
    let leader = servers[leader_idx].clone();

    {
        let mut l_guard = leader.lock().await;
        l_guard
            .propose_kv(b"cluster_key".to_vec(), b"cluster_value".to_vec())
            .await
            .unwrap();
    }

    let mut replicated = false;
    for _ in 0..60 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let mut matching_count = 0;
        for s in &servers {
            let s_guard = s.lock().await;
            if s_guard.read_local(b"cluster_key") == Some(b"cluster_value".to_vec()) {
                matching_count += 1;
            }
        }
        if matching_count == 3 {
            replicated = true;
            break;
        }
    }

    assert!(replicated);

    for s in &servers {
        s.lock().await.stop();
    }
}

#[tokio::test]
async fn test_real_disk_crash_and_cold_recovery() {
    let temp = tempdir().unwrap();
    let wal_path = temp.path().join("crash_test.log");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let config = RaftConfig {
        id: 1,
        peers: vec![1],
        learners: Vec::new(),
        witnesses: HashSet::new(),
        quorum_model: QuorumModel::Majority,
        election_tick: 5,
        heartbeat_tick: 1,
        pre_vote_enabled: false,
        check_quorum: false,
    };

    let mut peer_addrs = HashMap::new();
    peer_addrs.insert(1, addr);

    {
        let server =
            GraftServer::start_with_listener(config.clone(), &wal_path, listener, peer_addrs)
                .unwrap();

        for _ in 0..30 {
            tokio::time::sleep(Duration::from_millis(50)).await;
            if server.lock().await.role() == Role::Leader {
                break;
            }
        }

        assert_eq!(server.lock().await.role(), Role::Leader);
        server
            .lock()
            .await
            .propose_kv(b"persistent_key".to_vec(), b"survives_crash".to_vec())
            .await
            .unwrap();

        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(
            server.lock().await.read_local(b"persistent_key"),
            Some(b"survives_crash".to_vec())
        );

        // Trigger snapshot + write a WAL tail entry after snapshot to test snapshot+WAL recovery.
        server.lock().await.trigger_snapshot(1).unwrap();
        server
            .lock()
            .await
            .propose_kv(b"tail_key".to_vec(), b"tail_value".to_vec())
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;

        server.lock().await.stop();
    }

    let listener2 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr2 = listener2.local_addr().unwrap();
    let mut peer_addrs2 = HashMap::new();
    peer_addrs2.insert(1, addr2);

    {
        let recovered_server =
            GraftServer::start_with_listener(config, &wal_path, listener2, peer_addrs2).unwrap();

        // Both snapshot state and post-snapshot WAL tail must be restored immediately on boot.
        {
            let guard = recovered_server.lock().await;
            assert!(guard.term() >= 1);
            assert!(guard.commit_index() >= 2);
            assert_eq!(
                guard.read_local(b"persistent_key"),
                Some(b"survives_crash".to_vec())
            );
            assert_eq!(guard.read_local(b"tail_key"), Some(b"tail_value".to_vec()));
        }

        for _ in 0..30 {
            tokio::time::sleep(Duration::from_millis(50)).await;
            if recovered_server.lock().await.role() == Role::Leader {
                break;
            }
        }

        assert_eq!(recovered_server.lock().await.role(), Role::Leader);
        recovered_server.lock().await.stop();
    }
}

#[tokio::test]
async fn test_real_concurrent_client_workload_and_consistency() {
    let (servers, _, _dirs) = setup_3_node_cluster().await;
    let leader_idx = wait_for_leader(&servers, 1).await;
    let leader = servers[leader_idx].clone();

    let mut handles = Vec::new();
    for i in 0..10 {
        let l_clone = leader.clone();
        handles.push(tokio::spawn(async move {
            let key = format!("concurrent_k_{i}").into_bytes();
            let val = format!("concurrent_v_{i}").into_bytes();
            let mut l_guard = l_clone.lock().await;
            l_guard.propose_kv(key, val).await
        }));
    }

    for h in handles {
        let res = h.await.unwrap();
        assert!(res.is_ok());
    }

    let mut all_applied = false;
    for _ in 0..60 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let l_guard = leader.lock().await;
        let mut count = 0;
        for i in 0..10 {
            let key = format!("concurrent_k_{i}").into_bytes();
            let expected_val = format!("concurrent_v_{i}").into_bytes();
            if l_guard.read_local(&key) == Some(expected_val) {
                count += 1;
            }
        }
        if count == 10 {
            all_applied = true;
            break;
        }
    }

    assert!(all_applied);

    for s in &servers {
        s.lock().await.stop();
    }
}

#[tokio::test]
async fn test_real_gray_failure_disk_stall_leadership_transfer() {
    let (servers, _, _dirs) = setup_3_node_cluster().await;
    let old_leader_idx = wait_for_leader(&servers, 1).await;
    let old_leader_id = servers[old_leader_idx].lock().await.id;

    let degraded_signal = HealthSignal::new(old_leader_id, 300_000, 500, 10_000, 100);
    let healthy_peer_id = if old_leader_id == 1 { 2 } else { 1 };
    let healthy_signal = HealthSignal::new(healthy_peer_id, 1_000, 0, 5, 100);

    {
        let mut l_guard = servers[old_leader_idx].lock().await;
        l_guard.health_mut().record_peer_signal(&healthy_signal);
        for _ in 0..5 {
            l_guard.health_mut().record_local_sample(&degraded_signal);
        }
    }

    for _ in 0..40 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let mut l_guard = servers[old_leader_idx].lock().await;
        let _ = l_guard.process_tick().await;
    }

    let mut new_leader_elected = false;
    for _ in 0..60 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        for (idx, s) in servers.iter().enumerate() {
            if idx != old_leader_idx {
                let s_guard = s.lock().await;
                if s_guard.role() == Role::Leader {
                    new_leader_elected = true;
                    break;
                }
            }
        }
        if new_leader_elected {
            break;
        }
    }

    assert!(new_leader_elected);

    for s in &servers {
        s.lock().await.stop();
    }
}

#[tokio::test]
async fn test_real_gray_failure_live_health_gossip_transfer() {
    let (servers, _, _dirs) = setup_3_node_cluster().await;
    let old_leader_idx = wait_for_leader(&servers, 1).await;
    let old_leader_id = servers[old_leader_idx].lock().await.id;

    // Wait briefly so followers automatically gossip their healthy signals over TCP (every 5 ticks = 100ms).
    tokio::time::sleep(Duration::from_millis(300)).await;

    // Degrade only the leader locally; do NOT inject peer signals manually.
    let degraded_signal = HealthSignal::new(old_leader_id, 400_000, 500, 10_000, 100);
    {
        let mut l_guard = servers[old_leader_idx].lock().await;
        for _ in 0..6 {
            l_guard.health_mut().record_local_sample(&degraded_signal);
        }
    }

    let mut new_leader_elected = false;
    for _ in 0..80 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        for (idx, s) in servers.iter().enumerate() {
            if idx != old_leader_idx && s.lock().await.role() == Role::Leader {
                new_leader_elected = true;
                break;
            }
        }
        if new_leader_elected {
            break;
        }
    }

    assert!(
        new_leader_elected,
        "leader should have stepped down via live TCP HealthGossip"
    );

    for s in &servers {
        s.lock().await.stop();
    }
}

#[tokio::test]
async fn test_real_large_blob_replication_and_linearizable_reads() {
    let (servers, _, _dirs) = setup_3_node_cluster().await;
    let leader_idx = wait_for_leader(&servers, 1).await;
    let leader = servers[leader_idx].clone();

    // 128 KB payload exceeds the 64 KB out-of-band CAS threshold.
    let large_val = vec![0x5Au8; 128 * 1024];
    let committed_idx = GraftServer::propose_kv_committed(
        &leader,
        1,
        b"big_file_chunk".to_vec(),
        large_val.clone(),
    )
    .await
    .unwrap();
    assert!(committed_idx >= 2);

    // Linearizable read on leader via ReadIndex / lease.
    let read_back = GraftServer::read_kv_linearizable(&leader, 1, b"big_file_chunk")
        .await
        .unwrap();
    assert_eq!(read_back, Some(large_val.clone()));

    // Wait for followers to pull/apply the large blob and advance closed_timestamp.
    let mut followers_synced = false;
    for _ in 0..80 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let mut ok_count = 0;
        for (idx, s) in servers.iter().enumerate() {
            if idx != leader_idx {
                let guard = s.lock().await;
                if let Some(ts) = guard.closed_timestamp(1)
                    && ts > 0
                    && guard
                        .read_kv_follower(1, b"big_file_chunk", ts)
                        .ok()
                        .flatten()
                        == Some(large_val.clone())
                {
                    ok_count += 1;
                }
            }
        }
        if ok_count == 2 {
            followers_synced = true;
            break;
        }
    }
    assert!(
        followers_synced,
        "followers did not apply large blob + closed_timestamp read"
    );

    for s in &servers {
        s.lock().await.stop();
    }
}

#[tokio::test]
async fn test_real_multigroup_quiescence_and_dynamic_membership() {
    let (servers, mut addrs, _dirs) = setup_3_node_cluster().await;
    let leader_idx = wait_for_leader(&servers, 1).await;

    // Add group 2 across all 3 servers sharing the same SharedWal and coalesced TcpTransport.
    for s in &servers {
        let mut guard = s.lock().await;
        let cfg = RaftConfig {
            id: guard.id,
            peers: vec![1, 2, 3],
            learners: Vec::new(),
            witnesses: HashSet::new(),
            quorum_model: QuorumModel::Majority,
            election_tick: 5,
            heartbeat_tick: 1,
            pre_vote_enabled: true,
            check_quorum: true,
        };
        guard.add_group(2, cfg, 10).unwrap();
    }

    let g2_leader_idx = wait_for_leader(&servers, 2).await;
    let g2_leader = servers[g2_leader_idx].clone();
    GraftServer::propose_kv_committed(&g2_leader, 2, b"g2_key".to_vec(), b"g2_val".to_vec())
        .await
        .unwrap();

    // Verify group 2 eventually enters quiescence when idle, then wakes on a new proposal.
    let mut went_quiescent = false;
    for _ in 0..40 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        if g2_leader.lock().await.group_status(2) == Some(GroupStatus::Quiescent) {
            went_quiescent = true;
            break;
        }
    }
    assert!(went_quiescent, "idle group 2 should enter quiescence");

    GraftServer::propose_kv_committed(&g2_leader, 2, b"g2_wake".to_vec(), b"awake".to_vec())
        .await
        .unwrap();
    assert_eq!(
        g2_leader.lock().await.read_local_in_group(2, b"g2_wake"),
        Some(b"awake".to_vec())
    );

    // Dynamic membership: spin up node 4 and add it as Learner -> promote to Voter on group 1.
    let temp4 = tempdir().unwrap();
    let listener4 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr4 = listener4.local_addr().unwrap();
    addrs.insert(4, addr4);
    let cfg4 = RaftConfig {
        id: 4,
        peers: vec![1, 2, 3],
        learners: vec![4],
        witnesses: HashSet::new(),
        quorum_model: QuorumModel::Majority,
        election_tick: 5,
        heartbeat_tick: 1,
        pre_vote_enabled: true,
        check_quorum: true,
    };
    let wal4 = temp4.path().join("wal-4.log");
    let server4 = GraftServer::start_with_listener(cfg4, wal4, listener4, addrs).unwrap();

    let leader1 = servers[leader_idx].clone();
    GraftServer::propose_conf_change(
        &leader1,
        1,
        ConfChange {
            kind: ConfChangeKind::AddLearner,
            node_id: 4,
        },
        Some(addr4),
    )
    .await
    .unwrap();

    GraftServer::propose_conf_change(
        &leader1,
        1,
        ConfChange {
            kind: ConfChangeKind::PromoteVoter,
            node_id: 4,
        },
        None,
    )
    .await
    .unwrap();

    GraftServer::propose_kv_committed(
        &leader1,
        1,
        b"after_join".to_vec(),
        b"replicated_to_4".to_vec(),
    )
    .await
    .unwrap();

    let mut node4_caught_up = false;
    for _ in 0..80 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let g4 = server4.lock().await;
        if g4.read_local(b"after_join") == Some(b"replicated_to_4".to_vec())
            && g4.group_peers(1).map(|p| p.contains(&4)).unwrap_or(false)
        {
            node4_caught_up = true;
            break;
        }
    }
    assert!(
        node4_caught_up,
        "node 4 did not receive replicated state after promotion"
    );

    server4.lock().await.stop();
    for s in &servers {
        s.lock().await.stop();
    }
}
