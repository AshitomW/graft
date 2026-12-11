use graft_core::{
    ConfChange, ConfChangeKind, LogEntry, Message, MessagePayload, QuorumModel, RaftConfig,
    RaftEngine, RaftLog, Role, SnapshotMeta,
};
use std::collections::{HashMap, HashSet};

fn base_config(id: u64, peers: Vec<u64>) -> RaftConfig {
    RaftConfig {
        id,
        peers,
        learners: Vec::new(),
        witnesses: HashSet::new(),
        quorum_model: QuorumModel::Majority,
        election_tick: 10,
        heartbeat_tick: 2,
        pre_vote_enabled: true,
        check_quorum: true,
    }
}

fn deliver_all(cluster: &mut HashMap<u64, RaftEngine>) -> usize {
    let mut total = 0;
    for _ in 0..40 {
        let mut msgs = Vec::new();
        for node in cluster.values_mut() {
            msgs.extend(node.take_outbox());
        }
        if msgs.is_empty() {
            break;
        }
        total += msgs.len();
        for m in msgs {
            if let Some(target) = cluster.get_mut(&m.to) {
                target.step(m);
            }
        }
    }
    total
}

#[test]
fn test_append_entries_match_index_and_no_regression() {
    let mut follower = RaftEngine::new(base_config(2, vec![1, 2, 3]));
    follower.step(Message {
        from: 1,
        to: 2,
        term: 1,
        payload: MessagePayload::AppendEntriesRequest {
            prev_log_index: 0,
            prev_log_term: 0,
            entries: vec![
                LogEntry::new_noop(1, 1),
                LogEntry::new_normal(1, 2, b"a".to_vec()),
                LogEntry::new_normal(1, 3, b"b".to_vec()),
            ],
            leader_commit: 3,
        },
    });
    let _ = follower.take_outbox();
    assert_eq!(follower.log.last_index(), 3);

    // A stale/heartbeat-style AppendEntries covering only index 1 must report match_index=1, NOT 3.
    follower.step(Message {
        from: 1,
        to: 2,
        term: 1,
        payload: MessagePayload::AppendEntriesRequest {
            prev_log_index: 1,
            prev_log_term: 1,
            entries: Vec::new(),
            leader_commit: 1,
        },
    });
    let out = follower.take_outbox();
    assert_eq!(out.len(), 1);
    match &out[0].payload {
        MessagePayload::AppendEntriesResponse {
            success,
            match_index,
            ..
        } => {
            assert!(*success);
            assert_eq!(*match_index, 1);
        }
        other => panic!("unexpected message: {other:?}"),
    }

    // Out-of-order response on leader must not regress match_index.
    let mut leader = RaftEngine::new(base_config(1, vec![1, 2, 3]));
    for _ in 0..25 {
        leader.tick();
    }
    leader.role = Role::Leader;
    leader.current_term = 1;
    leader.match_index.insert(2, 5);
    leader.next_index.insert(2, 6);
    leader.step(Message {
        from: 2,
        to: 1,
        term: 1,
        payload: MessagePayload::AppendEntriesResponse {
            success: true,
            match_index: 2,
            conflict_term: None,
            conflict_index: None,
        },
    });
    assert_eq!(leader.match_index.get(&2), Some(&5));
    assert_eq!(leader.next_index.get(&2), Some(&6));
}

#[test]
fn test_fast_log_backup_via_conflict_hints() {
    let mut leader = RaftEngine::new(base_config(1, vec![1, 2, 3]));
    for _ in 0..25 {
        leader.tick();
    }
    // Force leader election in a 2-node-ack setup.
    leader.step(Message {
        from: 2,
        to: 1,
        term: 1,
        payload: MessagePayload::PreVoteResponse { vote_granted: true },
    });
    leader.step(Message {
        from: 2,
        to: 1,
        term: 1,
        payload: MessagePayload::VoteResponse { vote_granted: true },
    });
    assert_eq!(leader.role, Role::Leader);
    let _ = leader.take_outbox();

    // Leader appends 5 entries in term 1 (indices 2..=6).
    for i in 0..5 {
        leader.propose(format!("v-{i}").into_bytes()).unwrap();
    }
    let _ = leader.take_outbox();

    // Diverged follower 3 has 50 stale entries from term 1? Wait: make follower 3 have term 99 at indices 1..=50?
    // Better: leader has term 2 (after election), follower has 50 conflicting entries in term 1 at indices 1..=50.
    // Let's construct follower with 50 entries in term 1, while leader is in term 2 with 1 noop at index 1 (term 2).
    let mut leader2 = RaftEngine::new(base_config(1, vec![1, 2, 3]));
    leader2.role = Role::Leader;
    leader2.current_term = 2;
    let _ = leader2.log.append(vec![LogEntry::new_noop(2, 1)]);
    leader2.next_index.insert(3, 2);
    leader2.match_index.insert(3, 0);

    let mut follower = RaftEngine::new(base_config(3, vec![1, 2, 3]));
    follower.current_term = 1;
    let stale: Vec<LogEntry> = (1..=50)
        .map(|i| LogEntry::new_normal(1, i, b"stale".to_vec()))
        .collect();
    follower.log.append(stale).unwrap();

    // Also add 50 entries to leader in term 2 (indices 2..=51) and set next_index[3] = 52.
    for i in 2..=51 {
        let _ = leader2
            .log
            .append(vec![LogEntry::new_normal(2, i, b"fresh".to_vec())]);
    }
    leader2.next_index.insert(3, 52);

    // Trigger one AppendEntries from leader2 -> follower (prev_log_index=51, follower only has 50 -> conflict_index=51).
    // Then prev_log_index=50 (term 1 != term 2 -> conflict_term=1, conflict_index=1).
    // That takes at most 3 RTTs instead of 51!
    let mut rtts = 0;
    let mut cluster = HashMap::new();
    cluster.insert(1, leader2);
    cluster.insert(3, follower);
    cluster
        .get_mut(&1)
        .unwrap()
        .propose(b"trigger".to_vec())
        .unwrap();

    for _ in 0..10 {
        rtts += 1;
        let mut msgs = Vec::new();
        for node in cluster.values_mut() {
            msgs.extend(node.take_outbox());
        }
        if msgs.is_empty() {
            break;
        }
        for m in msgs {
            if let Some(t) = cluster.get_mut(&m.to) {
                t.step(m);
            }
        }
        if cluster
            .get(&1)
            .unwrap()
            .match_index
            .get(&3)
            .copied()
            .unwrap_or(0)
            >= 52
        {
            break;
        }
    }

    assert!(
        rtts <= 6,
        "expected fast backup in <=6 message hops (3 RTTs), took {rtts}"
    );
    assert_eq!(cluster.get(&3).unwrap().log.last_index(), 52);
    assert_eq!(cluster.get(&3).unwrap().log.term_at(1), Some(2));
}

#[test]
fn test_log_compaction_and_install_snapshot() {
    let mut cluster = HashMap::new();
    for id in 1..=3 {
        cluster.insert(id, RaftEngine::new(base_config(id, vec![1, 2, 3])));
    }
    for _ in 0..25 {
        cluster.get_mut(&1).unwrap().tick();
    }
    deliver_all(&mut cluster);
    assert_eq!(cluster.get(&1).unwrap().role, Role::Leader);

    for i in 1..=10 {
        cluster
            .get_mut(&1)
            .unwrap()
            .propose(format!("item-{i}").into_bytes())
            .unwrap();
    }
    deliver_all(&mut cluster);

    // Compact leader's log at index 8.
    let leader = cluster.get_mut(&1).unwrap();
    let meta = SnapshotMeta {
        last_included_index: 8,
        last_included_term: leader.log.term_at(8).unwrap(),
        voters: vec![1, 2, 3],
        learners: Vec::new(),
        witnesses: Vec::new(),
    };
    leader.set_snapshot(meta.clone(), b"snap-state-at-8".to_vec());
    assert_eq!(leader.log.snapshot_index(), 8);
    assert!(leader.log.entry_at(7).is_none());
    assert_eq!(leader.log.last_index(), 11);

    // Bring up a brand-new lagging node 3 (wiping its state) and let leader sync it via InstallSnapshot.
    cluster.insert(3, RaftEngine::new(base_config(3, vec![1, 2, 3])));
    cluster.get_mut(&1).unwrap().next_index.insert(3, 1);
    cluster.get_mut(&1).unwrap().match_index.insert(3, 0);
    cluster
        .get_mut(&1)
        .unwrap()
        .propose(b"item-11".to_vec())
        .unwrap();

    deliver_all(&mut cluster);

    let ready3 = cluster.get_mut(&3).unwrap().take_ready();
    assert_eq!(
        ready3
            .snapshot_to_apply
            .as_ref()
            .map(|(m, d)| (m.last_included_index, d.clone())),
        Some((8, b"snap-state-at-8".to_vec()))
    );
    assert_eq!(cluster.get(&3).unwrap().log.snapshot_index(), 8);
    assert_eq!(cluster.get(&3).unwrap().commit_index, 12);
    assert_eq!(cluster.get(&3).unwrap().log.last_index(), 12);
}

#[test]
fn test_dynamic_conf_change_and_leader_self_removal() {
    let mut cluster = HashMap::new();
    for id in 1..=3 {
        cluster.insert(id, RaftEngine::new(base_config(id, vec![1, 2, 3])));
    }
    for _ in 0..25 {
        cluster.get_mut(&1).unwrap().tick();
    }
    deliver_all(&mut cluster);
    assert_eq!(cluster.get(&1).unwrap().role, Role::Leader);

    // Add node 4 as learner.
    cluster.insert(
        4,
        RaftEngine::new(RaftConfig {
            id: 4,
            peers: vec![1, 2, 3],
            learners: vec![4],
            witnesses: HashSet::new(),
            quorum_model: QuorumModel::Majority,
            election_tick: 10,
            heartbeat_tick: 2,
            pre_vote_enabled: true,
            check_quorum: true,
        }),
    );

    let c1 = cluster
        .get_mut(&1)
        .unwrap()
        .propose_conf_change(ConfChange {
            kind: ConfChangeKind::AddLearner,
            node_id: 4,
        })
        .unwrap();
    // Concurrent uncommitted conf change must be rejected.
    assert!(
        cluster
            .get_mut(&1)
            .unwrap()
            .propose_conf_change(ConfChange {
                kind: ConfChangeKind::PromoteVoter,
                node_id: 4,
            })
            .is_err()
    );

    deliver_all(&mut cluster);
    assert!(cluster.get(&1).unwrap().commit_index >= c1);
    assert!(cluster.get(&1).unwrap().config.learners.contains(&4));

    // Promote node 4 to voter.
    cluster
        .get_mut(&1)
        .unwrap()
        .propose_conf_change(ConfChange {
            kind: ConfChangeKind::PromoteVoter,
            node_id: 4,
        })
        .unwrap();
    deliver_all(&mut cluster);
    assert!(cluster.get(&1).unwrap().config.peers.contains(&4));
    assert!(!cluster.get(&1).unwrap().config.learners.contains(&4));
    assert_eq!(
        cluster.get(&4).unwrap().commit_index,
        cluster.get(&1).unwrap().commit_index
    );

    // Leader removes itself; it must step down once committed.
    cluster
        .get_mut(&1)
        .unwrap()
        .propose_conf_change(ConfChange {
            kind: ConfChangeKind::RemoveNode,
            node_id: 1,
        })
        .unwrap();
    deliver_all(&mut cluster);
    assert_eq!(cluster.get(&1).unwrap().role, Role::Follower);
    assert!(!cluster.get(&2).unwrap().config.peers.contains(&1));
}

#[test]
fn test_ready_batching_and_read_index_context() {
    let mut cluster = HashMap::new();
    for id in 1..=3 {
        cluster.insert(id, RaftEngine::new(base_config(id, vec![1, 2, 3])));
    }
    for _ in 0..25 {
        cluster.get_mut(&1).unwrap().tick();
    }
    deliver_all(&mut cluster);

    let leader = cluster.get_mut(&1).unwrap();
    leader.closed_timestamp = 4200;
    let r_idx = leader.request_read_index(999).unwrap();
    assert_eq!(r_idx, 1);

    deliver_all(&mut cluster);

    let ready = cluster.get_mut(&1).unwrap().take_ready();
    let acks_for_999: Vec<u64> = ready
        .read_acks
        .iter()
        .filter(|(ctx, _)| *ctx == 999)
        .map(|(_, from)| *from)
        .collect();
    assert!(acks_for_999.contains(&1));
    assert!(acks_for_999.contains(&2));
    assert!(acks_for_999.contains(&3));
    assert_eq!(cluster.get(&2).unwrap().peer_closed_timestamp, 4200);

    // Verify RaftLog snapshot helpers directly.
    let mut log = RaftLog::new();
    log.append(vec![
        LogEntry::new_normal(1, 1, b"x".to_vec()),
        LogEntry::new_normal(2, 2, b"y".to_vec()),
    ])
    .unwrap();
    assert_eq!(log.first_index_of_term(2), Some(2));
    log.compact_to(1).unwrap();
    assert_eq!(log.snapshot_index(), 1);
    assert_eq!(log.snapshot_term(), 1);
    assert_eq!(log.term_at(1), Some(1));
    assert_eq!(log.entry_at(2).unwrap().data, b"y");
}

#[test]
fn test_parallel_append_commit_gating() {
    let mut cluster = HashMap::new();
    for id in 1..=3 {
        cluster.insert(id, RaftEngine::new(base_config(id, vec![1, 2, 3])));
    }
    for _ in 0..25 {
        cluster.get_mut(&1).unwrap().tick();
    }
    deliver_all(&mut cluster);
    assert_eq!(cluster.get(&1).unwrap().role, Role::Leader);
    assert_eq!(cluster.get(&1).unwrap().commit_index, 1);

    // Enable parallel append on the leader (sync durable_log_index to index 1).
    let leader = cluster.get_mut(&1).unwrap();
    let r = leader.take_ready();
    assert!(!r.entries.is_empty() || leader.commit_index == 1);
    leader.set_parallel_append(true);

    // Propose index 2; outbound AppendEntries goes immediately to follower 2 before leader persists.
    let idx = cluster
        .get_mut(&1)
        .unwrap()
        .propose(b"pa-entry".to_vec())
        .unwrap();
    assert_eq!(idx, 2);
    let msgs_from_leader = cluster.get_mut(&1).unwrap().take_outbox();
    let msg_to_2 = msgs_from_leader
        .into_iter()
        .find(|m| m.to == 2)
        .expect("append to follower 2");
    cluster.get_mut(&2).unwrap().step(msg_to_2);
    let acks_from_2 = cluster.get_mut(&2).unwrap().take_outbox();
    for ack in acks_from_2 {
        cluster.get_mut(&1).unwrap().step(ack);
    }

    // Even with follower 2 acked, leader cannot commit index 2 before on_persisted(2).
    assert_eq!(cluster.get(&1).unwrap().commit_index, 1);

    // Completing local WAL flush advances match_index[1] and immediately commits index 2.
    cluster.get_mut(&1).unwrap().on_persisted(2);
    assert_eq!(cluster.get(&1).unwrap().commit_index, 2);

    // Single-voter cluster with parallel_append also waits for on_persisted before commit.
    let mut single = RaftEngine::new(base_config(1, vec![1]));
    for _ in 0..25 {
        single.tick();
    }
    assert_eq!(single.role, Role::Leader);
    let _ = single.take_ready();
    single.set_parallel_append(true);
    let s_idx = single.propose(b"single-pa".to_vec()).unwrap();
    assert_eq!(single.commit_index, s_idx - 1);
    single.on_persisted(s_idx);
    assert_eq!(single.commit_index, s_idx);
}
