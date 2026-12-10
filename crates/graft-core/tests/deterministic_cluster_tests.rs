use graft_core::{
    EntryType, HardState, Index, LogEntry, Message, QuorumModel, RaftConfig, RaftEngine, Role,
    SnapshotMeta, Term,
};
use graft_sim::DeterministicRunner;
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::Duration;

#[test]
fn test_deterministic_chaos_cluster_election() {
    let seed = 987654321;
    let node_ids = vec![1, 2, 3];
    let mut runner = DeterministicRunner::<Message>::new(seed, &node_ids);

    runner
        .network
        .set_latency(Duration::from_millis(1), Duration::from_millis(10));
    runner.network.set_drop_rate(0.05);

    let mut nodes: HashMap<u64, RaftEngine> = HashMap::new();
    for &id in &node_ids {
        let config = RaftConfig {
            id,
            peers: node_ids.clone(),
            learners: Vec::new(),
            witnesses: HashSet::new(),
            quorum_model: QuorumModel::Majority,
            election_tick: 10,
            heartbeat_tick: 2,
            pre_vote_enabled: true,
            check_quorum: true,
        };
        nodes.insert(id, RaftEngine::new(config));
    }

    for _ in 0..500 {
        for node in nodes.values_mut() {
            node.tick();
            let now = runner.clock.now();
            for msg in node.take_outbox() {
                runner.network.send(msg.from, msg.to, msg, now);
            }
        }

        let ready = runner.step(Duration::from_millis(5));
        for sim_msg in ready {
            if let Some(target) = nodes.get_mut(&sim_msg.destination) {
                target.step(sim_msg.payload);
            }
        }
    }

    let leaders: Vec<u64> = nodes
        .iter()
        .filter(|(_, n)| n.role == Role::Leader)
        .map(|(&id, _)| id)
        .collect();

    assert!(leaders.len() <= 1);
    assert!(!leaders.is_empty());
}

fn make_config(id: u64, peers: &[u64]) -> RaftConfig {
    RaftConfig {
        id,
        peers: peers.to_vec(),
        learners: Vec::new(),
        witnesses: HashSet::new(),
        quorum_model: QuorumModel::Majority,
        election_tick: 8,
        heartbeat_tick: 2,
        pre_vote_enabled: true,
        check_quorum: true,
    }
}

fn persist_ready_to_sim_disk(
    disk: &mut graft_sim::SimDisk,
    ready: &graft_core::Ready,
    entries_store: &mut BTreeMap<Index, LogEntry>,
) {
    if let Some(hs) = ready.hard_state {
        disk.write(b"hs".to_vec(), serde_json::to_vec(&hs).unwrap());
    }
    if let Some(trunc_idx) = ready.truncated_after {
        entries_store.retain(|&idx, _| idx <= trunc_idx);
        disk.write(
            b"entries".to_vec(),
            serde_json::to_vec(&entries_store.values().cloned().collect::<Vec<_>>()).unwrap(),
        );
    }
    if !ready.entries.is_empty() {
        for e in &ready.entries {
            entries_store.insert(e.index, e.clone());
        }
        disk.write(
            b"entries".to_vec(),
            serde_json::to_vec(&entries_store.values().cloned().collect::<Vec<_>>()).unwrap(),
        );
    }
    if let Some((ref meta, ref data)) = ready.snapshot_to_apply {
        entries_store.retain(|&idx, _| idx > meta.last_included_index);
        disk.write(b"snap".to_vec(), serde_json::to_vec(&(meta, data)).unwrap());
        disk.write(
            b"entries".to_vec(),
            serde_json::to_vec(&entries_store.values().cloned().collect::<Vec<_>>()).unwrap(),
        );
    }
    disk.sync().unwrap();
}

#[test]
fn test_multi_seed_chaos_crash_restart_and_invariants() {
    for seed in [101u64, 202, 303, 404, 505, 606] {
        let mut rng = ChaCha8Rng::seed_from_u64(seed);
        let node_ids = vec![1u64, 2, 3, 4, 5];
        let mut runner = DeterministicRunner::<Message>::new(seed, &node_ids);
        runner
            .network
            .set_latency(Duration::from_millis(1), Duration::from_millis(12));
        runner.network.set_drop_rate(0.08);

        let mut nodes: BTreeMap<u64, RaftEngine> = BTreeMap::new();
        let mut disk_logs: BTreeMap<u64, BTreeMap<Index, LogEntry>> = BTreeMap::new();
        let mut state_machines: BTreeMap<u64, BTreeMap<Index, Vec<u8>>> = BTreeMap::new();
        let mut crashed: HashSet<u64> = HashSet::new();
        let mut committed_oracle: BTreeMap<Index, (Term, Vec<u8>)> = BTreeMap::new();
        let mut leaders_per_term: HashMap<Term, HashSet<u64>> = HashMap::new();
        let mut next_prop = 1u64;

        for &id in &node_ids {
            nodes.insert(
                id,
                RaftEngine::with_seed(make_config(id, &node_ids), seed ^ id),
            );
            disk_logs.insert(id, BTreeMap::new());
            state_machines.insert(id, BTreeMap::new());
        }

        for step_idx in 0..800 {
            // Fault injection: occasional partition, crash, or restart.
            if step_idx == 150 {
                for &a in &[1u64, 2] {
                    for &b in &[3u64, 4, 5] {
                        runner.network.set_partition(a, b, true);
                        runner.network.set_partition(b, a, true);
                    }
                }
            } else if step_idx == 260 {
                for &a in &node_ids {
                    for &b in &node_ids {
                        runner.network.set_partition(a, b, false);
                    }
                }
            } else if step_idx == 350 || step_idx == 550 {
                let victim = node_ids[rng.gen_range(0..node_ids.len())];
                if !crashed.contains(&victim) {
                    crashed.insert(victim);
                    runner.disks.get_mut(&victim).unwrap().crash_and_restart();
                }
            } else if (step_idx == 420 || step_idx == 620) && !crashed.is_empty() {
                let recover_id = *crashed.iter().next().unwrap();
                crashed.remove(&recover_id);

                let disk = runner.disks.get(&recover_id).unwrap();
                let hs: HardState = disk
                    .read_persisted(b"hs")
                    .and_then(|b| serde_json::from_slice(&b).ok())
                    .unwrap_or_default();
                let snap: Option<(SnapshotMeta, Vec<u8>)> = disk
                    .read_persisted(b"snap")
                    .and_then(|b| serde_json::from_slice(&b).ok());
                let entries: Vec<LogEntry> = disk
                    .read_persisted(b"entries")
                    .and_then(|b| serde_json::from_slice(&b).ok())
                    .unwrap_or_default();

                let mut recovered_sm = BTreeMap::new();
                if let Some((ref meta, ref data)) = snap {
                    if let Ok(map) = serde_json::from_slice::<BTreeMap<Index, Vec<u8>>>(data) {
                        recovered_sm = map;
                    }
                    let _ = meta;
                }
                let mut engine = RaftEngine::from_persisted(
                    make_config(recover_id, &node_ids),
                    hs,
                    snap,
                    entries,
                );
                for entry in engine.drain_committed_entries() {
                    if entry.entry_type == EntryType::Normal {
                        recovered_sm.insert(entry.index, entry.data);
                    }
                }
                state_machines.insert(recover_id, recovered_sm);
                nodes.insert(recover_id, engine);
            }

            // Tick alive nodes and submit proposals on current leader.
            for &id in &node_ids {
                if crashed.contains(&id) {
                    continue;
                }
                let node = nodes.get_mut(&id).unwrap();
                node.tick();

                if node.role == Role::Leader {
                    leaders_per_term
                        .entry(node.current_term)
                        .or_default()
                        .insert(id);
                    if step_idx % 5 == 0 && step_idx < 700 {
                        let cmd = format!("cmd-{next_prop}").into_bytes();
                        next_prop += 1;
                        let _ = node.propose(cmd);
                    }
                }

                let ready = node.take_ready();
                let disk = runner.disks.get_mut(&id).unwrap();
                let dlog = disk_logs.get_mut(&id).unwrap();
                persist_ready_to_sim_disk(disk, &ready, dlog);

                if let Some((meta, data)) = ready.snapshot_to_apply {
                    let restored: BTreeMap<Index, Vec<u8>> = serde_json::from_slice(&data).unwrap();
                    state_machines.insert(id, restored);
                    let _ = meta;
                }

                let sm = state_machines.get_mut(&id).unwrap();
                for entry in ready.committed_entries {
                    if entry.entry_type == EntryType::Normal {
                        if let Some((prev_term, prev_data)) = committed_oracle.get(&entry.index) {
                            assert_eq!(
                                *prev_term, entry.term,
                                "seed {seed}: term mismatch at {}",
                                entry.index
                            );
                            assert_eq!(
                                *prev_data, entry.data,
                                "seed {seed}: data mismatch at {}",
                                entry.index
                            );
                        } else {
                            committed_oracle.insert(entry.index, (entry.term, entry.data.clone()));
                        }
                        sm.insert(entry.index, entry.data);
                    }
                }

                // Periodic compaction when a node has >= 15 entries.
                if node.commit_index > node.log.snapshot_index() + 15 {
                    let compact_idx = node.commit_index - 5;
                    if let Some(term) = node.log.term_at(compact_idx) {
                        let meta = SnapshotMeta {
                            last_included_index: compact_idx,
                            last_included_term: term,
                            voters: node.config.peers.clone(),
                            learners: Vec::new(),
                            witnesses: Vec::new(),
                        };
                        let snap_bytes = serde_json::to_vec(sm).unwrap();
                        node.set_snapshot(meta.clone(), snap_bytes.clone());
                        dlog.retain(|&idx, _| idx > compact_idx);
                        disk.write(
                            b"snap".to_vec(),
                            serde_json::to_vec(&(meta, snap_bytes)).unwrap(),
                        );
                        disk.write(
                            b"entries".to_vec(),
                            serde_json::to_vec(&dlog.values().cloned().collect::<Vec<_>>())
                                .unwrap(),
                        );
                        disk.sync().unwrap();
                    }
                }

                let now = runner.clock.now();
                for msg in ready.messages {
                    if !crashed.contains(&msg.to) {
                        runner.network.send(msg.from, msg.to, msg, now);
                    }
                }
            }

            let delivered = runner.step(Duration::from_millis(5));
            for sim_msg in delivered {
                if !crashed.contains(&sim_msg.destination)
                    && let Some(target) = nodes.get_mut(&sim_msg.destination)
                {
                    target.step(sim_msg.payload);
                }
            }
        }

        // Heal network and recover all crashed nodes to verify cluster convergence.
        for &a in &node_ids {
            for &b in &node_ids {
                runner.network.set_partition(a, b, false);
            }
        }
        runner.network.set_drop_rate(0.0);
        for recover_id in crashed.drain() {
            let disk = runner.disks.get(&recover_id).unwrap();
            let hs: HardState = disk
                .read_persisted(b"hs")
                .and_then(|b| serde_json::from_slice(&b).ok())
                .unwrap_or_default();
            let snap: Option<(SnapshotMeta, Vec<u8>)> = disk
                .read_persisted(b"snap")
                .and_then(|b| serde_json::from_slice(&b).ok());
            let entries: Vec<LogEntry> = disk
                .read_persisted(b"entries")
                .and_then(|b| serde_json::from_slice(&b).ok())
                .unwrap_or_default();
            let mut sm = BTreeMap::new();
            if let Some((_, ref data)) = snap
                && let Ok(m) = serde_json::from_slice::<BTreeMap<Index, Vec<u8>>>(data)
            {
                sm = m;
            }
            let mut engine =
                RaftEngine::from_persisted(make_config(recover_id, &node_ids), hs, snap, entries);
            for e in engine.drain_committed_entries() {
                if e.entry_type == EntryType::Normal {
                    sm.insert(e.index, e.data);
                }
            }
            state_machines.insert(recover_id, sm);
            nodes.insert(recover_id, engine);
        }

        for _ in 0..150 {
            for &id in &node_ids {
                let node = nodes.get_mut(&id).unwrap();
                node.tick();
                if node.role == Role::Leader {
                    leaders_per_term
                        .entry(node.current_term)
                        .or_default()
                        .insert(id);
                }
                let ready = node.take_ready();
                if let Some((_, data)) = ready.snapshot_to_apply {
                    let restored: BTreeMap<Index, Vec<u8>> = serde_json::from_slice(&data).unwrap();
                    state_machines.insert(id, restored);
                }
                let sm = state_machines.get_mut(&id).unwrap();
                for entry in ready.committed_entries {
                    if entry.entry_type == EntryType::Normal {
                        if let Some((t, d)) = committed_oracle.get(&entry.index) {
                            assert_eq!(*t, entry.term);
                            assert_eq!(*d, entry.data);
                        } else {
                            committed_oracle.insert(entry.index, (entry.term, entry.data.clone()));
                        }
                        sm.insert(entry.index, entry.data);
                    }
                }
                let now = runner.clock.now();
                for msg in ready.messages {
                    runner.network.send(msg.from, msg.to, msg, now);
                }
            }
            for sim_msg in runner.step(Duration::from_millis(5)) {
                if let Some(target) = nodes.get_mut(&sim_msg.destination) {
                    target.step(sim_msg.payload);
                }
            }
        }

        // Invariant 1: Election safety — at most 1 leader per term.
        for (term, leaders) in &leaders_per_term {
            assert!(
                leaders.len() <= 1,
                "seed {seed}: multiple leaders {leaders:?} elected in term {term}"
            );
        }

        // Invariant 2: At least one proposal committed and replicated across all 5 nodes.
        assert!(
            !committed_oracle.is_empty(),
            "seed {seed}: no entries committed"
        );
        let max_committed = nodes.values().map(|n| n.commit_index).max().unwrap();
        for (&id, n) in &nodes {
            assert_eq!(
                n.commit_index, max_committed,
                "seed {seed}: node {id} commit_index {} != {max_committed}",
                n.commit_index
            );
            // Invariant 3: State machine safety — identical applied state across all nodes.
            assert_eq!(
                state_machines.get(&id).unwrap(),
                state_machines.get(&1).unwrap(),
                "seed {seed}: state machine divergence on node {id}"
            );
        }
    }
}
