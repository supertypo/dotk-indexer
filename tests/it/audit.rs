use std::collections::VecDeque;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::common::sim::{SimKaspad, TxQueue, mine_after_query};
use crate::common::*;
use dotk_core::registry::{KEY_MAX, KEY_MIN};
use dotk_core::state::GapState;
use dotk_indexer::audit::{Outcome, run_once, run_pass};
use dotk_indexer::chain::Kaspad;
use dotk_indexer::convert::hex32;
use dotk_indexer::model::{DeedRow, RowKind};
use kaspa_addresses::Prefix;

/// An owner who re-transfers a name faster than the pipeline follows keeps its key failing on
/// every attempt. The journal shows the key in flux, so it is withheld and no verdict fails.
#[tokio::test]
async fn a_name_in_flux_is_withheld_and_fails_no_verdict() {
    let mut args = fast_args();
    args.selftest_probe_chunk = 1;
    let (h, mut w) = standard_boot("flux_withheld", args).await;
    let alice = dotk_core::key_of("alice");
    let (s, a) = w.register("alice", &OWNER_A);
    h.sim.add_block(vec![s, a]);
    h.wait_until("alice", || async { h.deed_row(&alice).await.is_some() }).await;
    assert!(h.selftest_now().await.proven);

    // Twelve distinct owners, so any lag of the table behind the chain moves the deed address.
    let queue: Vec<_> = (1..=12).map(|seed| w.transfer("alice", &curve_owner(seed))).collect();
    let queue = Arc::new(Mutex::new(VecDeque::from(queue)));
    h.sim.reset_utxo_calls();
    churn(&h.sim, queue.clone(), 1);
    let report = h.selftest_now().await;
    assert!(report.proven && report.repaired.demoted == 0, "{report:?}");
    assert!(report.owner_unknown.iter().any(|[k, _]| *k == hex32(&alice)), "withheld: {report:?}");
    assert!(h.app.verdict.withheld().await.withholds_key(&alice));
    assert_ne!(h.app.verdict.followup_due_ms.load(Ordering::Relaxed), 0, "a pass is owed to prove the healed key");

    let mined = 12 - std::mem::take(&mut *queue.lock().unwrap()).len();
    h.wait_until("every transfer applied", || async { h.history(&alice).await.len() == 2 + mined }).await;
    let report = h.selftest_now().await;
    assert!(report.proven && report.owner_unknown.is_empty(), "{report:?}");
    assert_eq!(h.app.verdict.followup_due_ms.load(Ordering::Relaxed), 0, "the clean pass settles the debt");
    h.stop().await;
}

/// Mines one queued transfer after each chain call, so the chain moves under the pass.
fn churn(sim: &Arc<SimKaspad>, queue: TxQueue, call: usize) {
    sim.after_utxo_calls(call, {
        let sim = sim.clone();
        move || async move {
            let next = queue.lock().unwrap().pop_front();
            if let Some(tx) = next {
                sim.add_block(vec![tx]);
                churn(&sim, queue, call + 1);
            }
        }
    });
}

/// A different name moves during each attempt, so no attempt is clean on its own and the
/// confirmed set is empty. The pass proves, and it still publishes with the last fresh key
/// withheld, because a proof that waited for a quiet probe would go stale on a busy registry.
#[tokio::test]
async fn a_fresh_transfer_on_every_attempt_still_publishes() {
    let mut args = fast_args();
    args.selftest_probe_chunk = 1;
    args.selftest_confirm_delay = Duration::from_millis(200);
    let (h, mut w) = standard_boot("fresh_every_attempt", args).await;
    let names = ["alice", "bob", "carol"];
    let keys: Vec<[u8; 32]> = names.iter().map(|n| dotk_core::key_of(n)).collect();
    for name in names {
        let (s, a) = w.register(name, &OWNER_A);
        h.sim.add_block(vec![s, a]);
    }
    h.wait_until("every name", || async { h.deed_row(&keys[2]).await.is_some() && h.history(&keys[0]).await.len() == 2 }).await;
    assert!(h.selftest_now().await.proven);

    // The lowest gap is probed first in every attempt, and a hook on it moves the next name.
    let lowest = gap_address(&h, KEY_MIN, *keys.iter().min().unwrap());
    let queue: Vec<_> = names.iter().map(|n| w.transfer(n, &OWNER_B)).collect();
    let queue = Arc::new(Mutex::new(VecDeque::from(queue)));
    mine_after_query(&h.sim, queue.clone(), lowest.clone());
    let report = h.selftest_now().await;
    h.sim.clear_hooks();
    assert!(report.proven && report.published, "{report:?}");
    let fresh: Vec<[u8; 32]> =
        keys[1..].iter().copied().filter(|k| report.owner_unknown.iter().any(|[r, _]| *r == hex32(k))).collect();
    assert_eq!(fresh.len(), 1, "the last attempt's fresh key is withheld: {report:?}");
    assert!(h.app.verdict.withheld().await.withholds_key(&fresh[0]));
    assert_ne!(h.app.verdict.followup_due_ms.load(Ordering::Relaxed), 0);

    let moved = 3 - std::mem::take(&mut *queue.lock().unwrap()).len();
    h.wait_until("every transfer applied", || async {
        let mut n = 0;
        for k in &keys {
            n += h.history(k).await.len().saturating_sub(2);
        }
        n == moved
    })
    .await;
    let report = h.selftest_now().await;
    assert!(report.proven && report.published && report.owner_unknown.is_empty(), "{report:?}");
    h.stop().await;
}

/// A split lands in the gap above alice during every attempt, so that gap fails each time. The
/// journal shows it rewritten, so the pass proves and publishes, and the next quiet pass is clean.
#[tokio::test]
async fn a_gap_in_flux_still_publishes_the_proof() {
    let mut args = fast_args();
    args.selftest_probe_chunk = 1;
    let (h, mut w) = standard_boot("flux_gap", args).await;
    let alice = dotk_core::key_of("alice");
    let (s, a) = w.register("alice", &OWNER_A);
    h.sim.add_block(vec![s, a]);
    h.wait_until("alice", || async { h.deed_row(&alice).await.is_some() }).await;
    assert!(h.selftest_now().await.proven);

    // Each split lands below the last, so the gap that starts at alice is the one rewritten.
    let mut above = KEY_MAX;
    let mut splits = VecDeque::new();
    for i in 0..3 {
        let name = name_inside(&alice, &above, &format!("split-{i}"));
        above = dotk_core::key_of(&name);
        splits.push_back(w.split(&name, &OWNER_B));
    }
    // The lowest gap keeps its address across the pass, and every attempt probes it first.
    let lowest = gap_address(&h, KEY_MIN, alice);
    let splits = Arc::new(Mutex::new(splits));
    mine_after_query(&h.sim, splits.clone(), lowest);
    let report = h.selftest_now().await;
    assert!(report.proven && report.published, "{report:?}");
    assert!(report.blind_spots.iter().any(|[lo, _]| *lo == hex32(&alice)), "the gap is reported in flux: {report:?}");
    assert_eq!(report.repaired.dropped + report.repaired.demoted + report.repaired.bridged, 0, "{report:?}");

    let mined = 3 - std::mem::take(&mut *splits.lock().unwrap()).len();
    let deeds = || async {
        let mut conn = h.app.backends.db.acquire().await.unwrap();
        dotk_indexer::db::all_deeds(&mut conn).await.unwrap().len()
    };
    h.wait_until("every split applied", || async { deeds().await == 1 + mined }).await;
    let report = h.selftest_now().await;
    assert!(report.proven && report.published && report.blind_spots.is_empty(), "{report:?}");
    h.stop().await;
}

/// The table misses two registrations. A split that lands beside the hole during the last
/// attempt rewrites the failing gap, but the key it discovers shows the hole, so no proof goes
/// out with that gap as free.
#[tokio::test]
async fn a_hole_beside_a_gap_in_flux_is_never_published() {
    let mut args = fast_args();
    args.selftest_probe_chunk = 1;
    let (h, mut w) = standard_boot("flux_hole", args).await;
    let alice = dotk_core::key_of("alice");
    let (x1_key, x2_key) = alice_and_two_above(&h, &mut w, ["hole-one", "hole-two"]).await;
    {
        let mut conn = h.app.backends.db.acquire().await.unwrap();
        for key in [&x1_key, &x2_key] {
            dotk_indexer::db::delete_deed(&mut conn, key).await.unwrap();
        }
    }

    // Two attempts probe two gaps and one deed each, so call 7 opens the third attempt, after
    // its export. The hook waits for the stream to discover the hole's lower key.
    let split = w.split(&name_inside(&alice, &x1_key, "beside"), &OWNER_B);
    h.sim.reset_utxo_calls();
    h.sim.after_utxo_calls(7, {
        let (sim, app) = (h.sim.clone(), h.app.clone());
        move || async move {
            sim.add_block(vec![split]);
            let discovered = async {
                loop {
                    let mut conn = app.backends.db.acquire().await.unwrap();
                    if dotk_indexer::db::get_deed(&mut conn, &x1_key).await.unwrap().is_some() {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            };
            tokio::time::timeout(Duration::from_secs(10), discovered).await.expect("the stream found the hole's lower key");
        }
    });
    let report = h.selftest_now().await;
    assert!(h.sim.utxo_calls() >= 7, "the hook ran: {report:?}");
    if report.published {
        let proof = h.app.verdict.proof.read().await;
        let body: serde_json::Value = serde_json::from_slice(&proof.as_ref().unwrap().bodies.with_events.bytes).unwrap();
        let keys: Vec<&str> = body["deeds"].as_array().unwrap().iter().map(|d| d["key"].as_str().unwrap()).collect();
        assert!(keys.contains(&hex32(&x2_key).as_str()), "a published proof holds every registered key: {report:?}");
    }
    h.stop().await;
}

fn gap_address(h: &Harness, lo: [u8; 32], hi: [u8; 32]) -> kaspa_addresses::Address {
    h.app.deployment.gap_address(&GapState { lo, hi }).unwrap()
}

/// Registers `alice` and two names above it in one block, proves them, and returns the keys of the two.
async fn alice_and_two_above(h: &Harness, w: &mut World, salts: [&str; 2]) -> ([u8; 32], [u8; 32]) {
    let first = name_above(&dotk_core::key_of("alice"), salts[0]);
    let second = name_above(&dotk_core::key_of(&first), salts[1]);
    let keys = (dotk_core::key_of(&first), dotk_core::key_of(&second));
    let mut block = Vec::new();
    for name in ["alice", &first, &second] {
        let (s, a) = w.register(name, &OWNER_A);
        block.extend([s, a]);
    }
    h.sim.add_block(block);
    h.wait_until("all three", || async { h.deed_row(&keys.1).await.is_some() }).await;
    assert!(h.selftest_now().await.proven);
    keys
}

/// A UTXO the pipeline has not reached is withheld and left to the stream, so the transfer's
/// own event keeps its journal entry and its history row.
#[tokio::test]
async fn a_provenance_ahead_of_the_pipeline_is_withheld_not_rewritten() {
    let mut args = fast_args();
    args.vcp_tip_distance = 2;
    let (h, mut w) = standard_boot("flux_ahead", args).await;
    let alice = dotk_core::key_of("alice");
    let (s, a) = w.register("alice", &OWNER_A);
    h.sim.add_block(vec![s, a]);
    h.sim.pad(3);
    h.wait_until("alice", || async { h.deed_row(&alice).await.is_some() }).await;
    assert!(h.selftest_now().await.proven);

    let before = h.deed_row(&alice).await.unwrap();
    let t = w.transfer("alice", &OWNER_A);
    let txid = t.txid;
    h.sim.add_block(vec![t]);
    let report = h.selftest_now().await;
    assert!(report.proven && report.repaired.rewritten == 0, "{report:?}");
    assert_eq!(report.failing_outpoints, vec![format!("outpoint:{}", hex32(&alice))], "{report:?}");
    assert_eq!(h.deed_row(&alice).await.unwrap(), before, "left to the stream");

    h.sim.pad(3);
    h.wait_until("the transfer applied", || async { h.deed_row(&alice).await.unwrap().outpoint_txid == Some(txid) }).await;
    assert_eq!(h.history(&alice).await.len(), 3);
    let report = h.selftest_now().await;
    assert!(report.proven && report.failing_outpoints.is_empty(), "{report:?}");
    h.stop().await;
}

/// A row that already holds a transfer's image, because a repair wrote it first, still owes
/// that transfer its journal entry and its history row.
#[tokio::test]
async fn an_event_whose_image_is_already_stored_is_still_journaled() {
    let (h, mut w) = standard_boot("prewritten_image", fast_args()).await;
    let alice = dotk_core::key_of("alice");
    let (s, a) = w.register("alice", &OWNER_A);
    h.sim.add_block(vec![s, a]);
    h.wait_until("alice", || async { h.deed_row(&alice).await.is_some() }).await;

    let prev = h.deed_row(&alice).await.unwrap();
    let t = w.transfer("alice", &OWNER_A);
    {
        let mut conn = h.app.backends.db.acquire().await.unwrap();
        let image = DeedRow { outpoint_txid: Some(t.txid), outpoint_index: Some(0), ..prev };
        dotk_indexer::db::upsert_deed(&mut conn, &alice, &image).await.unwrap();
    }
    h.sim.add_block(vec![t]);
    h.wait_until("the transfer in history", || async { h.history(&alice).await.len() == 3 }).await;
    let mut conn = h.app.backends.db.acquire().await.unwrap();
    let events: i64 =
        sqlx::query_scalar("SELECT count(*) FROM events WHERE key = $1").bind(alice.to_vec()).fetch_one(&mut *conn).await.unwrap();
    assert_eq!(events, 3, "the journal holds the transfer");
    h.stop().await;
}

#[tokio::test]
async fn selftest_neither_runs_nor_repairs_while_behind() {
    // Behind the chain, a name mismatches the node only because the stream has not replayed it yet.
    // A pass that finds the indexer behind at any step abandons itself.
    let (h, mut w) = standard_boot("repair_behind", fast_args()).await;
    let (s, a) = w.register("alice", &OWNER_A);
    h.sim.add_block(vec![s, a]);
    h.wait_until("alice", || async { h.deed_row(&dotk_core::key_of("alice")).await.is_some() }).await;
    let good = h.selftest_now().await;
    assert!(good.proven);

    let phantom = plant_phantom(&h).await;
    fall_behind(&h.app.progress);
    h.sim.reset_utxo_calls();
    assert!(matches!(run_pass(&h.app).await, Outcome::Behind), "abandoned, not a verdict");
    let after = h.app.verdict.health.read().await.selftest.clone().unwrap();
    assert_eq!(after.finished_ms, good.finished_ms, "the previous verdict stands, unchanged");
    assert!(h.deed_row(&phantom).await.is_some(), "and the phantom was not touched");
    assert_eq!(h.sim.utxo_calls(), 0, "the chain was not even asked");

    h.sim.pad(1);
    h.wait_until("caught up again", || async { h.app.progress.caught_up() }).await;
    let report = h.selftest_now().await;
    assert!(report.proven && report.repaired.dropped == 1, "{report:?}");
    assert!(h.deed_row(&phantom).await.is_none());
    h.stop().await;
}

#[tokio::test]
async fn a_pass_owed_while_behind_runs_once_caught_up_again() {
    let (h, mut w) = standard_boot_ambient("owed_behind", fast_args()).await;
    let (s, a) = w.register("alice", &OWNER_A);
    h.sim.add_block(vec![s, a]);
    h.wait_until("alice", || async { h.deed_row(&dotk_core::key_of("alice")).await.is_some() }).await;
    h.wait_until("the startup pass has proven and published", || async {
        h.app.verdict.health.read().await.selftest.as_ref().is_some_and(|t| t.proven) && h.app.verdict.proof.read().await.is_some()
    })
    .await;
    let before = h.app.verdict.health.read().await.selftest.clone().unwrap();

    let phantom = plant_phantom(&h).await;
    fall_behind(&h.app.progress);
    h.app.verdict.trigger_selftest();
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert_eq!(
        h.app.verdict.health.read().await.selftest.clone().unwrap().finished_ms,
        before.finished_ms,
        "no pass ran while behind"
    );
    assert!(h.deed_row(&phantom).await.is_some());

    // The trigger is owed, so the block that catches the indexer up releases the pass.
    h.sim.pad(1);
    h.wait_until("the owed pass ran", || async {
        h.app.verdict.health.read().await.selftest.as_ref().unwrap().finished_ms > before.finished_ms
    })
    .await;
    let after = h.app.verdict.health.read().await.selftest.clone().unwrap();
    assert!(after.proven && after.repaired.dropped == 1, "{after:?}");
    assert!(h.deed_row(&phantom).await.is_none());
    h.stop().await;
}

/// An ACTIVE row that exists nowhere on-chain.
async fn plant_phantom(h: &Harness) -> [u8; 32] {
    let phantom = dotk_core::key_of("phantom-name");
    let mut conn = h.app.backends.db.acquire().await.unwrap();
    let row = DeedRow::active("phantom-name".into(), 0, [0xEE; 32], ([0xEE; 32], 0), test_params().bond);
    dotk_indexer::db::upsert_deed(&mut conn, &phantom, &row).await.unwrap();
    phantom
}

type Tables = (Vec<([u8; 32], DeedRow)>, Vec<([u8; 32], dotk_indexer::model::GapRow)>);

async fn tables(backends: &dotk_indexer::app::Backends) -> Tables {
    let mut conn = backends.db.acquire().await.unwrap();
    (dotk_indexer::db::all_deeds(&mut conn).await.unwrap(), dotk_indexer::db::all_gaps(&mut conn).await.unwrap())
}

/// The indexer falls behind after each chain call of a repairing pass in turn. The pass must stop
/// at once, with no write, no verdict and at most one more chain call.
#[tokio::test]
async fn a_pass_that_falls_behind_midway_writes_nothing() {
    abandons_midway("repair_behind_midway", |h| fall_behind(&h.app.progress), |o| matches!(o, Outcome::Behind)).await;
}

/// The node falls behind the pipeline's last commit after each chain call in turn.
#[tokio::test]
async fn a_pass_whose_node_falls_behind_midway_writes_nothing() {
    abandons_midway("repair_fallback_midway", |h| h.sim.set_probe_sink_lag(1), |o| matches!(o, Outcome::Errored)).await;
}

/// With a tip distance of 2, a sink one behind is still at the pipeline's last commit, so only
/// the node's own earlier answer refutes it, and the pass starts over on another pin.
#[tokio::test]
async fn a_node_whose_sink_falls_back_midway_is_replaced() {
    let mut args = fast_args();
    args.vcp_tip_distance = 2;
    let (h, mut w) = standard_boot("repair_sink_regression", args).await;
    let (s, a) = w.register("alice", &OWNER_A);
    h.sim.add_block(vec![s, a]);
    h.sim.pad(3);
    h.wait_until("alice", || async { h.deed_row(&dotk_core::key_of("alice")).await.is_some() }).await;
    assert!(h.selftest_now().await.proven);

    let phantom = plant_phantom(&h).await;
    let pins = h.sim.pin_calls();
    let sim = h.sim.clone();
    h.sim.reset_utxo_calls();
    h.sim.after_utxo_calls(1, move || async move { sim.set_probe_sink_lag(1) });
    let report = h.selftest_now().await;
    assert!(report.proven && report.repaired.dropped == 1, "{report:?}");
    assert_eq!(h.sim.pin_calls() - pins, 2, "the first pin was discarded at its next gate");
    assert!(h.deed_row(&phantom).await.is_none());
    h.stop().await;
}

/// A node behind the pipeline's last commit answers for an older chain, so the pass abandons
/// before it probes.
#[tokio::test]
async fn a_pass_on_a_node_behind_the_pipeline_writes_nothing() {
    let (h, mut w) = standard_boot("repair_stale_node", fast_args()).await;
    let (s, a) = w.register("alice", &OWNER_A);
    h.sim.add_block(vec![s, a]);
    h.wait_until("alice", || async { h.deed_row(&dotk_core::key_of("alice")).await.is_some() }).await;
    let good = h.selftest_now().await;
    assert!(good.proven);

    let phantom = plant_phantom(&h).await;
    h.sim.set_probe_sink_lag(1);
    h.sim.reset_utxo_calls();
    assert!(matches!(run_pass(&h.app).await, Outcome::Errored), "abandoned, not a verdict");
    assert_eq!(
        h.app.verdict.health.read().await.selftest.clone().unwrap().finished_ms,
        good.finished_ms,
        "the previous verdict stands"
    );
    assert!(h.deed_row(&phantom).await.is_some(), "and the phantom was not touched");
    assert_eq!(h.sim.utxo_calls(), 0, "the node was not even probed");

    h.sim.set_probe_sink_lag(0);
    let report = h.selftest_now().await;
    assert!(report.proven && report.repaired.dropped == 1, "{report:?}");
    assert!(h.deed_row(&phantom).await.is_none());
    h.stop().await;
}

async fn abandons_midway(name: &str, sabotage: fn(&Harness), abandoned: fn(&Outcome) -> bool) {
    let (h, mut w) = standard_boot(name, fast_args()).await;
    let h = Arc::new(h);
    let alice = dotk_core::key_of("alice");
    let (stale_key, hidden_key) = alice_and_two_above(&h, &mut w, ["stale", "hidden"]).await;

    let (alice_row, stale_row) = (h.deed_row(&alice).await.unwrap(), h.deed_row(&stale_key).await.unwrap());
    let damage = || async {
        let mut conn = h.app.backends.db.acquire().await.unwrap();
        let moved = DeedRow { outpoint_txid: Some([0xEE; 32]), ..alice_row.clone() };
        dotk_indexer::db::upsert_deed(&mut conn, &alice, &moved).await.unwrap();
        let sold = DeedRow { owner: Some(OWNER_B), ..stale_row.clone() };
        dotk_indexer::db::upsert_deed(&mut conn, &stale_key, &sold).await.unwrap();
        dotk_indexer::db::delete_deed(&mut conn, &hidden_key).await.unwrap();
    };
    damage().await;
    h.sim.reset_utxo_calls();
    let report = h.selftest_now().await;
    let r = &report.repaired;
    assert!(report.proven && (r.rewritten, r.demoted, r.readopted + r.bridged) == (1, 1, 1), "{report:?}");
    let calls = h.sim.utxo_calls();

    for n in 1..=calls {
        damage().await;
        h.caught_up_without_a_block();
        h.sim.set_probe_sink_lag(0);
        abandon_after_call(&h, n, sabotage, abandoned).await;
    }
    Arc::try_unwrap(h).ok().expect("no hook holds the harness").stop().await;
}

/// Runs a pass sabotaged after utxo call `n`, and checks that it left the verdict and the tables as they were.
async fn abandon_after_call(h: &Arc<Harness>, n: usize, sabotage: fn(&Harness), abandoned: fn(&Outcome) -> bool) {
    let before = h.app.verdict.health.read().await.selftest.clone().unwrap().finished_ms;
    let at_fall = Arc::new(tokio::sync::Mutex::new(None));
    h.sim.reset_utxo_calls();
    h.sim.after_utxo_calls(n, {
        let (h, at_fall) = (h.clone(), at_fall.clone());
        move || async move {
            sabotage(&h);
            *at_fall.lock().await = Some(tables(&h.app.backends).await);
        }
    });
    assert!(abandoned(&run_pass(&h.app).await), "sabotaged after call {n}: abandoned, not a verdict");
    assert_eq!(
        h.app.verdict.health.read().await.selftest.clone().unwrap().finished_ms,
        before,
        "call {n}: the previous verdict stands"
    );
    let at_fall = at_fall.lock().await.take().expect("the hook ran");
    assert!(tables(&h.app.backends).await == at_fall, "call {n}: the tables are as they were at the sabotage");
    assert!(h.sim.utxo_calls() <= n + 1, "call {n}: the chain was asked {} times", h.sim.utxo_calls());
}

/// Repair must read the chain from the nearest keys that are not suspect, or each bad row refutes the next and repair stalls.
#[tokio::test]
async fn selftest_repair_resolves_a_run_of_adjacent_bad_rows() {
    let (h, mut w) = standard_boot("repair_run", fast_args()).await;
    let alice = dotk_core::key_of("alice");
    let (s1, a1) = w.register("alice", &OWNER_A);
    let bob = name_above(&alice, "bob");
    let bob_key = dotk_core::key_of(&bob);
    let (s2, a2) = w.register(&bob, &OWNER_A);
    h.sim.add_block(vec![s1, a1, s2, a2]);
    h.wait_until("both live", || async { h.deed_row(&bob_key).await.is_some() }).await;
    assert!(h.selftest_now().await.proven);

    let p1 = name_inside(&alice, &bob_key, "phantom-a");
    let p2 = name_inside(&dotk_core::key_of(&p1), &bob_key, "phantom-b");
    {
        let mut conn = h.app.backends.db.acquire().await.unwrap();
        for name in [&p1, &p2] {
            let row = DeedRow::active(name.clone(), 0, [0xEE; 32], ([0xEE; 32], 0), test_params().bond);
            dotk_indexer::db::upsert_deed(&mut conn, &dotk_core::key_of(name), &row).await.unwrap();
        }
        let refuted = DeedRow::active(bob.clone(), 0, OWNER_B, ([0xEE; 32], 0), test_params().bond);
        dotk_indexer::db::upsert_deed(&mut conn, &bob_key, &refuted).await.unwrap();
    }

    let report = h.selftest_now().await;
    assert!(report.proven, "a run of adjacent bad rows must still converge: {report:?}");
    assert_eq!(report.repaired.dropped, 2, "both phantoms are refuted: {report:?}");
    assert_eq!(report.repaired.demoted, 1, "the real row between them is kept: {report:?}");
    assert!(report.owner_unknown.is_empty(), "nothing residual once demoted: {report:?}");
    assert!(h.deed_row(&dotk_core::key_of(&p1)).await.is_none() && h.deed_row(&dotk_core::key_of(&p2)).await.is_none());
    assert_eq!(h.deed_row(&bob_key).await.unwrap().kind, RowKind::OwnerUnknown);
    assert!(h.deed_row(&alice).await.unwrap().kind == RowKind::Active, "the untouched neighbor is untouched");
    h.stop().await;
}

/// The journal's pre-images splice the key back in, and the chain holds both resulting gaps.
/// The remembered owner's deed is spent, so the row returns as owner-unknown.
#[tokio::test]
async fn selftest_readopts_a_wrongly_deleted_row() {
    let (h, mut w) = standard_boot("repair_readopt", fast_args()).await;
    let alice = dotk_core::key_of("alice");
    let (s, a) = w.register("alice", &OWNER_A);
    h.sim.add_block(vec![s, a]);
    let tr = w.transfer("alice", &OWNER_B);
    h.sim.add_block(vec![tr]);
    h.wait_until("transferred", || async { matches!(h.deed_row(&alice).await, Some(r) if r.owner == Some(OWNER_B)) }).await;

    {
        let mut conn = h.app.backends.db.acquire().await.unwrap();
        dotk_indexer::db::delete_deed(&mut conn, &alice).await.unwrap();
    }
    let report = h.selftest_now().await;
    assert!(report.proven, "re-adoption must converge: {report:?}");
    assert!(report.repaired.readopted + report.repaired.bridged >= 1);
    let row = h.deed_row(&alice).await.expect("row is back");
    assert_eq!(row.kind, RowKind::OwnerUnknown, "the remembered owner's deed is spent, so the key re-enters as structure");
    assert_eq!(row.name.as_deref(), Some("alice"), "the name is the one fact worth keeping");

    let tr2 = w.transfer("alice", &OWNER_A);
    h.sim.add_block(vec![tr2]);
    h.wait_until("OWNER-UNKNOWN upgraded", || async {
        matches!(h.deed_row(&alice).await, Some(r) if r.kind == RowKind::Active && r.owner == Some(OWNER_A))
    })
    .await;
    assert!(h.selftest_now().await.proven);
    h.stop().await;
}

#[tokio::test]
async fn selftest_refuses_to_repair_against_a_covenant_id_blind_node() {
    // Every registry UTXO carries the covenant id. UTXOs with none mean the probe is unusable, not that
    // the chain refutes the whole registry.
    let (h, mut w) = standard_boot("probe_fault", fast_args()).await;
    let alice = dotk_core::key_of("alice");
    let (s, a) = w.register("alice", &OWNER_A);
    h.sim.add_block(vec![s, a]);
    h.wait_until("alice active", || async { matches!(h.deed_row(&alice).await, Some(r) if r.kind == RowKind::Active) }).await;
    let good = h.selftest_now().await;
    assert!(good.proven);

    h.sim.set_report_covenant_ids(false);
    assert!(run_once(&h.app).await.is_none(), "the pass errors out rather than reaching a verdict");
    let after = h.app.verdict.health.read().await.selftest.clone().unwrap();
    assert_eq!(after.finished_ms, good.finished_ms, "so the previous verdict stands, unchanged");
    assert!(h.deed_row(&alice).await.is_some(), "and not one row was dropped");

    h.sim.set_report_covenant_ids(true);
    assert!(h.selftest_now().await.proven);
    h.stop().await;
}

#[tokio::test]
async fn cold_start_aged_heals_from_the_stream() {
    // Every gap a spend republishes names two deed keys, so a cold start from the tip rebuilds structure
    // from the stream.
    let pool = fresh_pool("cold_aged").await;
    dotk_indexer::db::migrate(&pool).await.unwrap();
    let (mut w, genesis_tx) = World::new();
    let sim = Arc::new(SimKaspad::new(Prefix::Testnet, vec![genesis_tx]));
    // The indexer never sees this registration.
    let (s, a) = w.register("alice", &OWNER_A);
    sim.add_block(vec![s, a]);
    let start = sim.dag_info().await.unwrap().virtual_parent;
    let h = Harness::boot_ambient(pool, sim, fast_args(), start);
    h.sim.pad(1); // `caught_up` depends on the age of the last block

    let report = h.wait_selftest().await;
    assert!(!report.proven, "an aged registry cannot prove from a cold start");
    assert!(!report.blind_spots.is_empty(), "the missing structure is bracketed");

    // A split above alice republishes the gap (alice, max), so her key arrives without her name.
    let alice = dotk_core::key_of("alice");
    let probe = name_above(&alice, "heal");
    let sp = w.split(&probe, &OWNER_B);
    h.sim.add_block(vec![sp]);
    h.wait_until("alice's key bridged from the touch", || async {
        matches!(h.deed_row(&alice).await, Some(r) if r.kind == RowKind::OwnerUnknown)
    })
    .await;
    assert!(h.next_verdict().await.proven, "the partition closed: structure is whole");

    let tr = w.transfer("alice", &OWNER_B);
    h.sim.add_block(vec![tr]);
    h.wait_until("alice named by her ownership event", || async {
        matches!(h.deed_row(&alice).await, Some(r) if r.kind == RowKind::Active && r.name.as_deref() == Some("alice"))
    })
    .await;
    assert!(h.next_verdict().await.proven);
    h.stop().await;
}
