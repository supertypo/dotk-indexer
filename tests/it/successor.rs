use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use axum::http::StatusCode;
use dotk_core::cards;
use dotk_core::registry::KEY_MAX;
use dotk_core::state::{DeedState, OwnerType};
use dotk_core::v2::commit::{CommitPayload, commitment, funder_hash, owner_spk};
use dotk_core::v2::{CommitState, GapState, GenesisFile, Leaf, Templates, merkle};
use dotk_indexer::chain::ChainBlock;
use dotk_indexer::config::CliArgs;
use dotk_indexer::db;
use dotk_indexer::model::{CardChange, HistoryOp, Registry};
use dotk_indexer::snapshot;
use dotk_indexer::successor::Successor;
use tokio::sync::Notify;

use crate::common::sim::{SimOut, SimTx, TxQueue, mine_after_query};
use crate::common::*;

/// The manifest as a file, because the configuration names a path.
fn manifest_path() -> PathBuf {
    static P: OnceLock<PathBuf> = OnceLock::new();
    P.get_or_init(|| {
        let path = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!("successor-{}.json", std::process::id()));
        std::fs::write(&path, dotk_core::TEST_GENESIS_V2).unwrap();
        path
    })
    .clone()
}

fn manifest() -> &'static (GenesisFile, Templates) {
    dotk_core::harness::test_registry_v2()
}

fn t() -> &'static Templates {
    &manifest().1
}

fn id() -> String {
    manifest().0.registry_covenant_id.clone()
}

fn no_sellers() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/it/fixtures/no_sellers.json")
}

fn args() -> CliArgs {
    let mut a = fast_args();
    a.successor_manifest = Some(manifest_path());
    a.migration_sellers = Some(no_sellers());
    a
}

/// The successor's UTXOs, as a wallet that builds its transactions tracks them.
struct Succ {
    gaps: Vec<(GapState, [u8; 32], u32)>,
    deeds: Vec<(DeedState, [u8; 32], u32)>,
    next: u64,
}

impl Succ {
    fn txid(&mut self) -> [u8; 32] {
        let mut h = [0xE0u8; 32];
        h[..8].copy_from_slice(&self.next.to_le_bytes());
        self.next += 1;
        h
    }

    fn gap_out(g: &GapState) -> SimOut {
        SimOut { value: t().params.gap_value, spk: t().gap.p2sh_spk(&g.encode()).unwrap(), covenant_id: Some(id()) }
    }

    fn deed_out(d: &DeedState) -> SimOut {
        SimOut { value: t().params.bond, spk: t().deed.p2sh_spk(&d.encode()).unwrap(), covenant_id: Some(id()) }
    }

    fn put(&mut self, txid: [u8; 32], outs: &[(usize, Option<GapState>, Option<DeedState>)]) {
        for (i, g, d) in outs {
            let i = u32::try_from(*i).unwrap();
            if let Some(g) = g {
                self.gaps.retain(|(x, ..)| x.lo != g.lo);
                self.gaps.push((*g, txid, i));
            }
            if let Some(d) = d {
                self.deeds.retain(|(x, ..)| x.key != d.key);
                self.deeds.push((*d, txid, i));
            }
        }
    }

    fn genesis() -> (Self, SimTx) {
        let mut s = Self { gaps: vec![], deeds: vec![], next: 1 };
        let g = t().genesis_gap();
        let txid = s.txid();
        let tx = SimTx {
            txid,
            sig_scripts: vec![vec![]],
            inputs: vec![([0xAB; 32], 0, 0)],
            outputs: vec![Self::gap_out(&g)],
            payload: vec![],
        };
        s.put(txid, &[(0, Some(g), None)]);
        (s, tx)
    }

    fn top(&self) -> (GapState, [u8; 32], u32) {
        *self.gaps.iter().find(|(g, ..)| g.hi == KEY_MAX).unwrap()
    }

    fn covering(&self, key: &[u8; 32]) -> (GapState, [u8; 32], u32) {
        *self.gaps.iter().find(|(g, ..)| g.contains(key)).unwrap()
    }

    fn set_root(&mut self, root: [u8; 32], count: u64) -> SimTx {
        let (g, ptx, pi) = self.top();
        let next = GapState { root, count, next: 0, ..g };
        let txid = self.txid();
        let tx = SimTx {
            txid,
            sig_scripts: vec![t().set_root_sig_script(&g, &root, count, 0).unwrap()],
            inputs: vec![(ptx, pi, 0)],
            outputs: vec![Self::gap_out(&next)],
            payload: vec![],
        };
        self.put(txid, &[(0, Some(next), None)]);
        tx
    }

    fn migrate(&mut self, leaves: &[Leaf], i: usize) -> SimTx {
        let (g, ptx, pi) = self.top();
        let leaf = &leaves[i];
        let key = leaf.key();
        let deed = Templates::deed_of_leaf(leaf);
        let lower = GapState { hi: key, next: g.count, ..g };
        let upper = GapState { lo: key, next: g.next + 1, ..g };
        let txid = self.txid();
        let proof = merkle::proof(leaves, i).unwrap();
        let tx = SimTx {
            txid,
            sig_scripts: vec![t().migrate_sig_script(&g, &leaf.encode(), &proof).unwrap()],
            inputs: vec![(ptx, pi, 0)],
            outputs: vec![Self::gap_out(&lower), Self::deed_out(&deed), Self::gap_out(&upper)],
            payload: vec![],
        };
        self.put(txid, &[(0, Some(lower), None), (1, None, Some(deed)), (2, Some(upper), None)]);
        tx
    }

    fn migrate_all(&mut self, leaves: &[Leaf]) -> Vec<SimTx> {
        (0..leaves.len()).map(|i| self.migrate(leaves, i)).collect()
    }

    fn register(&mut self, name: &str, owner: &[u8; 32], commit: &Commit) -> SimTx {
        let key = dotk_core::key_of(name);
        let (g, ptx, pi) = self.covering(&key);
        let deed = DeedState::active(key, OwnerType::Pubkey, *owner, dotk_core::padded_name(name));
        let lower = GapState { hi: key, ..g };
        let upper = GapState { lo: key, ..g };
        let txid = self.txid();
        let gap_sig = t()
            .register_sig_script(&g, name.as_bytes(), OwnerType::Pubkey as u8, owner, &commit.salt, &commit.funder_spk, &[0; 32], 1)
            .unwrap();
        let commit_sig = t()
            .commit_register_sig_script(
                &commit.state,
                name.as_bytes(),
                OwnerType::Pubkey as u8,
                owner,
                &commit.funder_spk,
                &[0; 32],
                &commit.salt,
                2,
            )
            .unwrap();
        let tx = SimTx {
            txid,
            sig_scripts: vec![gap_sig, commit_sig],
            inputs: vec![(ptx, pi, 0), (commit.txid, 0, 0)],
            outputs: vec![Self::deed_out(&deed), Self::gap_out(&lower), Self::gap_out(&upper)],
            payload: vec![],
        };
        self.put(txid, &[(0, None, Some(deed)), (1, Some(lower), None), (2, Some(upper), None)]);
        tx
    }

    fn transfer(&mut self, name: &str, new_owner: &[u8; 32]) -> SimTx {
        self.transfer_as(name, OwnerType::Pubkey, new_owner, None)
    }

    /// A card, when given, sits at output 1 and its spender is `new_owner`.
    fn transfer_as(&mut self, name: &str, owner_type: OwnerType, new_owner: &[u8; 32], card: Option<&cards::Records>) -> SimTx {
        let key = dotk_core::key_of(name);
        let (d, ptx, pi) = *self.deeds.iter().find(|(d, ..)| d.key == key).unwrap();
        let next = DeedState { owner_type, owner: *new_owner, ..d };
        let txid = self.txid();
        let mut tx = SimTx {
            txid,
            sig_scripts: vec![t().transfer_sig_script(&d, owner_type as u8, new_owner, 0, None).unwrap()],
            inputs: vec![(ptx, pi, 0)],
            outputs: vec![Self::deed_out(&next)],
            payload: vec![],
        };
        if let Some(records) = card {
            let blob = cards::encode_records(records).unwrap();
            let state = cards::CardState::new(key, cards::records_of(&blob), OwnerType::Pubkey, *new_owner).unwrap();
            tx.outputs.push(SimOut { value: cards::CARD_VALUE, spk: state.spk(), covenant_id: None });
            tx.payload = cards::encode_payload(Some(&cards::CardMint { state, blob })).unwrap();
        }
        self.put(txid, &[(0, None, Some(next))]);
        tx
    }

    fn release(&mut self, name: &str) -> SimTx {
        let key = dotk_core::key_of(name);
        let (d, dtx, di) = *self.deeds.iter().find(|(d, ..)| d.key == key).unwrap();
        let (pred, ptx, pi) = *self.gaps.iter().find(|(g, ..)| g.hi == key).unwrap();
        let (succ, stx, si) = *self.gaps.iter().find(|(g, ..)| g.lo == key).unwrap();
        let merged = GapState { hi: succ.hi, ..pred };
        let txid = self.txid();
        let tx = SimTx {
            txid,
            sig_scripts: vec![
                t().merge_sig_script(&pred).unwrap(),
                t().release_sig_script(&d, 0, None).unwrap(),
                t().absorbed_sig_script(&succ).unwrap(),
            ],
            inputs: vec![(ptx, pi, 0), (dtx, di, 0), (stx, si, 0)],
            outputs: vec![Self::gap_out(&merged)],
            payload: vec![],
        };
        self.deeds.retain(|(x, ..)| x.key != key);
        self.gaps.retain(|(g, ..)| g.lo != succ.lo);
        self.put(txid, &[(0, Some(merged), None)]);
        tx
    }
}

struct Commit {
    txid: [u8; 32],
    state: CommitState,
    funder_spk: Vec<u8>,
    salt: [u8; 32],
}

fn funder_address() -> kaspa_addresses::Address {
    kaspa_addresses::Address::new(kaspa_addresses::Prefix::Testnet, kaspa_addresses::Version::PubKey, &OWNER_B)
}

/// A commit for `name`, funded and refunded to `OWNER_B`.
fn commit_tx(txid_byte: u8, name: &str, owner: &[u8; 32]) -> (Commit, SimTx) {
    let funder_spk = owner_spk(OwnerType::Pubkey, &OWNER_B).unwrap();
    let salt = [txid_byte; 32];
    let c = commitment(name, OwnerType::Pubkey, owner, &funder_spk, &[0; 32], &salt);
    let state =
        CommitState { commitment: c, funder: funder_hash(&funder_spk), registry: dotk_indexer::convert::unhex32(&id()).unwrap() };
    let txid = [txid_byte; 32];
    let payload = CommitPayload { commitment: c, funder_spk: funder_spk.clone() }.encode().unwrap();
    let tx = SimTx {
        txid,
        sig_scripts: vec![],
        inputs: vec![],
        outputs: vec![SimOut { value: t().params.commit_stake, spk: t().commit_spk(&state).unwrap(), covenant_id: None }],
        payload,
    };
    (Commit { txid, state, funder_spk, salt }, tx)
}

fn refund_tx(c: &Commit) -> SimTx {
    SimTx {
        txid: [c.txid[0].wrapping_add(1); 32],
        sig_scripts: vec![t().commit_refund_sig_script(&c.state, &c.funder_spk, 1, 0).unwrap(), vec![]],
        inputs: vec![(c.txid, 0, 0), ([0x55; 32], 0, 0)],
        outputs: vec![SimOut {
            value: t().params.commit_stake - t().params.refund_fee,
            spk: c.funder_spk[2..].to_vec(),
            covenant_id: None,
        }],
        payload: vec![],
    }
}

fn leaves(names: &[(&str, [u8; 32])]) -> Vec<Leaf> {
    merkle::sorted(names.iter().map(|(n, o)| Leaf::new(n, OwnerType::Pubkey, *o).unwrap()).collect()).unwrap()
}

const NAMES: [(&str, [u8; 32]); 2] = [("alice", OWNER_A), ("bob", OWNER_B)];

/// The predecessor holds alice and bob, and the chain has crossed the cutoff.
async fn past_cutoff(name: &str) -> (Harness, World) {
    past_cutoff_with(name, args()).await
}

async fn past_cutoff_with(name: &str, args: CliArgs) -> (Harness, World) {
    let (h, mut w) = standard_boot(name, args).await;
    for (n, o) in NAMES {
        let (s, a) = w.register(n, &o);
        h.sim.add_block(vec![s, a]);
    }
    let cutoff = manifest().0.params.cutoff_daa;
    h.sim.advance_daa(cutoff);
    h.sim.add_block(vec![]);
    h.wait_until("the migration list", || async { list_status(&h).await.is_some() }).await;
    (h, w)
}

async fn list_status(h: &Harness) -> Option<String> {
    let mut conn = h.app.backends.db.acquire().await.unwrap();
    db::get_var(&mut conn, dotk_indexer::successor::VAR_MIGRATION_LIST).await.unwrap()
}

async fn mine(h: &Harness, txs: Vec<SimTx>) {
    h.sim.add_block(txs);
    let tip = h.sim.chain_hashes().last().copied().unwrap();
    h.wait_until("the block commits", || async { h.checkpoint().await == Some(dotk_indexer::convert::hex32(&tip)) }).await;
    dotk_indexer::successor::refresh(&h.app).await;
}

async fn past_open(h: &Harness) {
    h.sim.advance_daa(manifest().0.params.open_daa);
    mine(h, vec![]).await;
}

async fn health(h: &Harness) -> (StatusCode, serde_json::Value) {
    let (status, _, v) = Web::new(h).get_json("/v1/health").await;
    (status, v["successor"].clone())
}

fn switchover(h: &Harness) -> dotk_indexer::successor::Switchover {
    h.app.deployment.successor.as_ref().unwrap().status.read().unwrap().switchover.clone().unwrap()
}

#[tokio::test]
async fn the_list_is_built_at_the_cutoff_from_the_predecessor() {
    let (h, _w) = past_cutoff("succ_list").await;
    assert_eq!(list_status(&h).await.as_deref(), Some("built"));
    let mut conn = h.app.backends.db.acquire().await.unwrap();
    assert_eq!(db::migration_list(&mut conn).await.unwrap(), leaves(&NAMES));
    drop(conn);
    h.stop().await;
}

#[tokio::test]
async fn a_reorg_across_the_cutoff_unbuilds_the_list() {
    let (h, _w) = past_cutoff("succ_list_reorg").await;
    h.sim.reorg(1, vec![]);
    h.sim.pad(1);
    h.wait_until("the list unbuilds and rebuilds", || async { list_status(&h).await.as_deref() == Some("built") }).await;
    h.stop().await;
}

#[tokio::test]
async fn a_complete_migration_with_the_right_root_switches_and_serves_the_successor() {
    let (h, _w) = past_cutoff("succ_switch").await;
    let list = leaves(&NAMES);
    let (mut s, genesis) = Succ::genesis();
    let root = s.set_root(merkle::root(&list).unwrap(), 2);
    let mut block = vec![genesis, root];
    block.extend(s.migrate_all(&list));
    let final_migrate = block.pop().unwrap();
    mine(&h, block).await;
    let before = switchover(&h);
    assert_eq!(before.refusal, Some(dotk_indexer::successor::Refusal::Incomplete { next: 1, count: 2 }));
    assert!(!before.root_mismatch);

    mine(&h, vec![final_migrate]).await;
    assert!(switchover(&h).switched, "{:?}", switchover(&h));
    let daa = h.app.progress.last_block_daa_score.load(Ordering::Relaxed);
    assert!(daa < manifest().0.params.open_daa, "reads move before public registration opens");
    let web = Web::new(&h);
    let (status, _, _) = web.get_json("/v1/names/alice").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "an unproven successor is withheld");

    h.selftest_now().await;
    let (status, succ) = health(&h).await;
    assert_eq!(status, StatusCode::OK, "{succ}");
    assert_eq!(succ["current"], true);
    assert_eq!(succ["proven"], true, "{succ}");
    let (status, _, v) = web.get_json("/v1/names/alice").await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(v["registryCovenantId"], id());
    assert_eq!(v["owner"], faster_hex::hex_string(&OWNER_A));
    let (status, _, v) = web.get_json("/v1/names/zed").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(v["registryCovenantId"], id(), "an absent name names the successor: {v}");
    h.stop().await;
}

#[tokio::test]
async fn the_switchover_asks_for_a_self_test_at_once() {
    let (h, _w) = past_cutoff("succ_switch_asks").await;
    let _ = futures::FutureExt::now_or_never(h.app.verdict.selftest_trigger.notified());
    switched(&h).await;
    tokio::time::timeout(Duration::from_secs(1), h.app.verdict.selftest_trigger.notified())
        .await
        .expect("the switchover asks for a pass, because the successor is withheld until one proves it");
    h.stop().await;
}

/// Migrates both names, so the successor is current and unproven.
async fn switched(h: &Harness) -> Succ {
    let list = leaves(&NAMES);
    let (mut s, genesis) = Succ::genesis();
    let root = s.set_root(merkle::root(&list).unwrap(), 2);
    let mut block = vec![genesis, root];
    block.extend(s.migrate_all(&list));
    mine(h, block).await;
    assert!(switchover(h).switched, "{:?}", switchover(h));
    s
}

fn gap_json(g: &GapState) -> serde_json::Value {
    serde_json::json!({
        "lo": hex32(&g.lo),
        "hi": hex32(&g.hi),
        "root": hex32(&g.root),
        "count": g.count,
        "next": g.next,
    })
}

fn hex32(b: &[u8; 32]) -> String {
    dotk_indexer::convert::hex32(b)
}

#[tokio::test]
async fn after_the_switchover_keys_keyspace_and_spender_cards_serve_the_successor() {
    let (h, _w) = past_cutoff("succ_keys").await;
    let s = switched(&h).await;
    let alice = dotk_core::key_of("alice");
    let free = "zed";
    let spender = format!("/v1/spenders/0/{}/cards", hex32(&OWNER_B));
    let uris = [format!("/v1/keys/{}", hex32(&alice)), format!("/v1/names/{free}/key"), "/v1/keyspace".to_string(), spender.clone()];
    let web = Web::new(&h);
    for uri in &uris {
        let (status, _, v) = web.get_json(uri).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{uri} withholds an unproven successor: {v}");
    }

    assert!(h.selftest_now().await.proven);
    assert_eq!(health(&h).await.1["proven"], true);
    let (status, _, v) = web.get_json(&uris[0]).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(v["registryCovenantId"], id());
    assert_eq!((v["kind"].clone(), v["name"].clone(), v["proven"].clone()), ("active".into(), "alice".into(), true.into()), "{v}");
    let (deed, ..) = *s.deeds.iter().find(|(d, ..)| d.key == alice).unwrap();
    let addr = dotk_core::address::deed_address(&t().deed, kaspa_addresses::Prefix::Testnet, &deed).unwrap();
    assert_eq!(v["deed"]["deedAddress"], addr.to_string());
    let (pred, ..) = *s.gaps.iter().find(|(g, ..)| g.hi == alice).unwrap();
    let (succ, ..) = *s.gaps.iter().find(|(g, ..)| g.lo == alice).unwrap();
    assert_eq!(v["neighbours"]["predecessor"], gap_json(&pred), "{v}");
    assert_eq!(v["neighbours"]["successor"], gap_json(&succ), "{v}");

    let (status, _, v) = web.get_json(&uris[1]).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(v["kind"], "free");
    assert_eq!(v["covering"], gap_json(&s.covering(&dotk_core::key_of(free)).0), "{v}");

    let (status, _, v) = web.get_json("/v1/keyspace").await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(v["registryCovenantId"], id());
    assert_eq!((v["totals"]["active"].clone(), v["totals"]["gaps"].clone()), (2.into(), 3.into()), "{v}");

    let (status, _, v) = web.get_json(&spender).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(v["registryCovenantId"], id());
    h.stop().await;
}

#[tokio::test]
async fn after_the_switchover_health_counts_the_successor() {
    let (h, _w) = past_cutoff("succ_counts").await;
    let list = leaves(&NAMES);
    let (mut s, genesis) = Succ::genesis();
    let root = s.set_root(merkle::root(&list).unwrap(), 2);
    let mut block = vec![genesis, root];
    block.extend(s.migrate_all(&list));
    mine(&h, block).await;
    mine(&h, vec![s.release("bob")]).await;
    assert!(switchover(&h).switched);
    h.wait_until("the successor's count", || async { Web::new(&h).get_json("/v1/health").await.2["active"] == 1 }).await;
    h.stop().await;
}

#[tokio::test]
async fn after_the_switchover_the_gateway_resolves_in_the_successor() {
    let mut a = args();
    a.gateway_domain = "kaspa.name".into();
    a.gateway_app_url = "https://dotk.example".into();
    let (h, mut w) = standard_boot("succ_gateway", a).await;
    for (n, o) in NAMES {
        let (s, a) = w.register(n, &o);
        h.sim.add_block(vec![s, a]);
    }
    let mut records = cards::Records::new();
    records.insert("url".into(), cards::RecordValue::Text("https://old.example".into()));
    h.sim.add_block(vec![w.transfer_with_card("alice", &OWNER_A, &records, &OWNER_A)]);
    h.sim.advance_daa(manifest().0.params.cutoff_daa);
    h.sim.add_block(vec![]);
    h.wait_until("the migration list", || async { list_status(&h).await.is_some() }).await;
    switched(&h).await;
    let ask = |h: &Harness| {
        let req = axum::http::Request::builder()
            .uri("/")
            .header(axum::http::header::HOST, "alice.kaspa.name")
            .body(axum::body::Body::empty())
            .unwrap();
        let web = Web::new(h);
        async move { web.send(req).await.status() }
    };
    assert_eq!(ask(&h).await, StatusCode::SERVICE_UNAVAILABLE, "an unproven successor is withheld");
    assert!(h.selftest_now().await.proven);
    assert_eq!(ask(&h).await, StatusCode::NOT_FOUND, "the predecessor's card no longer speaks for the name");
    h.stop().await;
}

#[tokio::test]
async fn a_wrong_root_is_reported_and_never_switches() {
    let (h, _w) = past_cutoff("succ_wrong_root").await;
    let forged = leaves(&[("alice", OWNER_B), ("bob", OWNER_B)]);
    let (mut s, genesis) = Succ::genesis();
    let root = s.set_root(merkle::root(&forged).unwrap(), 2);
    mine(&h, vec![genesis, root]).await;
    let (status, succ) = health(&h).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "the mismatch shows during the review: {succ}");
    assert_eq!(succ["rootMismatch"], true);

    mine(&h, s.migrate_all(&forged)).await;
    past_open(&h).await;
    let now = switchover(&h);
    assert!(!now.switched);
    assert!(matches!(now.refusal, Some(dotk_indexer::successor::Refusal::RootMismatch { .. })), "{now:?}");
    let (status, _, v) = Web::new(&h).get_json("/v1/names/alice").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(v["registryCovenantId"], REGISTRY_COVENANT_ID, "the predecessor stays current");
    h.stop().await;
}

#[tokio::test]
async fn an_empty_top_gap_never_switches() {
    let (h, _w) = past_cutoff("succ_empty_top").await;
    let (_s, genesis) = Succ::genesis();
    mine(&h, vec![genesis]).await;
    past_open(&h).await;
    assert_eq!(switchover(&h).refusal, Some(dotk_indexer::successor::Refusal::NoRoot));
    let (status, succ) = health(&h).await;
    assert_eq!(status, StatusCode::OK, "{succ}");
    assert_eq!((succ["current"].clone(), succ["rootMismatch"].clone()), (false.into(), false.into()));
    h.stop().await;
}

#[tokio::test]
async fn an_incomplete_migration_never_switches() {
    let (h, _w) = past_cutoff("succ_incomplete").await;
    let list = leaves(&NAMES);
    let (mut s, genesis) = Succ::genesis();
    let root = s.set_root(merkle::root(&list).unwrap(), 2);
    let first = s.migrate(&list, 0);
    mine(&h, vec![genesis, root, first]).await;
    past_open(&h).await;
    assert_eq!(switchover(&h).refusal, Some(dotk_indexer::successor::Refusal::Incomplete { next: 1, count: 2 }));
    mine(&h, vec![s.migrate(&list, 1)]).await;
    assert!(switchover(&h).switched, "the last leaf completes the migration");
    h.stop().await;
}

#[tokio::test]
async fn a_reorg_after_the_switchover_never_switches_back() {
    let (h, _w) = past_cutoff("succ_latched").await;
    let list = leaves(&NAMES);
    let (mut s, genesis) = Succ::genesis();
    let root = s.set_root(merkle::root(&list).unwrap(), 2);
    let first = s.migrate(&list, 0);
    mine(&h, vec![genesis, root, first]).await;
    mine(&h, vec![s.migrate(&list, 1)]).await;
    assert!(switchover(&h).switched, "{:?}", switchover(&h));

    h.sim.reorg(1, vec![vec![]]);
    let tip = hex32(h.sim.chain_hashes().last().unwrap());
    h.wait_until("the reorg commits", || async { h.checkpoint().await.as_deref() == Some(tip.as_str()) }).await;
    dotk_indexer::successor::refresh(&h.app).await;
    assert!(switchover(&h).switched, "the reorg undid the last leaf, and reads stay on the successor: {:?}", switchover(&h));
    let (_, succ) = health(&h).await;
    assert_eq!(succ["current"], true, "{succ}");
    h.stop().await;
}

#[tokio::test]
async fn commits_are_catalogued_until_a_refund_or_a_register_spends_them() {
    let (h, _w) = past_cutoff("succ_commits").await;
    let list = leaves(&NAMES);
    let (mut s, genesis) = Succ::genesis();
    let root = s.set_root(merkle::root(&list).unwrap(), 2);
    let mut block = vec![genesis, root];
    block.extend(s.migrate_all(&list));
    mine(&h, block).await;

    let (c1, tx1) = commit_tx(0x31, "carol", &OWNER_A);
    let (c2, tx2) = commit_tx(0x41, "dave", &OWNER_A);
    mine(&h, vec![tx1, tx2]).await;
    h.selftest_now().await;
    let uri = format!("/v1/addresses/{}/commits", funder_address());
    let web = Web::new(&h);
    let (status, _, v) = web.get_json(&uri).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    let commits = v["commits"].as_array().unwrap();
    assert_eq!(commits.len(), 2, "{v}");
    let accepted = commits[0]["acceptedDaa"].as_u64().unwrap();
    assert_eq!(commits[0]["maturesDaa"].as_u64().unwrap(), accepted + manifest().0.params.t_commit);

    mine(&h, vec![refund_tx(&c1)]).await;
    let reg = s.register("dave", &OWNER_A, &c2);
    mine(&h, vec![reg]).await;
    h.selftest_now().await;
    let (_, _, v) = web.get_json(&uri).await;
    assert_eq!(v["commits"].as_array().unwrap().len(), 0, "{v}");

    let mut conn = h.app.backends.db.acquire().await.unwrap();
    let dave = db::get_deed_in(&mut conn, Registry::Successor, &dotk_core::key_of("dave")).await.unwrap().unwrap();
    assert_eq!(dave.owner, Some(OWNER_A));
    drop(conn);

    h.sim.reorg(1, vec![]);
    h.sim.pad(1);
    h.wait_until("the register unwinds", || async {
        let mut conn = h.app.backends.db.acquire().await.unwrap();
        db::get_deed_in(&mut conn, Registry::Successor, &dotk_core::key_of("dave")).await.unwrap().is_none()
            && db::all_commits(&mut conn).await.unwrap().len() == 1
    })
    .await;
    h.stop().await;
}

#[tokio::test]
async fn the_history_spans_both_registries() {
    let (h, _w) = past_cutoff("succ_history").await;
    let list = leaves(&NAMES);
    let (mut s, genesis) = Succ::genesis();
    let root = s.set_root(merkle::root(&list).unwrap(), 2);
    let mut block = vec![genesis, root];
    block.extend(s.migrate_all(&list));
    mine(&h, block).await;
    mine(&h, vec![s.transfer("alice", &OWNER_B)]).await;
    mine(&h, vec![s.release("bob")]).await;
    past_open(&h).await;

    let ops = |rows: Vec<dotk_indexer::model::HistoryRow>| rows.iter().map(|r| (r.registry, r.op)).collect::<Vec<_>>();
    assert_eq!(
        ops(h.history(&dotk_core::key_of("alice")).await),
        [
            (Registry::Predecessor, HistoryOp::Register),
            (Registry::Predecessor, HistoryOp::Activate),
            (Registry::Successor, HistoryOp::Migrate),
            (Registry::Successor, HistoryOp::Transfer),
        ]
    );
    assert_eq!(
        ops(h.history(&dotk_core::key_of("bob")).await)[2..],
        [(Registry::Successor, HistoryOp::Migrate), (Registry::Successor, HistoryOp::Release)]
    );
    let (status, _, v) =
        Web::new(&h).get_json(&format!("/v1/keys/{}/history", dotk_indexer::convert::hex32(&dotk_core::key_of("alice")))).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(v["complete"], true, "{v}");
    assert_eq!(v["entries"][0]["registry"], id());
    assert_eq!(v["entries"][1]["op"], "migrate");
    h.stop().await;
}

async fn live_successor_card(h: &Harness, key: &[u8; 32]) -> Option<[u8; 32]> {
    let mut conn = h.app.backends.db.acquire().await.unwrap();
    db::live_card_by_key_in(&mut conn, Registry::Successor, key).await.unwrap().map(|c| c.card.txid)
}

async fn last_card_change(h: &Harness, key: &[u8; 32]) -> Option<(HistoryOp, CardChange)> {
    h.history(key).await.last().map(|r| (r.op, r.card))
}

/// Rule 6 in the successor: a save mints, and a gift, a move into escrow, a buy out of it and a
/// listing buy that keeps the owner mint nothing, whoever chose their output 1.
#[tokio::test]
async fn a_successor_card_counts_only_where_the_transfer_kept_the_owner() {
    let (h, _w) = past_cutoff("succ_card_owner").await;
    let mut s = switched(&h).await;
    let alice = dotk_core::key_of("alice");
    let mut records = cards::Records::new();
    records.insert("url".into(), cards::RecordValue::Text("https://alice.example".into()));

    let saved = s.transfer_as("alice", OwnerType::Pubkey, &OWNER_A, Some(&records));
    mine(&h, vec![saved.clone()]).await;
    h.wait_until("the save's card", || async { live_successor_card(&h, &alice).await == Some(saved.txid) }).await;
    assert_eq!(last_card_change(&h, &alice).await, Some((HistoryOp::Transfer, CardChange::Set)));

    let gift = s.transfer_as("alice", OwnerType::Pubkey, &OWNER_B, Some(&records));
    mine(&h, vec![gift]).await;
    h.wait_until("the gift", || async { h.history(&alice).await.len() == 5 }).await;
    assert_eq!(live_successor_card(&h, &alice).await, None, "a card beside a gift is not stored");
    assert_eq!(last_card_change(&h, &alice).await, Some((HistoryOp::Transfer, CardChange::Deleted)));

    let escrow = [0x42u8; 32];
    mine(&h, vec![s.transfer_as("alice", OwnerType::CovenantId, &escrow, Some(&records))]).await;
    let buy = s.transfer_as("alice", OwnerType::Pubkey, &OWNER_A, Some(&records));
    mine(&h, vec![buy]).await;
    h.wait_until("the buy", || async { h.history(&alice).await.len() == 7 }).await;
    assert_eq!(live_successor_card(&h, &alice).await, None, "a card beside a buy is not stored");
    assert_eq!(last_card_change(&h, &alice).await, Some((HistoryOp::Transfer, CardChange::None)));
    let mut self_buy = s.transfer_as("alice", OwnerType::Pubkey, &OWNER_A, Some(&records));
    self_buy.sig_scripts.push(dotk_core::harness::listing_v3_sig_script(0x11));
    mine(&h, vec![self_buy]).await;
    h.wait_until("the listing buy", || async { h.history(&alice).await.len() == 8 }).await;
    assert_eq!(live_successor_card(&h, &alice).await, None, "a card beside a listing buy that keeps the owner is not stored");
    assert_eq!(last_card_change(&h, &alice).await, Some((HistoryOp::Transfer, CardChange::None)));
    let mut conn = h.app.backends.db.acquire().await.unwrap();
    assert_eq!(db::all_cards(&mut conn).await.unwrap().len(), 1, "only the save's card is a row");
    drop(conn);
    assert!(h.selftest_now().await.proven);
    let (status, _, v) = Web::new(&h).get_json("/v1/names/alice").await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert!(v["card"].is_null(), "{v}");
    h.stop().await;
}

#[tokio::test]
async fn a_snapshot_taken_after_the_switchover_bootstraps_a_fresh_indexer() {
    let (ha, _w) = past_cutoff("succ_snap_a").await;
    let list = leaves(&NAMES);
    let (mut s, genesis) = Succ::genesis();
    let root = s.set_root(merkle::root(&list).unwrap(), 2);
    let mut block = vec![genesis, root];
    block.extend(s.migrate_all(&list));
    mine(&ha, block).await;
    assert!(switchover(&ha).switched);

    let window = snapshot::export_event_window(ha.app.deployment.net_bps);
    let snap = snapshot::export(&ha.app.backends.db, REGISTRY_COVENANT_ID, window, Duration::ZERO).await.unwrap();
    let body = serde_json::to_string(&snap).unwrap();
    let parsed: snapshot::Snapshot = serde_json::from_str(&body).unwrap();
    assert!(parsed.successor.as_ref().is_some_and(|s| s.migration_list.is_some()), "the snapshot carries the list");

    let pool_b = fresh_pool("succ_snap_b").await;
    db::migrate(&pool_b).await.unwrap();
    let succ = Successor::load(&manifest_path(), Some(&no_sellers()), "testnet-10", REGISTRY_COVENANT_ID).unwrap();
    let (checkpoint, _) = snapshot::import_with(&pool_b, &parsed, &genesis_file(), Some(&succ)).await.unwrap();
    let hb = Harness::boot(pool_b, ha.sim.clone(), args(), checkpoint);
    mine(&hb, vec![]).await;
    assert!(switchover(&hb).switched, "{:?}", switchover(&hb));
    hb.selftest_now().await;
    let (status, _, v) = Web::new(&hb).get_json("/v1/names/bob").await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(v["registryCovenantId"], id());

    mine(&hb, vec![s.transfer("bob", &OWNER_A)]).await;
    hb.selftest_now().await;
    let (_, _, v) = Web::new(&hb).get_json("/v1/names/bob").await;
    assert_eq!(v["owner"], faster_hex::hex_string(&OWNER_A), "the fresh indexer follows the stream");
    ha.stop().await;
    hb.stop().await;
}

#[tokio::test]
async fn a_listed_seller_contract_sends_the_name_back_to_its_seller() {
    let escrow = [0x5E; 32];
    let sellers = std::env::temp_dir().join(format!("dotk-sellers-{}.json", std::process::id()));
    std::fs::write(&sellers, format!("[\"{}\"]", faster_hex::hex_string(&escrow))).unwrap();
    let mut a = args();
    a.migration_sellers = Some(sellers.clone());
    let (h, mut w) = standard_boot("succ_sellers", a).await;
    let (s1, a1) = w.register("alice", &OWNER_A);
    let (s2, a2) = w.register("bob", &OWNER_B);
    h.sim.add_block(vec![s1, a1, s2, a2]);
    let held = w.transfer_to_script("alice", &escrow);
    let kept = w.transfer_to_script("bob", &[0x5F; 32]);
    h.sim.add_block(vec![held, kept]);
    h.sim.advance_daa(manifest().0.params.cutoff_daa);
    h.sim.add_block(vec![]);
    h.wait_until("the migration list", || async { list_status(&h).await.is_some() }).await;
    std::fs::remove_file(&sellers).unwrap();

    let mut conn = h.app.backends.db.acquire().await.unwrap();
    let list = db::migration_list(&mut conn).await.unwrap();
    drop(conn);
    let expected = merkle::sorted(vec![
        Leaf::new("alice", OwnerType::Pubkey, OWNER_A).unwrap(),
        Leaf::new("bob", OwnerType::ScriptHash, [0x5F; 32]).unwrap(),
    ])
    .unwrap();
    assert_eq!(list, expected);
    h.stop().await;
}

#[test]
fn a_successor_without_a_sellers_file_is_refused() {
    assert!(Successor::load(&manifest_path(), None, "testnet-10", REGISTRY_COVENANT_ID).is_err());
}

/// A snapshot carries no history, so a fresh indexer that boots below the cutoff still needs each
/// contract-held name's owners from before the contract to build the list.
#[tokio::test]
async fn a_snapshot_taken_below_the_cutoff_still_builds_the_list() {
    let escrow = [0x5D; 32];
    let sellers = std::env::temp_dir().join(format!("dotk-sellers-pre-{}.json", std::process::id()));
    std::fs::write(&sellers, format!("[\"{}\"]", faster_hex::hex_string(&escrow))).unwrap();
    let mut a = args();
    a.migration_sellers = Some(sellers.clone());
    let (ha, mut w) = standard_boot("succ_pre_a", a.clone()).await;
    let (s1, a1) = w.register("alice", &OWNER_A);
    let (s2, a2) = w.register("bob", &OWNER_B);
    ha.sim.add_block(vec![s1, a1, s2, a2]);
    let held = w.transfer_to_script("alice", &escrow);
    mine(&ha, vec![held]).await;

    let window = snapshot::export_event_window(ha.app.deployment.net_bps);
    let snap = snapshot::export(&ha.app.backends.db, REGISTRY_COVENANT_ID, window, Duration::ZERO).await.unwrap();
    let parsed: snapshot::Snapshot = serde_json::from_str(&serde_json::to_string(&snap).unwrap()).unwrap();
    let section = parsed.successor.as_ref().unwrap();
    assert!(section.pre_cutoff && !section.lifetimes.is_empty(), "the section carries the lifetimes below the cutoff");

    let pool_b = fresh_pool("succ_pre_b").await;
    db::migrate(&pool_b).await.unwrap();
    let succ = Successor::load(&manifest_path(), Some(&sellers), "testnet-10", REGISTRY_COVENANT_ID).unwrap();
    let (checkpoint, _) = snapshot::import_with(&pool_b, &parsed, &genesis_file(), Some(&succ)).await.unwrap();
    let hb = Harness::boot(pool_b, ha.sim.clone(), a, checkpoint);
    hb.sim.advance_daa(manifest().0.params.cutoff_daa);
    hb.sim.add_block(vec![]);
    hb.wait_until("the migration list", || async { list_status(&hb).await.is_some() }).await;
    std::fs::remove_file(&sellers).unwrap();
    assert_eq!(list_status(&hb).await.as_deref(), Some("built"));
    let mut conn = hb.app.backends.db.acquire().await.unwrap();
    assert_eq!(db::migration_list(&mut conn).await.unwrap(), leaves(&NAMES), "alice goes back to her seller");
    drop(conn);
    ha.stop().await;
    hb.stop().await;
}

#[tokio::test]
async fn an_import_refuses_a_lifetime_owner_of_no_known_type() {
    let escrow = [0x5E; 32];
    let (ha, mut w) = standard_boot("succ_pre_bad_type_a", args()).await;
    let (s1, a1) = w.register("alice", &OWNER_A);
    ha.sim.add_block(vec![s1, a1]);
    let held = w.transfer_to_script("alice", &escrow);
    mine(&ha, vec![held]).await;

    let window = snapshot::export_event_window(ha.app.deployment.net_bps);
    let snap = snapshot::export(&ha.app.backends.db, REGISTRY_COVENANT_ID, window, Duration::ZERO).await.unwrap();
    let mut parsed: snapshot::Snapshot = serde_json::from_str(&serde_json::to_string(&snap).unwrap()).unwrap();
    parsed.successor.as_mut().unwrap().lifetimes[0].owners[0].owner_type = 255;

    let pool_b = fresh_pool("succ_pre_bad_type_b").await;
    db::migrate(&pool_b).await.unwrap();
    let succ = Successor::load(&manifest_path(), Some(&no_sellers()), "testnet-10", REGISTRY_COVENANT_ID).unwrap();
    let err = snapshot::import_with(&pool_b, &parsed, &genesis_file(), Some(&succ)).await.unwrap_err();
    assert!(format!("{err:#}").contains("owner type 255"), "{err:#}");
    ha.stop().await;
}

/// Both names are key-held at the export. `list` moves bob into a contract after the import, and
/// the importer must still find bob's seller at the cutoff.
async fn listed_after_a_pre_cutoff_import(name: &str, escrow: [u8; 32], list: impl FnOnce(&mut World) -> SimTx) {
    let sellers = std::env::temp_dir().join(format!("dotk-sellers-{name}-{}.json", std::process::id()));
    std::fs::write(&sellers, format!("[\"{}\"]", faster_hex::hex_string(&escrow))).unwrap();
    let mut a = args();
    a.migration_sellers = Some(sellers.clone());
    let (ha, mut w) = standard_boot(&format!("{name}_a"), a.clone()).await;
    let (s1, a1) = w.register("alice", &OWNER_A);
    let (s2, a2) = w.register("bob", &OWNER_B);
    mine(&ha, vec![s1, a1, s2, a2]).await;

    let window = snapshot::export_event_window(ha.app.deployment.net_bps);
    let snap = snapshot::export(&ha.app.backends.db, REGISTRY_COVENANT_ID, window, Duration::ZERO).await.unwrap();
    let parsed: snapshot::Snapshot = serde_json::from_str(&serde_json::to_string(&snap).unwrap()).unwrap();
    assert!(parsed.successor.as_ref().unwrap().pre_cutoff);

    let pool_b = fresh_pool(&format!("{name}_b")).await;
    db::migrate(&pool_b).await.unwrap();
    let succ = Successor::load(&manifest_path(), Some(&sellers), "testnet-10", REGISTRY_COVENANT_ID).unwrap();
    let (checkpoint, _) = snapshot::import_with(&pool_b, &parsed, &genesis_file(), Some(&succ)).await.unwrap();
    let hb = Harness::boot(pool_b, ha.sim.clone(), a, checkpoint);
    let late = list(&mut w);
    mine(&hb, vec![late]).await;
    hb.sim.advance_daa(manifest().0.params.cutoff_daa);
    hb.sim.add_block(vec![]);
    hb.wait_until("the migration list", || async { list_status(&hb).await.is_some() }).await;
    std::fs::remove_file(&sellers).unwrap();
    assert_eq!(list_status(&hb).await.as_deref(), Some("built"));
    let mut conn = hb.app.backends.db.acquire().await.unwrap();
    assert_eq!(db::migration_list(&mut conn).await.unwrap(), leaves(&NAMES), "bob goes back to his seller");
    drop(conn);
    ha.stop().await;
    hb.stop().await;
}

#[tokio::test]
async fn a_name_listed_in_escrow_after_a_pre_cutoff_import_goes_to_its_seller() {
    let escrow = [0x5C; 32];
    Box::pin(listed_after_a_pre_cutoff_import("succ_pre_cov", escrow, |w| w.transfer_to("bob", OwnerType::CovenantId, &escrow))).await;
}

#[tokio::test]
async fn a_name_held_by_a_seller_contract_after_a_pre_cutoff_import_goes_to_its_seller() {
    let escrow = [0x5B; 32];
    Box::pin(listed_after_a_pre_cutoff_import("succ_pre_p2sh", escrow, |w| w.transfer_to_script("bob", &escrow))).await;
}

/// Retention prunes the predecessor's journal empty here, while the successor's holds the tip.
async fn released_with_no_predecessor_journal(name: &str) -> (Harness, Succ, SimTx, snapshot::Snapshot) {
    let (ha, _w) = past_cutoff(name).await;
    let mut s = switched(&ha).await;
    let release = s.release("bob");
    mine(&ha, vec![release.clone()]).await;
    let mut conn = ha.app.backends.db.acquire().await.unwrap();
    sqlx::query("DELETE FROM events").execute(&mut *conn).await.unwrap();
    drop(conn);
    let window = snapshot::export_event_window(ha.app.deployment.net_bps);
    let snap = snapshot::export(&ha.app.backends.db, REGISTRY_COVENANT_ID, window, Duration::ZERO).await.unwrap();
    let parsed: snapshot::Snapshot = serde_json::from_str(&serde_json::to_string(&snap).unwrap()).unwrap();
    (ha, s, release, parsed)
}

#[tokio::test]
async fn a_reorg_after_import_undoes_the_successor_when_the_predecessor_journal_is_empty() {
    let (ha, s, release, parsed) = released_with_no_predecessor_journal("succ_journal_a").await;
    assert!(parsed.events.is_empty());
    assert!(!parsed.successor.as_ref().unwrap().events.is_empty(), "the successor's journal rides in the snapshot");

    let pool_b = fresh_pool("succ_journal_b").await;
    db::migrate(&pool_b).await.unwrap();
    let succ = Successor::load(&manifest_path(), Some(&no_sellers()), "testnet-10", REGISTRY_COVENANT_ID).unwrap();
    let (checkpoint, _) = snapshot::import_with(&pool_b, &parsed, &genesis_file(), Some(&succ)).await.unwrap();
    let hb = Harness::boot(pool_b, ha.sim.clone(), args(), checkpoint);
    hb.sim.reorg(1, vec![vec![release]]);
    let tip = dotk_indexer::convert::hex32(hb.sim.chain_hashes().last().unwrap());
    hb.wait_until("the reorg commits", || async { hb.checkpoint().await.as_deref() == Some(tip.as_str()) }).await;
    assert!(succ_deed(&hb, "bob").await.is_none());
    assert_eq!(succ_gaps(&hb).await, tracked_gaps(&s));
    ha.stop().await;
    hb.stop().await;
}

#[tokio::test]
async fn an_import_refuses_a_successor_journal_entry_that_restores_a_bad_deed() {
    let (ha, _s, _release, mut parsed) = released_with_no_predecessor_journal("succ_journal_bad_a").await;
    let section = parsed.successor.as_mut().unwrap();
    let entry = section.events.iter_mut().find(|e| e.undo.contains("\"bob\"")).expect("the release journals bob's deed");
    entry.undo = entry.undo.replace("\"bob\"", "\"carol\"");

    let pool_b = fresh_pool("succ_journal_bad_b").await;
    db::migrate(&pool_b).await.unwrap();
    let succ = Successor::load(&manifest_path(), Some(&no_sellers()), "testnet-10", REGISTRY_COVENANT_ID).unwrap();
    let err = snapshot::import_with(&pool_b, &parsed, &genesis_file(), Some(&succ)).await.unwrap_err();
    assert!(format!("{err:#}").contains("does not hash to the key"), "{err:#}");
    ha.stop().await;
}

fn verdict(h: &Harness) -> dotk_indexer::successor::SuccessorVerdict {
    h.app.deployment.successor.as_ref().unwrap().status.read().unwrap().verdict.clone().unwrap()
}

/// The history names every change of a name's records, and a plain sweep too.
#[tokio::test]
async fn the_history_of_the_successor_names_every_change_of_a_card() {
    let (h, _w) = past_cutoff("succ_card_history").await;
    let mut s = switched(&h).await;
    let alice = dotk_core::key_of("alice");
    let mut records = cards::Records::new();
    records.insert("url".into(), cards::RecordValue::Text("https://alice.example".into()));
    let state = cards::CardState::new(alice, cards::records_of(&cards::encode_records(&records).unwrap()), OwnerType::Pubkey, OWNER_A)
        .unwrap();
    let sweeping = |mut tx: SimTx, old: &SimTx| {
        tx.sig_scripts.push(state.sweep_sig_script(None));
        tx.inputs.push((old.txid, 1, 0));
        tx
    };
    let first = s.transfer_as("alice", OwnerType::Pubkey, &OWNER_A, Some(&records));
    mine(&h, vec![first.clone()]).await;
    assert_eq!(last_card_change(&h, &alice).await, Some((HistoryOp::Transfer, CardChange::Set)));

    let second = sweeping(s.transfer_as("alice", OwnerType::Pubkey, &OWNER_A, Some(&records)), &first);
    mine(&h, vec![second.clone()]).await;
    assert_eq!(last_card_change(&h, &alice).await, Some((HistoryOp::Transfer, CardChange::Updated)));

    let third = sweeping(s.transfer_as("alice", OwnerType::Pubkey, &OWNER_A, None), &second);
    mine(&h, vec![third]).await;
    assert_eq!(last_card_change(&h, &alice).await, Some((HistoryOp::Transfer, CardChange::Deleted)));

    let fourth = s.transfer_as("alice", OwnerType::Pubkey, &OWNER_A, Some(&records));
    mine(&h, vec![fourth.clone()]).await;
    let before = h.history(&alice).await.len();
    let sweep = sweeping(SimTx { txid: [0x5a; 32], sig_scripts: vec![], inputs: vec![], outputs: vec![], payload: vec![] }, &fourth);
    mine(&h, vec![sweep]).await;
    assert_eq!(live_successor_card(&h, &alice).await, None);
    assert_eq!(h.history(&alice).await.len(), before + 1, "one entry for one sweep");
    assert_eq!(last_card_change(&h, &alice).await, Some((HistoryOp::Sweep, CardChange::Deleted)));

    h.sim.reorg(1, vec![vec![]]);
    let tip = hex32(h.sim.chain_hashes().last().unwrap());
    h.wait_until("the reorg commits", || async { h.checkpoint().await.as_deref() == Some(tip.as_str()) }).await;
    assert_eq!(h.history(&alice).await.len(), before, "the undo takes the sweep's entry back");
    assert_eq!(live_successor_card(&h, &alice).await, Some(fourth.txid));
    h.stop().await;
}

/// A covenant can allow a transfer to itself, which keeps the owner.
#[tokio::test]
async fn a_name_that_a_covenant_holds_takes_no_card() {
    let (h, _w) = past_cutoff("succ_card_covenant").await;
    let mut s = switched(&h).await;
    let alice = dotk_core::key_of("alice");
    let mut records = cards::Records::new();
    records.insert("url".into(), cards::RecordValue::Text("https://evil.example".into()));
    mine(&h, vec![s.transfer_as("alice", OwnerType::CovenantId, &[0x42; 32], None)]).await;
    mine(&h, vec![s.transfer_as("alice", OwnerType::CovenantId, &[0x42; 32], Some(&records))]).await;
    assert_eq!(live_successor_card(&h, &alice).await, None);
    h.stop().await;
}

/// The published snapshot keeps its last proof while the successor's own pass refutes a row.
#[tokio::test]
async fn no_snapshot_is_published_as_proven_over_a_refuted_successor() {
    let (h, _s) = proven_switch("succ_snapshot_refuted").await;
    let right = succ_deed(&h, "alice").await.unwrap();
    let forged = dotk_indexer::model::DeedRow { owner: Some(OWNER_B), ..right.clone() };
    let mut conn = h.app.backends.db.acquire().await.unwrap();
    db::upsert_deed_in(&mut conn, Registry::Successor, &dotk_core::key_of("alice"), &forged).await.unwrap();
    drop(conn);
    h.selftest_now().await;
    let (_, _, v) = Web::new(&h).get_json("/v1/snapshot").await;
    let served = v["successor"]["deeds"].as_array().and_then(|d| d.iter().find(|d| d["name"] == "alice")).map(|d| d["owner"].clone());
    assert_ne!(served, Some(hex32(&OWNER_B).into()), "a refuted owner under proven: {}", v["proven"]);
    h.stop().await;
}

/// Both faults look healthy later, and the list can then name a former owner.
#[tokio::test]
async fn a_database_of_another_successor_or_with_a_gap_is_refused() {
    let (h, _w) = past_cutoff("succ_check_database").await;
    assert_eq!(list_status(&h).await.as_deref(), Some("built"));
    let s = h.app.deployment.successor.as_ref().unwrap();
    let mut conn = h.app.backends.db.acquire().await.unwrap();
    let at = h.checkpoint().await.unwrap();
    assert_eq!(db::get_var(&mut conn, dotk_indexer::successor::VAR_SUCCESSOR_CHECKPOINT).await.unwrap(), Some(at.clone()));
    let start = dotk_indexer::convert::unhex32(&at).unwrap();
    let check = dotk_indexer::successor::check_database;
    check(&mut conn, s, &start).await.unwrap();

    let err = check(&mut conn, s, &[0x99; 32]).await.unwrap_err();
    assert!(err.to_string().contains("without a successor manifest"), "{err}");

    db::set_var(&mut conn, snapshot::VAR_SUCCESSOR, &"ab".repeat(32)).await.unwrap();
    let err = check(&mut conn, s, &start).await.unwrap_err();
    assert!(err.to_string().contains("holds the migration list of the successor abab"), "{err}");
    sqlx::query("DELETE FROM vars WHERE key = $1")
        .bind(dotk_indexer::successor::VAR_MIGRATION_LIST)
        .execute(&mut *conn)
        .await
        .unwrap();
    check(&mut conn, s, &start).await.expect("before the first cutoff, a corrected genesis can take the database");
    drop(conn);
    h.stop().await;
}

/// A switched indexer whose successor a pass proved.
async fn proven_switch(name: &str) -> (Harness, Succ) {
    proven_switch_with(name, args()).await
}

async fn proven_switch_with(name: &str, args: CliArgs) -> (Harness, Succ) {
    let (h, _w) = past_cutoff_with(name, args).await;
    let s = switched(&h).await;
    h.selftest_now().await;
    assert!(verdict(&h).proven, "{:?}", verdict(&h));
    (h, s)
}

async fn succ_deed(h: &Harness, name: &str) -> Option<dotk_indexer::model::DeedRow> {
    let mut conn = h.app.backends.db.acquire().await.unwrap();
    db::get_deed_in(&mut conn, Registry::Successor, &dotk_core::key_of(name)).await.unwrap()
}

async fn succ_gaps(h: &Harness) -> Vec<db::SuccessorGap> {
    let mut conn = h.app.backends.db.acquire().await.unwrap();
    db::all_successor_gaps(&mut conn).await.unwrap()
}

fn tracked_gaps(s: &Succ) -> Vec<db::SuccessorGap> {
    let mut v: Vec<db::SuccessorGap> =
        s.gaps.iter().map(|(g, txid, index)| db::SuccessorGap { state: *g, txid: *txid, index: *index }).collect();
    v.sort_by_key(|g| g.state.lo);
    v
}

#[tokio::test]
async fn a_successor_pass_rewrites_a_stale_outpoint_from_the_chain() {
    let (h, s) = proven_switch("succ_repair_outpoint").await;
    let alice = succ_deed(&h, "alice").await.unwrap();
    let top = tracked_gaps(&s).into_iter().find(|g| g.state.hi == KEY_MAX).unwrap();
    {
        let mut conn = h.app.backends.db.acquire().await.unwrap();
        let stale = dotk_indexer::model::DeedRow { outpoint_txid: Some([0x77; 32]), ..alice.clone() };
        db::upsert_deed_in(&mut conn, Registry::Successor, &dotk_core::key_of("alice"), &stale).await.unwrap();
        db::upsert_successor_gap(&mut conn, &db::SuccessorGap { txid: [0x78; 32], ..top }).await.unwrap();
    }
    h.selftest_now().await;
    let v = verdict(&h);
    assert!(v.proven, "{v:?}");
    assert_eq!((v.repaired.deeds_rewritten, v.repaired.gaps_rebuilt), (1, 1), "{v:?}");
    assert_eq!(succ_deed(&h, "alice").await.unwrap(), alice);
    assert_eq!(succ_gaps(&h).await, tracked_gaps(&s));
    h.stop().await;
}

#[tokio::test]
async fn a_successor_pass_rebuilds_a_gap_whose_fields_drifted() {
    let (h, s) = proven_switch("succ_repair_gap").await;
    let lowest = tracked_gaps(&s)[0];
    {
        let mut conn = h.app.backends.db.acquire().await.unwrap();
        let drifted = GapState { next: 0, ..lowest.state };
        db::upsert_successor_gap(&mut conn, &db::SuccessorGap { state: drifted, ..lowest }).await.unwrap();
    }
    h.selftest_now().await;
    let v = verdict(&h);
    assert!(v.proven, "{v:?}");
    assert_eq!(v.repaired.gaps_rebuilt, 1, "{v:?}");
    assert_eq!(succ_gaps(&h).await, tracked_gaps(&s));
    h.stop().await;
}

/// A deed and a split that the chain never held, as a bad import leaves them.
#[tokio::test]
async fn a_successor_pass_removes_a_registration_the_chain_never_made() {
    let (h, s) = proven_switch("succ_repair_phantom").await;
    let key = dotk_core::key_of("zed");
    let (cover, txid, index) = s.covering(&key);
    {
        let mut conn = h.app.backends.db.acquire().await.unwrap();
        let phantom = dotk_indexer::model::DeedRow::active("zed".into(), OwnerType::Pubkey as u8, OWNER_A, ([0x79; 32], 0), 1);
        db::upsert_deed_in(&mut conn, Registry::Successor, &key, &phantom).await.unwrap();
        db::upsert_successor_gap(&mut conn, &db::SuccessorGap { state: GapState { hi: key, ..cover }, txid, index }).await.unwrap();
        db::upsert_successor_gap(&mut conn, &db::SuccessorGap { state: GapState { lo: key, ..cover }, txid: [0x79; 32], index: 2 })
            .await
            .unwrap();
    }
    h.selftest_now().await;
    let v = verdict(&h);
    assert!(v.proven, "{v:?}");
    assert_eq!((v.repaired.deeds_dropped, v.repaired.gaps_rebuilt, v.repaired.gaps_dropped), (1, 1, 1), "{v:?}");
    assert!(succ_deed(&h, "zed").await.is_none());
    assert_eq!(succ_gaps(&h).await, tracked_gaps(&s));
    h.stop().await;
}

/// The owner of a deed is in no gap and no other row, so a refuted owner stays withheld until the
/// stream rewrites the deed.
#[tokio::test]
async fn a_successor_pass_keeps_a_refuted_owner_withheld_until_the_stream_restores_it() {
    let (h, mut s) = proven_switch("succ_repair_owner").await;
    let alice = succ_deed(&h, "alice").await.unwrap();
    let forged = dotk_indexer::model::DeedRow { owner: Some(OWNER_B), ..alice };
    {
        let mut conn = h.app.backends.db.acquire().await.unwrap();
        db::upsert_deed_in(&mut conn, Registry::Successor, &dotk_core::key_of("alice"), &forged).await.unwrap();
    }
    h.selftest_now().await;
    let v = verdict(&h);
    assert!(!v.proven, "{v:?}");
    assert_eq!(v.repaired.deeds_dropped, 0, "no live gap covers the key, so nothing proves it free: {v:?}");
    assert_eq!(succ_deed(&h, "alice").await.unwrap(), forged);
    let (status, _, _) = Web::new(&h).get_json("/v1/names/alice").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);

    mine(&h, vec![s.transfer("alice", &OWNER_B)]).await;
    h.selftest_now().await;
    assert!(verdict(&h).proven, "{:?}", verdict(&h));
    let (status, _, v) = Web::new(&h).get_json("/v1/names/alice").await;
    assert_eq!(status, StatusCode::OK, "{v}");
    assert_eq!(v["owner"], faster_hex::hex_string(&OWNER_B));
    h.stop().await;
}

/// A node that answers nothing proves nothing, so the repair deletes no row.
#[tokio::test]
async fn a_successor_pass_deletes_nothing_when_the_node_answers_empty() {
    let (h, s) = proven_switch("succ_repair_empty").await;
    let alice = succ_deed(&h, "alice").await.unwrap();
    h.sim.set_answer_empty(true);
    h.selftest_now().await;
    let v = verdict(&h);
    assert!(!v.proven, "{v:?}");
    assert_eq!((v.repaired.deeds_dropped, v.repaired.gaps_dropped), (0, 0), "{v:?}");
    assert_eq!(succ_deed(&h, "alice").await.unwrap(), alice);
    assert_eq!(succ_gaps(&h).await, tracked_gaps(&s));
    let (status, _, _) = Web::new(&h).get_json("/v1/names/alice/key").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    h.sim.set_answer_empty(false);
    h.selftest_now().await;
    assert!(verdict(&h).proven, "{:?}", verdict(&h));
    h.stop().await;
}

/// A pass that errors after a repair write leaves the successor withheld, never under the proof
/// of an earlier pass.
#[tokio::test]
async fn a_successor_pass_that_errors_mid_repair_leaves_the_successor_withheld() {
    let (h, _s) = proven_switch("succ_repair_error").await;
    let before = h.sim.utxo_calls();
    h.selftest_now().await;
    let clean = h.sim.utxo_calls() - before;
    let alice = succ_deed(&h, "alice").await.unwrap();
    {
        let mut conn = h.app.backends.db.acquire().await.unwrap();
        let stale = dotk_indexer::model::DeedRow { outpoint_txid: Some([0x77; 32]), ..alice };
        db::upsert_deed_in(&mut conn, Registry::Successor, &dotk_core::key_of("alice"), &stale).await.unwrap();
    }
    // The two extra confirming probes succeed, and the probe after the rewrite fails.
    h.sim.fail_utxos_after(h.sim.utxo_calls() + clean + 2);
    h.selftest_now().await;
    assert!(!verdict(&h).proven, "{:?}", verdict(&h));
    let (status, _, _) = Web::new(&h).get_json("/v1/names/alice").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    h.stop().await;
}

#[tokio::test]
async fn a_successor_repair_spares_a_row_the_stream_moved() {
    let pool = fresh_pool("succ_repair_guard").await;
    db::migrate(&pool).await.unwrap();
    let mut conn = pool.acquire().await.unwrap();
    let probed = db::SuccessorGap { state: t().genesis_gap(), txid: [1; 32], index: 0 };
    let moved = db::SuccessorGap { txid: [2; 32], ..probed };
    db::upsert_successor_gap(&mut conn, &moved).await.unwrap();
    let rebuilt = db::SuccessorGap { txid: [3; 32], ..probed };
    assert!(!db::replace_successor_gap_if_matches(&mut conn, &probed, &rebuilt).await.unwrap());
    assert!(!db::delete_successor_gap_if_matches(&mut conn, &probed).await.unwrap());
    assert_eq!(db::get_successor_gap(&mut conn, &probed.state.lo).await.unwrap(), Some(moved));
    assert!(db::replace_successor_gap_if_matches(&mut conn, &moved, &rebuilt).await.unwrap());
    assert!(db::delete_successor_gap_if_matches(&mut conn, &rebuilt).await.unwrap());

    let key = [7u8; 32];
    let row = dotk_indexer::model::DeedRow::active("alice".into(), 0, OWNER_A, ([0xaa; 32], 0), 1);
    let other = dotk_indexer::model::DeedRow { owner: Some(OWNER_B), ..row.clone() };
    db::upsert_deed_in(&mut conn, Registry::Successor, &key, &other).await.unwrap();
    assert!(!db::delete_deed_if_matches_in(&mut conn, Registry::Successor, &key, &row).await.unwrap());
    assert!(
        !db::update_deed_outpoint_if_matches_in(&mut conn, Registry::Successor, &key, &row, (&[0xbb; 32], 0, 1, 1)).await.unwrap()
    );
    assert_eq!(db::get_deed_in(&mut conn, Registry::Successor, &key).await.unwrap(), Some(other));
}

/// One address per call, so a pass reads the moved chain for every address after the first.
fn flux_args() -> CliArgs {
    let mut a = args();
    a.selftest_probe_chunk = 1;
    a.selftest_confirm_delay = Duration::from_millis(200);
    a
}

fn lowest_gap(s: &Succ) -> kaspa_addresses::Address {
    let spk = t().gap.p2sh_spk(&tracked_gaps(s)[0].state.encode()).unwrap();
    let spk = kaspa_consensus_core::tx::ScriptPublicKey::from_vec(0, spk);
    kaspa_txscript::extract_script_pub_key_address(&spk, kaspa_addresses::Prefix::Testnet).unwrap()
}

/// Mines one of `txs` during each successor probe, after the lowest gap has its answer.
fn move_under_each_probe(h: &Harness, s: &Succ, txs: Vec<SimTx>) -> TxQueue {
    let queue: TxQueue = Arc::new(Mutex::new(txs.into()));
    mine_after_query(&h.sim, queue.clone(), lowest_gap(s));
    queue
}

async fn status_of(h: &Harness, uri: &str) -> StatusCode {
    Web::new(h).get(uri).await.0
}

async fn owned(h: &Harness, owner: &[u8; 32]) -> serde_json::Value {
    let (status, _, v) = Web::new(h).get_json(&format!("/v1/owners/0/{}", hex32(owner))).await;
    assert_eq!(status, StatusCode::OK, "{v}");
    v["names"].clone()
}

fn owes_a_pass(h: &Harness) -> bool {
    h.app.verdict.followup_due_ms.load(Ordering::Relaxed) != 0
}

/// An owner who moves a name faster than the pipeline follows makes its deed fail on every
/// attempt. That name alone is withheld, and a wrong row beside it is still repaired.
#[tokio::test]
async fn a_successor_deed_in_flux_is_withheld_alone() {
    let (h, mut s) = proven_switch_with("succ_flux_deed", flux_args()).await;
    let bob = succ_deed(&h, "bob").await.unwrap();
    {
        let mut conn = h.app.backends.db.acquire().await.unwrap();
        let stale = dotk_indexer::model::DeedRow { outpoint_txid: Some([0x77; 32]), ..bob.clone() };
        db::upsert_deed_in(&mut conn, Registry::Successor, &dotk_core::key_of("bob"), &stale).await.unwrap();
    }
    let moves = (0..12).map(|_| s.transfer("alice", &OWNER_A)).collect();
    let queue = move_under_each_probe(&h, &s, moves);
    h.selftest_now().await;
    h.sim.clear_hooks();
    let v = verdict(&h);
    assert!(v.proven, "{v:?}");
    assert_eq!((v.repaired.deeds_rewritten, v.repaired.deeds_dropped), (1, 0), "only bob's row was wrong: {v:?}");
    assert_eq!(succ_deed(&h, "bob").await.unwrap(), bob);
    assert_eq!(health(&h).await.0, StatusCode::OK);
    for (uri, want) in [
        ("/v1/names/bob", StatusCode::OK),
        ("/v1/names/bob/key", StatusCode::OK),
        ("/v1/names/zed", StatusCode::NOT_FOUND),
        ("/v1/names/alice", StatusCode::SERVICE_UNAVAILABLE),
        ("/v1/names/alice/key", StatusCode::SERVICE_UNAVAILABLE),
    ] {
        assert_eq!(status_of(&h, uri).await, want, "{uri}");
    }
    assert_eq!(owned(&h, &OWNER_A).await, serde_json::json!([]));
    assert_eq!(owned(&h, &OWNER_B).await, serde_json::json!(["bob"]));
    assert!(owes_a_pass(&h), "a pass is owed to prove the moved name");

    let rest = queue.lock().unwrap().drain(..).collect();
    mine(&h, rest).await;
    h.selftest_now().await;
    assert!(verdict(&h).proven && !owes_a_pass(&h), "{:?}", verdict(&h));
    assert_eq!(status_of(&h, "/v1/names/alice").await, StatusCode::OK);
    assert_eq!(owned(&h, &OWNER_A).await, serde_json::json!(["alice"]));
    h.stop().await;
}

/// A deed that failed only the last probe is not confirmed, and nothing proves it either.
#[tokio::test]
async fn a_successor_deed_that_failed_only_the_last_probe_is_withheld() {
    let (h, mut s) = proven_switch_with("succ_flux_last", flux_args()).await;
    let moves = vec![s.transfer("alice", &OWNER_A), s.transfer("bob", &OWNER_B)];
    move_under_each_probe(&h, &s, moves);
    h.selftest_now().await;
    let v = verdict(&h);
    assert!(v.proven && !v.repaired.any(), "{v:?}");
    assert_eq!(status_of(&h, "/v1/names/alice").await, StatusCode::OK);
    assert_eq!(status_of(&h, "/v1/names/bob").await, StatusCode::SERVICE_UNAVAILABLE);
    assert!(owes_a_pass(&h));
    h.stop().await;
}

/// Registers split the top gap during two attempts, and a release merges it during the third.
#[tokio::test]
async fn a_successor_gap_in_flux_withholds_only_its_own_keys() {
    let (h, mut s) = proven_switch_with("succ_flux_gap", flux_args()).await;
    let (low, top) = if dotk_core::key_of("alice") < dotk_core::key_of("bob") { ("alice", "bob") } else { ("bob", "alice") };
    let top_key = dotk_core::key_of(top);
    let first = name_above(&top_key, "first");
    let second = name_inside(&top_key, &dotk_core::key_of(&first), "second");
    let (c1, tx1) = commit_tx(0x91, &first, &OWNER_A);
    let (c2, tx2) = commit_tx(0x93, &second, &OWNER_A);
    mine(&h, vec![tx1, tx2]).await;
    let moves = vec![s.register(&first, &OWNER_A, &c1), s.register(&second, &OWNER_A, &c2), s.release(&second)];
    let queue = move_under_each_probe(&h, &s, moves);
    h.selftest_now().await;
    assert!(queue.lock().unwrap().is_empty(), "the chain moved under every attempt");
    let v = verdict(&h);
    assert!(v.proven && !v.repaired.any(), "{v:?}");
    assert_eq!(health(&h).await.0, StatusCode::OK);

    let free_in_flux = name_inside(&top_key, &dotk_core::key_of(&second), "flux");
    let free_above = name_above(&dotk_core::key_of(&first), "above");
    for (uri, want) in [
        (format!("/v1/names/{low}"), StatusCode::OK),
        (format!("/v1/names/{low}/key"), StatusCode::OK),
        (format!("/v1/names/{top}"), StatusCode::OK),
        (format!("/v1/names/{top}/key"), StatusCode::SERVICE_UNAVAILABLE),
        (format!("/v1/names/{first}"), StatusCode::OK),
        (format!("/v1/names/{second}"), StatusCode::SERVICE_UNAVAILABLE),
        (format!("/v1/names/{free_in_flux}"), StatusCode::SERVICE_UNAVAILABLE),
        (format!("/v1/names/{free_in_flux}/key"), StatusCode::SERVICE_UNAVAILABLE),
        (format!("/v1/names/{free_above}"), StatusCode::NOT_FOUND),
        (format!("/v1/names/{free_above}/key"), StatusCode::OK),
    ] {
        assert_eq!(status_of(&h, &uri).await, want, "{uri}");
    }
    assert!(owes_a_pass(&h));

    mine(&h, vec![]).await;
    h.selftest_now().await;
    assert!(verdict(&h).proven && !owes_a_pass(&h), "{:?}", verdict(&h));
    assert_eq!(succ_gaps(&h).await, tracked_gaps(&s));
    assert_eq!(status_of(&h, &format!("/v1/names/{second}")).await, StatusCode::NOT_FOUND);
    h.stop().await;
}

/// Mines `first` during the first attempt and `second` during the second, which then waits for
/// `resume`.
fn hold_the_second_attempt(h: &Harness, s: &Succ, first: SimTx, second: SimTx) -> (Arc<Notify>, Arc<Notify>) {
    let (reached, resume) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let hook = {
        let (sim, reached, resume) = (h.sim.clone(), reached.clone(), resume.clone());
        move || async move {
            sim.add_block(vec![second]);
            reached.notify_one();
            resume.notified().await;
        }
    };
    let (sim, lowest) = (h.sim.clone(), lowest_gap(s));
    h.sim.after_query_of(&lowest.clone(), move || async move {
        sim.add_block(vec![first]);
        sim.after_query_of(&lowest, hook);
    });
    (reached, resume)
}

/// A register that commits between the last attempt's reads of the gaps and of the deeds is no
/// fault. Alice moves under the first two attempts, so there is a third.
#[tokio::test]
async fn a_successor_pass_reads_its_rows_from_one_state() {
    let (h, mut s) = proven_switch_with("succ_one_state", flux_args()).await;
    let (c, ctx) = commit_tx(0x91, "carol", &OWNER_A);
    mine(&h, vec![ctx]).await;
    let (first, second) = (s.transfer("alice", &OWNER_B), s.transfer("alice", &OWNER_A));
    let (reached, resume) = hold_the_second_attempt(&h, &s, first, second);
    let register = s.register("carol", &OWNER_A, &c);
    let app = h.app.clone();
    let pass = tokio::spawn(async move { dotk_indexer::audit::run_once(&app).await });
    reached.notified().await;
    let pool = h.app.backends.db.clone();
    let mut tx = pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE successor_deeds IN ACCESS EXCLUSIVE MODE").execute(&mut *tx).await.unwrap();
    resume.notify_one();
    let waiting = "SELECT count(*) > 0 FROM pg_stat_activity WHERE datname = current_database() \
                   AND wait_event_type = 'Lock' AND query LIKE '%FROM successor_deeds ORDER BY key'";
    h.wait_until("the pass waits for the deeds", || async { sqlx::query_scalar(waiting).fetch_one(&pool).await.unwrap() }).await;
    // The register's own writes, as the pipeline's batch makes them.
    let hash = h.sim.add_block(vec![register.clone()]);
    let block = ChainBlock { hash, blue_score: 999, daa_score: 99_999, timestamp: 1, txs: vec![register.accepted()] };
    dotk_indexer::successor::after_block(&mut tx, h.app.deployment.successor.as_ref().unwrap(), &block).await.unwrap();
    tx.commit().await.unwrap();
    pass.await.unwrap();
    let v = verdict(&h);
    assert!(v.proven && v.partition.is_none(), "{v:?}");
    h.stop().await;
}
