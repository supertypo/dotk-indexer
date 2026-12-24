//! The successor registry's pass. It runs inside the predecessor's pass, on the same pinned node
//! and behind the same gate, so it never runs while the indexer is behind.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::Ordering;

use anyhow::Result;
use kaspa_addresses::Address;
use kaspa_consensus_core::tx::ScriptPublicKey;

use super::gate::Withheld;
use super::selftest::{Pass, ensure_running};
use super::successor_repair::repair;
use crate::app::App;
use crate::chain::UtxoHit;
use crate::convert::hex32;
use crate::db;
use crate::model::{DeedRow, Registry};
use crate::successor::{Successor, SuccessorRepair, SuccessorVerdict, partition_fault, touched_since};

pub(super) fn address(app: &App, spk: Vec<u8>) -> Result<Address> {
    kaspa_txscript::extract_script_pub_key_address(&ScriptPublicKey::from_vec(0, spk), app.deployment.prefix)
        .map_err(|e| anyhow::anyhow!("a P2SH script with no address: {e}"))
}

const ATTEMPTS: u32 = 3;

/// The rows one probe judged and the successor's UTXOs it found at their addresses.
pub(super) struct Probed {
    /// Its `failing` holds the ids that failed on every attempt.
    pub(super) verdict: SuccessorVerdict,
    /// Every gap and deed id that failed this probe.
    pub(super) unproven: HashSet<String>,
    pub(super) gaps: Vec<db::SuccessorGap>,
    pub(super) deeds: Vec<([u8; 32], DeedRow)>,
    pub(super) bound: HashMap<String, Vec<UtxoHit>>,
}

pub(super) fn gap_id(lo: &[u8; 32]) -> String {
    format!("gap:{}", hex32(lo))
}

pub(super) fn deed_id(key: &[u8; 32]) -> String {
    format!("deed:{}", hex32(key))
}

fn commit_id(c: &db::CommitRow) -> String {
    format!("commit:{}:{}", hex32(&c.txid), c.idx)
}

/// A failure must repeat on every attempt, because the stream can move a row mid-probe. A key
/// that the stream moved during the pass fails no verdict, and neither does one that failed only
/// the last probe. Such a key is withheld until the next pass. A repair, like the predecessor's,
/// proves in the same pass when the probe after it is clean.
pub(crate) async fn successor_pass(pass: &mut Pass<'_>, s: &Successor) -> Result<SuccessorVerdict> {
    let since = pass.app.progress.last_block_blue_score.load(Ordering::Relaxed);
    let mut probed = probe_once(pass, s).await?;
    let mut attempt = 1;
    while !probed.verdict.failing.is_empty() && attempt < ATTEMPTS {
        if !pass.app.progress.sleep(pass.app.deployment.args.selftest_confirm_delay).await {
            return Err(super::selftest::ShuttingDown.into());
        }
        attempt += 1;
        probed = confirm(probe_once(pass, s).await?, &probed.verdict.failing);
    }
    drop_refuted_commits(pass, &mut probed.verdict).await?;
    settle_flux(pass, &mut probed.verdict, since).await?;
    if probed.verdict.failing.iter().any(|f| !is_commit(f)) {
        s.status.write().expect("status lock").verdict = Some(SuccessorVerdict { proven: false, ..probed.verdict.clone() });
        let repaired = repair(pass, s, &probed).await?;
        if repaired.any() {
            log::info!("successor repair: {repaired:?}");
            let commits_dropped = probed.verdict.commits_dropped;
            probed = confirm(probe_once(pass, s).await?, &probed.verdict.failing);
            probed.verdict.commits_dropped = commits_dropped;
        }
        probed.verdict.repaired = repaired;
        settle_flux(pass, &mut probed.verdict, since).await?;
    }
    let withheld = Arc::new(withheld(&probed));
    let mut verdict = probed.verdict;
    verdict.withheld = withheld;
    verdict.proven = verdict.gaps_checked > 0 && verdict.partition.is_none() && verdict.failing.iter().all(|f| is_commit(f));
    Ok(verdict)
}

fn is_commit(id: &str) -> bool {
    id.starts_with("commit:")
}

/// Keeps as failing only what failed before too.
fn confirm(mut again: Probed, failed_before: &[String]) -> Probed {
    again.verdict.failing.retain(|f| failed_before.contains(f));
    again
}

/// Clears every confirmed failure whose row an event above blue score `since` wrote.
async fn settle_flux(pass: &Pass<'_>, verdict: &mut SuccessorVerdict, since: u64) -> Result<()> {
    if verdict.failing.iter().all(|f| is_commit(f)) {
        return Ok(());
    }
    let mut conn = pass.app.backends.db.acquire().await?;
    let (deeds, gaps) = touched_since(&mut conn, since).await?;
    let touched: HashSet<String> = deeds.iter().map(deed_id).chain(gaps.iter().map(gap_id)).collect();
    verdict.failing.retain(|f| !touched.contains(f));
    Ok(())
}

/// Every key that the last probe did not prove.
fn withheld(probed: &Probed) -> Withheld {
    let unproven = |id: String| probed.unproven.contains(&id);
    Withheld::new(
        probed.gaps.iter().filter(|g| unproven(gap_id(&g.state.lo))).map(|g| [g.state.lo, g.state.hi]).collect(),
        probed.deeds.iter().filter(|(k, _)| unproven(deed_id(k))).map(|(k, _)| *k).collect(),
        Vec::new(),
    )
}

/// A refuted commit that the stream removed first no longer fails.
async fn drop_refuted_commits(pass: &mut Pass<'_>, verdict: &mut SuccessorVerdict) -> Result<()> {
    if !verdict.failing.iter().any(|f| is_commit(f)) {
        return Ok(());
    }
    pass.gate().await?;
    let mut conn = pass.app.backends.db.acquire().await?;
    let mut kept = HashSet::new();
    for c in db::all_commits(&mut conn).await? {
        let id = commit_id(&c);
        if !verdict.failing.contains(&id) {
            continue;
        }
        if db::delete_commit_if_matches(&mut conn, &c).await? {
            verdict.commits_dropped += 1;
        } else {
            kept.insert(id);
        }
    }
    verdict.failing.retain(|f| !is_commit(f) || kept.contains(f));
    Ok(())
}

/// A UTXO that a row says the node holds. A bound one must carry the successor's covenant id.
/// A row that names no outpoint still has its address probed, so a repair can read it.
struct Wanted {
    id: String,
    addr: Address,
    outpoint: Option<([u8; 32], u32)>,
    bound: bool,
}

async fn probe_once(pass: &mut Pass<'_>, s: &Successor) -> Result<Probed> {
    let app = pass.app;
    pass.gate().await?;
    let mut conn = app.backends.db.acquire().await?;
    // One state, because a register between two reads leaves gaps and deeds that do not partition.
    let mut tx = db::begin_repeatable_read(&mut conn).await?;
    let gaps = db::all_successor_gaps(&mut tx).await?;
    let deeds = db::all_deeds_in(&mut tx, Registry::Successor).await?;
    let commits = db::all_commits(&mut tx).await?;
    tx.commit().await?;
    drop(conn);

    let (wanted, mut failing) = wanted(app, s, &gaps, &deeds, &commits)?;
    let addrs: Vec<Address> = wanted.iter().map(|w| w.addr.clone()).collect();
    let hits = utxos(pass, &addrs).await?;
    failing.extend(missing(s, &wanted, &hits));
    let keys: Vec<[u8; 32]> = deeds.iter().map(|(k, _)| *k).collect();
    let states: Vec<_> = gaps.iter().map(|g| g.state).collect();
    let verdict = SuccessorVerdict {
        proven: false,
        finished_ms: App::now_ms(),
        gaps_checked: gaps.len() as u64,
        deeds_checked: deeds.len() as u64,
        commits_checked: commits.len() as u64,
        failing,
        commits_dropped: 0,
        partition: partition_fault(&states, &keys),
        repaired: SuccessorRepair::default(),
        withheld: Arc::default(),
    };
    let unproven = verdict.failing.iter().filter(|f| !is_commit(f)).cloned().collect();
    Ok(Probed { verdict, unproven, gaps, deeds, bound: bound(s, hits) })
}

/// The UTXOs to probe, and the ids of rows that name no state.
fn wanted(
    app: &App,
    s: &Successor,
    gaps: &[db::SuccessorGap],
    deeds: &[([u8; 32], DeedRow)],
    commits: &[db::CommitRow],
) -> Result<(Vec<Wanted>, Vec<String>)> {
    let mut broken = Vec::new();
    let mut wanted = Vec::new();
    for g in gaps {
        let addr = address(app, s.templates.gap.p2sh_spk(&g.state.encode())?)?;
        wanted.push(Wanted { id: gap_id(&g.state.lo), addr, outpoint: Some((g.txid, g.index)), bound: true });
    }
    for (key, row) in deeds {
        let id = deed_id(key);
        let Some(state) = row.deed_state(*key) else {
            broken.push(id);
            continue;
        };
        let addr = address(app, s.templates.deed.p2sh_spk(&state.encode())?)?;
        let outpoint = row.outpoint_txid.zip(row.outpoint_index);
        wanted.push(Wanted { id, addr, outpoint, bound: true });
    }
    for c in commits {
        let state = dotk_core::v2::CommitState {
            commitment: c.commitment,
            funder: dotk_core::v2::commit::funder_hash(&c.funder_spk),
            registry: s.covenant_id,
        };
        let addr = address(app, s.templates.commit_spk(&state)?)?;
        wanted.push(Wanted { id: commit_id(c), addr, outpoint: Some((c.txid, c.idx)), bound: false });
    }
    Ok((wanted, broken))
}

pub(super) async fn utxos(pass: &mut Pass<'_>, addrs: &[Address]) -> Result<Vec<UtxoHit>> {
    let app = pass.app;
    let chunk = usize::try_from(app.deployment.args.selftest_probe_chunk)?;
    let mut out = Vec::new();
    for part in addrs.chunks(chunk) {
        ensure_running(&app.progress)?;
        out.extend(pass.node.utxos_by_addresses(part).await?);
    }
    Ok(out)
}

/// The UTXOs that carry the successor's covenant id, by address.
pub(super) fn bound(s: &Successor, hits: Vec<UtxoHit>) -> HashMap<String, Vec<UtxoHit>> {
    let mut out: HashMap<String, Vec<UtxoHit>> = HashMap::new();
    for hit in hits.into_iter().filter(|h| h.covenant_id.as_deref() == Some(s.covenant_id_hex())) {
        out.entry(hit.address.clone()).or_default().push(hit);
    }
    out
}

/// The ids whose UTXO the node does not hold where the row says.
fn missing(s: &Successor, wanted: &[Wanted], hits: &[UtxoHit]) -> Vec<String> {
    let found: HashMap<([u8; 32], u32), &UtxoHit> = hits.iter().map(|h| ((h.txid, h.index), h)).collect();
    wanted
        .iter()
        .filter(|w| match w.outpoint.and_then(|o| found.get(&o)) {
            Some(h) => h.address != w.addr.to_string() || (w.bound && h.covenant_id.as_deref() != Some(s.covenant_id_hex())),
            None => true,
        })
        .map(|w| w.id.clone())
        .collect()
}
