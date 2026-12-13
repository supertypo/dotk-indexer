//! Heals a confirmed deviation of the successor's gaps and deeds from the UTXOs the node holds.
//!
//! An address commits to a row's whole state, so a UTXO of the successor at that address proves
//! the state and gives its outpoint. A deed that no UTXO proves is dropped only when a live gap
//! covers its key, because an empty answer from the node proves nothing. A gap is rebuilt from
//! the few states that its `lo`, the deeds and the other gaps allow, and dropped only when a live
//! gap covers its `lo`, because no spend can then name it.

use std::collections::HashSet;

use anyhow::Result;
use dotk_core::registry::KEY_MAX;
use dotk_core::v2::GapState;
use kaspa_addresses::Address;

use super::selftest::Pass;
use super::successor::{Probed, address, bound, deed_id, gap_id, utxos};
use crate::chain::UtxoHit;
use crate::convert::hex32;
use crate::db::{self, SuccessorGap};
use crate::model::{DeedRow, Registry};
use crate::successor::{Successor, SuccessorRepair};

pub(super) async fn repair(pass: &mut Pass<'_>, s: &Successor, probed: &Probed) -> Result<SuccessorRepair> {
    let mut out = SuccessorRepair::default();
    let failing: HashSet<&str> = probed.verdict.failing.iter().map(String::as_str).collect();
    let unproven = repair_deeds(pass, s, probed, &failing, &mut out).await?;
    let keys: Vec<[u8; 32]> = probed.deeds.iter().map(|(k, _)| *k).filter(|k| !unproven.iter().any(|(u, _)| u == k)).collect();
    let live = repair_gaps(pass, s, probed, &failing, &keys, &mut out).await?;
    drop_covered_deeds(pass, &unproven, &live, &mut out).await?;
    Ok(out)
}

/// A single UTXO, because two at one state leave the row's outpoint undecided.
fn only(hits: Option<&Vec<UtxoHit>>) -> Option<&UtxoHit> {
    match hits.map(Vec::as_slice) {
        Some([hit]) => Some(hit),
        _ => None,
    }
}

/// Rewrites the outpoints that one UTXO proves, and returns the rows that no UTXO proves.
async fn repair_deeds(
    pass: &mut Pass<'_>,
    s: &Successor,
    probed: &Probed,
    failing: &HashSet<&str>,
    out: &mut SuccessorRepair,
) -> Result<Vec<([u8; 32], DeedRow)>> {
    let app = pass.app;
    let mut unproven = Vec::new();
    let targets: Vec<_> = probed.deeds.iter().filter(|(k, _)| failing.contains(deed_id(k).as_str())).collect();
    if targets.is_empty() {
        return Ok(unproven);
    }
    pass.gate().await?;
    let mut conn = app.backends.db.acquire().await?;
    for (key, row) in targets {
        let hits = match row.deed_state(*key) {
            Some(state) => probed.bound.get(&address(app, s.templates.deed.p2sh_spk(&state.encode())?)?.to_string()),
            None => None,
        };
        let landed = match (hits.is_some_and(|h| h.len() > 1), only(hits)) {
            (true, _) => continue,
            (false, Some(h)) => {
                let seen = (&h.txid, h.index, h.amount, h.block_daa_score);
                let landed = db::update_deed_outpoint_if_matches_in(&mut conn, Registry::Successor, key, row, seen).await?;
                out.deeds_rewritten += u64::from(landed);
                landed
            }
            (false, None) => {
                unproven.push((*key, row.clone()));
                continue;
            }
        };
        if !landed {
            log::info!("successor repair: deed {} changed under the audit, so sparing it", hex32(key));
        }
    }
    Ok(unproven)
}

async fn drop_covered_deeds(
    pass: &mut Pass<'_>,
    unproven: &[([u8; 32], DeedRow)],
    live: &[GapState],
    out: &mut SuccessorRepair,
) -> Result<()> {
    let covered: Vec<_> = unproven.iter().filter(|(k, _)| live.iter().any(|g| g.contains(k))).collect();
    if covered.is_empty() {
        return Ok(());
    }
    pass.gate().await?;
    let mut conn = pass.app.backends.db.acquire().await?;
    for (key, row) in covered {
        if db::delete_deed_if_matches_in(&mut conn, Registry::Successor, key, row).await? {
            out.deeds_dropped += 1;
        } else {
            log::info!("successor repair: deed {} changed under the audit, so sparing it", hex32(key));
        }
    }
    Ok(())
}

async fn repair_gaps(
    pass: &mut Pass<'_>,
    s: &Successor,
    probed: &Probed,
    failing: &HashSet<&str>,
    keys: &[[u8; 32]],
    out: &mut SuccessorRepair,
) -> Result<Vec<GapState>> {
    let mut live: Vec<GapState> =
        probed.gaps.iter().filter(|g| !failing.contains(gap_id(&g.state.lo).as_str())).map(|g| g.state).collect();
    let targets: Vec<&SuccessorGap> = probed.gaps.iter().filter(|g| failing.contains(gap_id(&g.state.lo).as_str())).collect();
    if targets.is_empty() {
        return Ok(live);
    }
    let proven = rebuilds(pass, s, probed, &targets, keys).await?;
    let mut rebuilt = HashSet::new();
    pass.gate().await?;
    let mut conn = pass.app.backends.db.acquire().await?;
    for (g, gap) in targets.iter().zip(&proven) {
        let Some(gap) = gap else { continue };
        if db::replace_successor_gap_if_matches(&mut conn, g, gap).await? {
            out.gaps_rebuilt += 1;
            rebuilt.insert(g.state.lo);
            live.push(gap.state);
        } else {
            log::info!("successor repair: gap {} changed under the audit, so sparing it", hex32(&g.state.lo));
        }
    }
    for g in targets.iter().filter(|g| !rebuilt.contains(&g.state.lo)) {
        if live.iter().any(|l| l.contains(&g.state.lo)) && db::delete_successor_gap_if_matches(&mut conn, g).await? {
            out.gaps_dropped += 1;
        }
    }
    Ok(live)
}

/// For each target, the one candidate state whose address holds exactly one successor UTXO.
async fn rebuilds(
    pass: &mut Pass<'_>,
    s: &Successor,
    probed: &Probed,
    targets: &[&SuccessorGap],
    keys: &[[u8; 32]],
) -> Result<Vec<Option<SuccessorGap>>> {
    let app = pass.app;
    let leaves = {
        let mut conn = app.backends.db.acquire().await?;
        db::migration_list(&mut conn).await?.iter().map(dotk_core::v2::Leaf::key).collect::<Vec<_>>()
    };
    let shared: HashSet<([u8; 32], u64)> = probed.gaps.iter().map(|g| (g.state.root, g.state.count)).collect();
    let mut candidates: Vec<(usize, GapState, Address)> = Vec::new();
    for (i, g) in targets.iter().enumerate() {
        for c in gap_candidates(&g.state, keys, &shared, &leaves) {
            candidates.push((i, c, address(app, s.templates.gap.p2sh_spk(&c.encode())?)?));
        }
    }
    pass.gate().await?;
    let addrs: Vec<Address> = candidates.iter().map(|(.., a)| a.clone()).collect();
    let found = bound(s, utxos(pass, &addrs).await?);
    Ok((0..targets.len())
        .map(|i| {
            let proven: Vec<SuccessorGap> = candidates
                .iter()
                .filter(|(j, ..)| *j == i)
                .filter_map(|(_, c, a)| {
                    only(found.get(&a.to_string())).map(|h| SuccessorGap { state: *c, txid: h.txid, index: h.index })
                })
                .collect();
            match proven.as_slice() {
                [gap] => Some(*gap),
                _ => None,
            }
        })
        .collect())
}

/// The states the gap at `row.lo` can hold. Its `hi` is the next deed key, its `root` and `count`
/// are those that every gap shares, and its `next` is `count` outside the frontier. The frontier's
/// `next` counts the leaves at or below its `lo`.
fn gap_candidates(row: &GapState, keys: &[[u8; 32]], shared: &HashSet<([u8; 32], u64)>, leaves: &[[u8; 32]]) -> Vec<GapState> {
    let above = keys.iter().find(|k| **k > row.lo).copied().unwrap_or(KEY_MAX);
    let migrated = leaves.iter().filter(|k| **k <= row.lo).count() as u64;
    let mut out = Vec::new();
    for hi in [row.hi, above] {
        for &(root, count) in shared {
            for next in [row.next, count, migrated] {
                let c = GapState { lo: row.lo, hi, root, count, next };
                if c.lo < c.hi && next <= count && !out.contains(&c) {
                    out.push(c);
                }
            }
        }
    }
    out
}
