//! The successor registry's pass. It runs inside the predecessor's pass, on the same pinned node
//! and behind the same gate, so it never runs while the indexer is behind.

use std::collections::{HashMap, HashSet};

use anyhow::Result;
use kaspa_addresses::Address;
use kaspa_consensus_core::tx::ScriptPublicKey;

use super::selftest::{Pass, ensure_running};
use crate::app::App;
use crate::convert::hex32;
use crate::db;
use crate::model::Registry;
use crate::successor::partition_fault;
use crate::successor::{Successor, SuccessorVerdict};

fn address(app: &App, spk: Vec<u8>) -> Result<Address> {
    kaspa_txscript::extract_script_pub_key_address(&ScriptPublicKey::from_vec(0, spk), app.deployment.prefix)
        .map_err(|e| anyhow::anyhow!("a P2SH script with no address: {e}"))
}

const ATTEMPTS: u32 = 3;

/// A failure must repeat on every attempt, because the stream can move a row mid-probe.
pub(crate) async fn successor_pass(pass: &mut Pass<'_>, s: &Successor) -> Result<SuccessorVerdict> {
    let mut verdict = probe_once(pass, s).await?;
    let mut attempt = 1;
    while !verdict.failing.is_empty() && attempt < ATTEMPTS {
        if !pass.app.progress.sleep(pass.app.deployment.args.selftest_confirm_delay).await {
            return Err(super::selftest::ShuttingDown.into());
        }
        attempt += 1;
        let again = probe_once(pass, s).await?;
        let failing: Vec<String> = again.failing.iter().filter(|f| verdict.failing.contains(f)).cloned().collect();
        verdict = SuccessorVerdict { failing, ..again };
    }
    drop_refuted_commits(pass, &mut verdict).await?;
    verdict.proven = verdict.partition.is_none() && verdict.failing.iter().all(|f| f.starts_with("commit:"));
    Ok(verdict)
}

async fn drop_refuted_commits(pass: &mut Pass<'_>, verdict: &mut SuccessorVerdict) -> Result<()> {
    let refuted: HashSet<&String> = verdict.failing.iter().filter(|f| f.starts_with("commit:")).collect();
    if refuted.is_empty() {
        return Ok(());
    }
    pass.gate().await?;
    let mut conn = pass.app.backends.db.acquire().await?;
    for c in db::all_commits(&mut conn).await? {
        if refuted.contains(&format!("commit:{}:{}", hex32(&c.txid), c.idx)) && db::delete_commit_if_matches(&mut conn, &c).await? {
            verdict.commits_dropped += 1;
        }
    }
    Ok(())
}

async fn probe_once(pass: &mut Pass<'_>, s: &Successor) -> Result<SuccessorVerdict> {
    let app = pass.app;
    pass.gate().await?;
    let mut conn = app.backends.db.acquire().await?;
    let gaps = db::all_successor_gaps(&mut conn).await?;
    let deeds = db::all_deeds_in(&mut conn, Registry::Successor).await?;
    let commits = db::all_commits(&mut conn).await?;
    drop(conn);

    let mut broken = Vec::new();
    let mut wanted: Vec<(String, Address, ([u8; 32], u32), bool)> = Vec::new();
    for g in &gaps {
        let spk = s.templates.gap.p2sh_spk(&g.state.encode())?;
        wanted.push((format!("gap:{}", hex32(&g.state.lo)), address(app, spk)?, (g.txid, g.index), true));
    }
    for (key, row) in &deeds {
        let id = format!("deed:{}", hex32(key));
        let (Some(state), Some(txid), Some(index)) = (row.deed_state(*key), row.outpoint_txid, row.outpoint_index) else {
            broken.push(id);
            continue;
        };
        wanted.push((id, address(app, s.templates.deed.p2sh_spk(&state.encode())?)?, (txid, index), true));
    }
    for c in &commits {
        let state = dotk_core::v2::CommitState {
            commitment: c.commitment,
            funder: dotk_core::v2::commit::funder_hash(&c.funder_spk),
            registry: s.covenant_id,
        };
        wanted.push((
            format!("commit:{}:{}", hex32(&c.txid), c.idx),
            address(app, s.templates.commit_spk(&state)?)?,
            (c.txid, c.idx),
            false,
        ));
    }

    let addrs: Vec<Address> = wanted.iter().map(|w| w.1.clone()).collect();
    let mut found: HashMap<([u8; 32], u32), (String, Option<String>)> = HashMap::new();
    let chunk = usize::try_from(app.deployment.args.selftest_probe_chunk)?;
    for part in addrs.chunks(chunk) {
        ensure_running(&app.progress)?;
        for hit in pass.node.utxos_by_addresses(part).await? {
            found.insert((hit.txid, hit.index), (hit.address, hit.covenant_id));
        }
    }
    let mut failing: Vec<String> = wanted
        .iter()
        .filter(|(_, addr, outpoint, bound)| match found.get(outpoint) {
            Some((at, cid)) => *at != addr.to_string() || (*bound && cid.as_deref() != Some(s.covenant_id_hex())),
            None => true,
        })
        .map(|w| w.0.clone())
        .collect();
    failing.extend(broken);

    let keys: Vec<[u8; 32]> = deeds.iter().map(|(k, _)| *k).collect();
    let states: Vec<_> = gaps.iter().map(|g| g.state).collect();
    let partition = partition_fault(&states, &keys);
    Ok(SuccessorVerdict {
        proven: false,
        finished_ms: App::now_ms(),
        gaps_checked: gaps.len() as u64,
        deeds_checked: deeds.len() as u64,
        commits_checked: commits.len() as u64,
        failing,
        commits_dropped: 0,
        partition,
    })
}
