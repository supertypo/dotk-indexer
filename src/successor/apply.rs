//! Applies and undoes the successor registry's events and the commit catalogue. Each event
//! journals its pre-images, so undo restores them in reverse.

use std::collections::HashSet;

use anyhow::{Context, Result, bail, ensure};
use dotk_core::cards;
use dotk_core::state::{DeedState, OwnerType, ZERO32};
use dotk_core::v2::commit::{CommitPayload, funder_hash};
use dotk_core::v2::{CommitState, GapState, RegistryOp};
use serde::{Deserialize, Serialize};
use sqlx::PgConnection;

use super::Successor;
use super::list::build_list;
use crate::chain::{AcceptedTx, ChainBlock};
use crate::convert::hex32;
use crate::db::{self, CommitRow, SuccessorGap};
use crate::model::{CardChange, CardRow, DeedRow, HistoryOp, HistoryRow, Registry};

/// Set once the pipeline has applied a block below the cutoff, so a crossing it sees later is
/// the real one.
pub const VAR_PRE_CUTOFF: &str = "successor_pre_cutoff";
/// `built`, `imported`, or why the indexer holds no list.
pub const VAR_MIGRATION_LIST: &str = "migration_list";

/// The last block that a run with the successor applied. A run without it leaves this behind.
pub const VAR_SUCCESSOR_CHECKPOINT: &str = "successor_checkpoint";

const LIST_SEQ: i32 = -1;

#[derive(Debug, Clone, Serialize, Deserialize)]
enum Undo {
    Deed { key: [u8; 32], prev: Option<DeedRow> },
    Gap { lo: [u8; 32], prev: Option<SuccessorGap> },
    Commit { txid: [u8; 32], idx: u32, prev: Option<CommitRow> },
    CardMinted { txid: [u8; 32], idx: u32 },
    List,
}

/// Refuses a database whose successor rows or list are not the ones of this successor up to
/// `start`. Both faults look healthy afterwards, and the list can then name a former owner.
pub async fn check_database(conn: &mut PgConnection, s: &Successor, start: &[u8; 32]) -> Result<()> {
    if let Some(id) = db::get_var(conn, crate::snapshot::VAR_SUCCESSOR).await?
        && id != s.covenant_id_hex()
        && db::get_var(conn, VAR_MIGRATION_LIST).await?.is_some()
    {
        bail!(
            "this database holds the migration list of the successor {id}, and the manifest names {}. \
             Restore a dump from before the cutoff of {id}",
            s.covenant_id_hex()
        );
    }
    if let Some(at) = db::get_var(conn, VAR_SUCCESSOR_CHECKPOINT).await?
        && at != hex32(start)
    {
        bail!(
            "this database followed the chain past block {at} without a successor manifest, so it misses successor blocks. \
             Restore a dump from before that run"
        );
    }
    Ok(())
}

/// Captures the migration list before the first block at or past the cutoff applies, so the
/// list is the predecessor's state after every block below it.
pub async fn before_block(conn: &mut PgConnection, s: &Successor, block: &ChainBlock) -> Result<()> {
    if block.daa_score < s.genesis.params.cutoff_daa {
        if db::get_var(conn, VAR_PRE_CUTOFF).await?.is_none() {
            db::set_var(conn, VAR_PRE_CUTOFF, "1").await?;
        }
        return Ok(());
    }
    if db::get_var(conn, VAR_MIGRATION_LIST).await?.is_some() || db::successor_event_exists(conn, &block.hash, LIST_SEQ).await? {
        return Ok(());
    }
    let status = if db::get_var(conn, VAR_PRE_CUTOFF).await?.is_none() {
        "unavailable: the indexer began past the cutoff and imported no list".to_string()
    } else {
        match build_list(conn, &s.sellers).await? {
            Ok(leaves) => {
                db::write_migration_list(conn, &leaves).await?;
                log::info!("built the migration list at the cutoff: {} names", leaves.len());
                "built".to_string()
            }
            Err(why) => {
                log::error!("no migration list at the cutoff: {why}");
                format!("unavailable: {why}")
            }
        }
    };
    db::set_var(conn, VAR_MIGRATION_LIST, &status).await?;
    journal(conn, block, LIST_SEQ, &[Undo::List]).await
}

async fn journal(conn: &mut PgConnection, block: &ChainBlock, seq: i32, undo: &[Undo]) -> Result<()> {
    let text = serde_json::to_string(undo).context("serializing a successor journal entry")?;
    db::append_successor_event(conn, &block.hash, seq, block.blue_score, &text).await
}

pub type JournaledRows = (Vec<([u8; 32], DeedRow)>, Vec<SuccessorGap>);

/// The deed and gap rows that a journal entry restores, so an importer can check them.
pub fn journaled_rows(text: &str) -> Result<JournaledRows> {
    let undo: Vec<Undo> = serde_json::from_str(text).context("a successor journal entry")?;
    let mut deeds = Vec::new();
    let mut gaps = Vec::new();
    for u in undo {
        match u {
            Undo::Deed { key, prev: Some(row) } => deeds.push((key, row)),
            Undo::Gap { prev: Some(gap), .. } => gaps.push(gap),
            _ => {}
        }
    }
    Ok((deeds, gaps))
}

/// The deed keys and the gap `lo`s that events above `blue_score` wrote.
pub async fn touched_since(conn: &mut PgConnection, blue_score: u64) -> Result<(HashSet<[u8; 32]>, HashSet<[u8; 32]>)> {
    let mut deeds = HashSet::new();
    let mut gaps = HashSet::new();
    for text in db::successor_events_since(conn, blue_score).await? {
        for u in serde_json::from_str::<Vec<Undo>>(&text).context("a successor journal entry")? {
            match u {
                Undo::Deed { key, .. } => drop(deeds.insert(key)),
                Undo::Gap { lo, .. } => drop(gaps.insert(lo)),
                Undo::Commit { .. } | Undo::CardMinted { .. } | Undo::List => {}
            }
        }
    }
    Ok((deeds, gaps))
}

pub async fn undo_block(conn: &mut PgConnection, block_hash: &[u8; 32]) -> Result<u32> {
    let entries = db::successor_events_for_block_desc(conn, block_hash).await?;
    let n = u32::try_from(entries.len()).context("a block journals more than u32::MAX successor events")?;
    for text in entries {
        let undo: Vec<Undo> = serde_json::from_str(&text).context("a successor journal entry")?;
        for u in undo.into_iter().rev() {
            match u {
                Undo::Deed { key, prev: Some(row) } => db::upsert_deed_in(conn, Registry::Successor, &key, &row).await?,
                Undo::Deed { key, prev: None } => db::delete_deed_in(conn, Registry::Successor, &key).await?,
                Undo::Gap { prev: Some(gap), .. } => db::upsert_successor_gap(conn, &gap).await?,
                Undo::Gap { lo, prev: None } => db::delete_successor_gap(conn, &lo).await?,
                Undo::Commit { prev: Some(c), .. } => db::upsert_commit(conn, &c).await?,
                Undo::Commit { txid, idx, prev: None } => db::delete_commit(conn, &txid, idx).await?,
                Undo::CardMinted { txid, idx } => db::delete_card(conn, &txid, idx).await?,
                Undo::List => {
                    db::delete_migration_list(conn).await?;
                    sqlx::query("DELETE FROM vars WHERE key = $1").bind(VAR_MIGRATION_LIST).execute(&mut *conn).await?;
                }
            }
        }
    }
    if n > 0 {
        db::delete_successor_events_for_block(conn, block_hash).await?;
        db::delete_history_for_block(conn, block_hash).await?;
    }
    Ok(n)
}

/// One transaction's writes, gathered before any is made, so a refused transaction writes
/// nothing.
#[derive(Default)]
struct Writes {
    deeds: Vec<([u8; 32], Option<DeedRow>)>,
    gaps_put: Vec<SuccessorGap>,
    gaps_del: Vec<[u8; 32]>,
    history: Option<(HistoryOp, [u8; 32], Option<DeedRow>)>,
    card: Option<CardRow>,
}

/// Applies a block's successor transactions and commits after the predecessor's events. Returns
/// the number of journal entries.
pub async fn after_block(conn: &mut PgConnection, s: &Successor, block: &ChainBlock) -> Result<u32> {
    let mut seq = 0i32;
    // One query each for the whole block, because most transactions on the network touch neither.
    let journaled = db::successor_event_seqs(conn, &block.hash).await?;
    let spent: Vec<_> = block.txs.iter().flat_map(|tx| tx.spent.iter().copied()).collect();
    let mut commits = db::commits_among(conn, &spent).await?;
    for tx in &block.txs {
        if journaled.contains(&seq) {
            seq += 1;
            continue;
        }
        let mut undo = Vec::new();
        spend_commits(conn, tx, &commits, &mut undo).await?;
        add_commits(conn, s, block, tx, &mut undo).await?;
        commits.extend(undo.iter().filter_map(|u| match u {
            Undo::Commit { txid, idx, .. } if *txid == tx.txid => Some((*txid, *idx)),
            _ => None,
        }));
        let mut history = None;
        if tx.lineage.as_deref() == Some(s.covenant_id_hex()) {
            let writes = derive(s, block, tx).with_context(|| format!("successor transaction {}", hex32(&tx.txid)))?;
            history = write(conn, writes, block.blue_score, &mut undo).await?;
        }
        if undo.is_empty() {
            continue;
        }
        journal(conn, block, seq, &undo).await?;
        if let Some(change) = history {
            db::append_history(conn, &history_row(block, tx, seq, change)).await?;
        }
        seq += 1;
    }
    u32::try_from(seq).context("successor event count")
}

fn history_row(block: &ChainBlock, tx: &AcceptedTx, seq: i32, (op, key, state, card): HistoryWrite) -> HistoryRow {
    HistoryRow {
        key,
        registry: Registry::Successor,
        op,
        seq,
        blue_score: block.blue_score,
        daa_score: block.daa_score,
        block_time: block.timestamp,
        block_hash: block.hash,
        txid: tx.txid,
        state,
        card,
        payload: Some(tx.payload.clone()),
    }
}

async fn spend_commits(
    conn: &mut PgConnection,
    tx: &AcceptedTx,
    commits: &HashSet<([u8; 32], u32)>,
    undo: &mut Vec<Undo>,
) -> Result<()> {
    for &(txid, idx) in tx.spent.iter().filter(|outpoint| commits.contains(outpoint)) {
        if let Some(prev) = db::get_commit(conn, &txid, idx).await? {
            db::delete_commit(conn, &txid, idx).await?;
            undo.push(Undo::Commit { txid, idx, prev: Some(prev) });
        }
    }
    Ok(())
}

/// A payload that does not decode carries no commit that a wallet can rebuild, so it lists none.
async fn add_commits(conn: &mut PgConnection, s: &Successor, block: &ChainBlock, tx: &AcceptedTx, undo: &mut Vec<Undo>) -> Result<()> {
    let payload = match CommitPayload::decode(&tx.payload) {
        Ok(Some(p)) => p,
        Ok(None) => return Ok(()),
        Err(e) => {
            log::debug!("transaction {} carries a malformed commit payload: {e}", hex32(&tx.txid));
            return Ok(());
        }
    };
    let state = CommitState { commitment: payload.commitment, funder: funder_hash(&payload.funder_spk), registry: s.covenant_id };
    let spk = s.templates.commit_spk(&state)?;
    for (i, (value, out)) in tx.outputs.iter().enumerate() {
        if *out != spk || *value < s.genesis.params.commit_stake {
            continue;
        }
        let idx = u32::try_from(i)?;
        let prev = db::get_commit(conn, &tx.txid, idx).await?;
        let row = CommitRow {
            txid: tx.txid,
            idx,
            commitment: payload.commitment,
            funder_spk: payload.funder_spk.clone(),
            value: *value,
            accepted_daa: block.daa_score,
        };
        db::upsert_commit(conn, &row).await?;
        undo.push(Undo::Commit { txid: tx.txid, idx, prev });
    }
    Ok(())
}

fn gap_spk(s: &Successor, g: &GapState) -> Result<Vec<u8>> {
    s.templates.gap.p2sh_spk(&g.encode())
}

fn deed_spk(s: &Successor, d: &DeedState) -> Result<Vec<u8>> {
    s.templates.deed.p2sh_spk(&d.encode())
}

/// The output at `idx` must pay to `spk`, or the transaction is not the one that the decoded
/// spend describes.
fn output(tx: &AcceptedTx, idx: usize, spk: &[u8], what: &str) -> Result<u64> {
    let (value, out) = tx.outputs.get(idx).with_context(|| format!("no output {idx} for the {what}"))?;
    ensure!(out == spk, "output {idx} does not pay to the {what} that the spend derives");
    Ok(*value)
}

fn active_row(d: &DeedState, outpoint: ([u8; 32], u32), value: u64, accepted_daa: Option<u64>) -> Result<DeedRow> {
    let name = dotk_core::names::name_from_padded(&d.name).map_err(anyhow::Error::msg)?;
    Ok(DeedRow { accepted_daa, ..DeedRow::active(name, d.owner_type as u8, d.owner, outpoint, value) })
}

/// Derives every write from the decoded spend, and checks each one against the output that
/// consensus accepted. A mismatch stops the batch, because the indexer then holds a decoder or a
/// manifest that disagrees with the chain.
fn derive(s: &Successor, block: &ChainBlock, tx: &AcceptedTx) -> Result<Writes> {
    let d = Derive { s, tx, daa: block.daa_score };
    let mut w = Writes::default();
    let Some(op) = s.templates.classify(&tx.sig_scripts).map_err(anyhow::Error::msg)? else {
        w.gaps_put.push(d.gap_at(s.templates.genesis_gap(), 0).context("a bound transaction that is no registry spend")?);
        return Ok(w);
    };
    match op {
        RegistryOp::SetRoot { gap, root, count } => w.gaps_put.push(d.gap_at(GapState { root, count, next: 0, ..gap }, 0)?),
        RegistryOp::Migrate { gap, leaf } => d.migrate(&mut w, gap, &leaf)?,
        RegistryOp::Register { gap, name, owner_type, owner, card_hash, .. } => {
            d.register(&mut w, gap, &name, owner_type, owner, card_hash != ZERO32)?;
        }
        RegistryOp::Transfer { spent, new_owner_type, new_owner } => {
            let deed = DeedState { owner_type: new_owner_type, owner: new_owner, ..spent };
            let value = output(tx, 0, &deed_spk(s, &deed)?, "deed")?;
            // A name that a covenant holds carries no records.
            let holds = new_owner_type != OwnerType::CovenantId;
            if holds && cards::verify_mint_tx(Some((spent.owner_type, spent.owner)), &deed, &tx.sig_scripts).is_ok() {
                w.card = card_mint(tx, &spent.key);
            } else if matches!(cards::decode_payload(&tx.payload), Ok(Some(_))) {
                log::warn!("successor transfer {} declares a card that the rules refuse, ignored", hex32(&tx.txid));
            }
            let row = active_row(&deed, (tx.txid, 0), value, None)?;
            w.history = Some((HistoryOp::Transfer, spent.key, Some(row.clone())));
            w.deeds.push((spent.key, Some(row)));
        }
        RegistryOp::Release { pred, dying, succ } => {
            w.gaps_put.push(d.gap_at(GapState { hi: succ.hi, ..pred }, 0)?);
            w.gaps_del.push(succ.lo);
            w.history = Some((HistoryOp::Release, dying.key, None));
            w.deeds.push((dying.key, None));
        }
    }
    Ok(w)
}

struct Derive<'a> {
    s: &'a Successor,
    tx: &'a AcceptedTx,
    daa: u64,
}

impl Derive<'_> {
    fn gap_at(&self, state: GapState, idx: usize) -> Result<SuccessorGap> {
        output(self.tx, idx, &gap_spk(self.s, &state)?, "gap")?;
        Ok(SuccessorGap { state, txid: self.tx.txid, index: u32::try_from(idx)? })
    }

    fn migrate(&self, w: &mut Writes, gap: GapState, leaf: &dotk_core::v2::Leaf) -> Result<()> {
        let key = leaf.key();
        let deed = dotk_core::v2::Templates::deed_of_leaf(leaf);
        let value = output(self.tx, 1, &deed_spk(self.s, &deed)?, "deed")?;
        w.gaps_put.push(self.gap_at(GapState { hi: key, next: gap.count, ..gap }, 0)?);
        w.gaps_put.push(self.gap_at(GapState { lo: key, next: gap.next + 1, ..gap }, 2)?);
        let row = active_row(&deed, (self.tx.txid, 1), value, Some(self.daa))?;
        w.history = Some((HistoryOp::Migrate, key, Some(row.clone())));
        w.deeds.push((key, Some(row)));
        Ok(())
    }

    fn register(
        &self,
        w: &mut Writes,
        gap: GapState,
        name: &str,
        owner_type: OwnerType,
        owner: [u8; 32],
        has_card: bool,
    ) -> Result<()> {
        let key = dotk_core::names::key_of(name);
        let deed = DeedState::active(key, owner_type, owner, dotk_core::names::padded_name(name));
        let value = output(self.tx, 0, &deed_spk(self.s, &deed)?, "deed")?;
        let first_gap = if has_card { 2 } else { 1 };
        w.gaps_put.push(self.gap_at(GapState { hi: key, ..gap }, first_gap)?);
        w.gaps_put.push(self.gap_at(GapState { lo: key, ..gap }, first_gap + 1)?);
        if has_card {
            w.card = card_mint(self.tx, &key);
        }
        let row = active_row(&deed, (self.tx.txid, 0), value, Some(self.daa))?;
        w.history = Some((HistoryOp::Activate, key, Some(row.clone())));
        w.deeds.push((key, Some(row)));
        Ok(())
    }
}

/// A card that fails to decode or to match its output is skipped, and the spend stands.
fn card_mint(tx: &AcceptedTx, key: &[u8; 32]) -> Option<CardRow> {
    let mint = match cards::decode_payload(&tx.payload) {
        Ok(Some(m)) => m,
        Ok(None) => return None,
        Err(e) => {
            log::warn!("successor transaction {} carries a malformed card payload: {e}", hex32(&tx.txid));
            return None;
        }
    };
    let (value, spk) = tx.outputs.get(1)?;
    (mint.state.key == *key && *spk == mint.state.spk()).then_some(CardRow {
        txid: tx.txid,
        idx: 1,
        state: mint.state,
        blob: mint.blob,
        value: *value,
        swept_at: None,
    })
}

type HistoryWrite = (HistoryOp, [u8; 32], Option<DeedRow>, CardChange);

async fn write_gaps(conn: &mut PgConnection, w: &Writes, undo: &mut Vec<Undo>) -> Result<()> {
    for lo in &w.gaps_del {
        let prev = db::get_successor_gap(conn, lo).await?;
        if prev.is_none() {
            bail!("the spent gap at {} is not in the table", hex32(lo));
        }
        db::delete_successor_gap(conn, lo).await?;
        undo.push(Undo::Gap { lo: *lo, prev });
    }
    for gap in &w.gaps_put {
        let prev = db::get_successor_gap(conn, &gap.state.lo).await?;
        db::upsert_successor_gap(conn, gap).await?;
        undo.push(Undo::Gap { lo: gap.state.lo, prev });
    }
    Ok(())
}

/// `blue_score` is the block's. The predecessor's pass over the same block already stamped the
/// card that this transaction sweeps.
async fn write(conn: &mut PgConnection, w: Writes, blue_score: u64, undo: &mut Vec<Undo>) -> Result<Option<HistoryWrite>> {
    write_gaps(conn, &w, undo).await?;
    let mut card_before = false;
    let mut written: Option<DeedRow> = None;
    for (key, row) in &w.deeds {
        let prev = db::get_deed_in(conn, Registry::Successor, key).await?;
        if let Some(p) = &prev
            && let Some(txid) = p.outpoint_txid
        {
            card_before = db::get_card(conn, &txid, 1)
                .await?
                .is_some_and(|c| c.state.key == *key && c.swept_at.is_none_or(|at| at >= blue_score));
        }
        match row {
            Some(r) => {
                let mut r = r.clone();
                r.accepted_daa = r.accepted_daa.or_else(|| prev.as_ref().and_then(|p| p.accepted_daa));
                db::upsert_deed_in(conn, Registry::Successor, key, &r).await?;
                written = Some(r);
            }
            None => db::delete_deed_in(conn, Registry::Successor, key).await?,
        }
        undo.push(Undo::Deed { key: *key, prev });
    }
    if let Some(card) = &w.card
        && db::insert_card_if_absent(conn, card).await?
    {
        undo.push(Undo::CardMinted { txid: card.txid, idx: card.idx });
    }
    Ok(w.history.map(|(op, key, state)| (op, key, state.and(written), CardChange::of(card_before, w.card.is_some()))))
}
