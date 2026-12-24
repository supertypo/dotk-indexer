//! The successor registry's gaps, the commit catalogue, the migration list and their journal.

use std::collections::HashSet;

use anyhow::Result;
use dotk_core::state::OwnerType;
use dotk_core::v2::{GapState, Leaf};
use serde::{Deserialize, Serialize};
use sqlx::{PgConnection, Row};

use super::key32;
use crate::convert::{sql_i32, sql_i64, sql_u8, sql_u32, sql_u64};
use crate::model::{DeedRow, Registry};
use crate::successor::Owner;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct SuccessorGap {
    pub state: GapState,
    pub txid: [u8; 32],
    pub index: u32,
}

/// A live commit, keyed by its outpoint. `funder_spk` is versioned, as the payload carries it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommitRow {
    pub txid: [u8; 32],
    pub idx: u32,
    pub commitment: [u8; 32],
    pub funder_spk: Vec<u8>,
    pub value: u64,
    pub accepted_daa: u64,
}

fn gap_from_pg(r: &sqlx::postgres::PgRow) -> Result<SuccessorGap> {
    Ok(SuccessorGap {
        state: GapState {
            lo: key32(r.try_get("lo")?, "gap lo")?,
            hi: key32(r.try_get("hi")?, "gap hi")?,
            root: key32(r.try_get("root")?, "gap root")?,
            count: sql_u64(r.try_get("count")?)?,
            next: sql_u64(r.try_get("next")?)?,
        },
        txid: key32(r.try_get("outpoint_txid")?, "gap txid")?,
        index: sql_u32(r.try_get("outpoint_index")?)?,
    })
}

pub async fn get_successor_gap(conn: &mut PgConnection, lo: &[u8; 32]) -> Result<Option<SuccessorGap>> {
    let row = sqlx::query("SELECT * FROM successor_gaps WHERE lo = $1").bind(lo.as_slice()).fetch_optional(conn).await?;
    row.map(|r| gap_from_pg(&r)).transpose()
}

pub async fn top_successor_gap(conn: &mut PgConnection) -> Result<Option<SuccessorGap>> {
    let row = sqlx::query("SELECT * FROM successor_gaps WHERE hi = $1")
        .bind(dotk_core::registry::KEY_MAX.as_slice())
        .fetch_optional(conn)
        .await?;
    row.map(|r| gap_from_pg(&r)).transpose()
}

pub async fn all_successor_gaps(conn: &mut PgConnection) -> Result<Vec<SuccessorGap>> {
    let rows = sqlx::query("SELECT * FROM successor_gaps ORDER BY lo").fetch_all(conn).await?;
    rows.iter().map(gap_from_pg).collect()
}

/// The successor rows that answer a key lookup: the deed at `key`, the gap with the greatest `lo`
/// below it, and the gap that starts at it.
#[derive(Debug)]
pub struct SuccessorNeighborhood {
    pub at: Option<DeedRow>,
    pub below: Option<SuccessorGap>,
    pub from: Option<SuccessorGap>,
}

/// Repeatable read, so the deed and its gaps come from one committed state.
pub async fn successor_neighborhood(conn: &mut PgConnection, key: &[u8; 32]) -> Result<SuccessorNeighborhood> {
    let mut tx = super::begin_repeatable_read(conn).await?;
    let at = super::get_deed_in(&mut tx, Registry::Successor, key).await?;
    let below = sqlx::query("SELECT * FROM successor_gaps WHERE lo < $1 ORDER BY lo DESC LIMIT 1")
        .bind(key.as_slice())
        .fetch_optional(&mut *tx)
        .await?;
    let from = sqlx::query("SELECT * FROM successor_gaps WHERE lo = $1").bind(key.as_slice()).fetch_optional(&mut *tx).await?;
    tx.commit().await?;
    Ok(SuccessorNeighborhood {
        at,
        below: below.map(|r| gap_from_pg(&r)).transpose()?,
        from: from.map(|r| gap_from_pg(&r)).transpose()?,
    })
}

/// A repair write. It lands only while the row still holds the image the probe judged.
pub async fn replace_successor_gap_if_matches(conn: &mut PgConnection, expected: &SuccessorGap, gap: &SuccessorGap) -> Result<bool> {
    anyhow::ensure!(expected.state.lo == gap.state.lo, "a gap keeps its lo");
    let res = sqlx::query(
        "UPDATE successor_gaps SET hi = $8, root = $9, count = $10, next = $11, outpoint_txid = $12, outpoint_index = $13 \
         WHERE lo = $1 AND hi = $2 AND root = $3 AND count = $4 AND next = $5 AND outpoint_txid = $6 AND outpoint_index = $7",
    );
    let res = bind_gap(res, expected)?
        .bind(gap.state.hi.as_slice().to_vec())
        .bind(gap.state.root.as_slice().to_vec())
        .bind(sql_i64(gap.state.count)?)
        .bind(sql_i64(gap.state.next)?)
        .bind(gap.txid.as_slice().to_vec())
        .bind(sql_i32(gap.index)?)
        .execute(conn)
        .await?;
    Ok(res.rows_affected() > 0)
}

pub async fn delete_successor_gap_if_matches(conn: &mut PgConnection, expected: &SuccessorGap) -> Result<bool> {
    let res = sqlx::query(
        "DELETE FROM successor_gaps \
         WHERE lo = $1 AND hi = $2 AND root = $3 AND count = $4 AND next = $5 AND outpoint_txid = $6 AND outpoint_index = $7",
    );
    Ok(bind_gap(res, expected)?.execute(conn).await?.rows_affected() > 0)
}

/// `$1`..`$7` bind the row's columns.
fn bind_gap<'q>(
    q: sqlx::query::Query<'q, sqlx::Postgres, sqlx::postgres::PgArguments>,
    g: &SuccessorGap,
) -> Result<sqlx::query::Query<'q, sqlx::Postgres, sqlx::postgres::PgArguments>> {
    Ok(q.bind(g.state.lo.to_vec())
        .bind(g.state.hi.to_vec())
        .bind(g.state.root.to_vec())
        .bind(sql_i64(g.state.count)?)
        .bind(sql_i64(g.state.next)?)
        .bind(g.txid.to_vec())
        .bind(sql_i32(g.index)?))
}

pub async fn upsert_successor_gap(conn: &mut PgConnection, gap: &SuccessorGap) -> Result<()> {
    sqlx::query(
        "INSERT INTO successor_gaps (lo, hi, root, count, next, outpoint_txid, outpoint_index) VALUES ($1, $2, $3, $4, $5, $6, $7) \
         ON CONFLICT (lo) DO UPDATE SET hi = $2, root = $3, count = $4, next = $5, outpoint_txid = $6, outpoint_index = $7",
    )
    .bind(gap.state.lo.as_slice())
    .bind(gap.state.hi.as_slice())
    .bind(gap.state.root.as_slice())
    .bind(sql_i64(gap.state.count)?)
    .bind(sql_i64(gap.state.next)?)
    .bind(gap.txid.as_slice())
    .bind(sql_i32(gap.index)?)
    .execute(conn)
    .await?;
    Ok(())
}

pub async fn delete_successor_gap(conn: &mut PgConnection, lo: &[u8; 32]) -> Result<()> {
    sqlx::query("DELETE FROM successor_gaps WHERE lo = $1").bind(lo.as_slice()).execute(conn).await?;
    Ok(())
}

fn commit_from_pg(r: &sqlx::postgres::PgRow) -> Result<CommitRow> {
    Ok(CommitRow {
        txid: key32(r.try_get("txid")?, "commit txid")?,
        idx: sql_u32(r.try_get("idx")?)?,
        commitment: key32(r.try_get("commitment")?, "commitment")?,
        funder_spk: r.try_get("funder_spk")?,
        value: sql_u64(r.try_get("value")?)?,
        accepted_daa: sql_u64(r.try_get("accepted_daa")?)?,
    })
}

pub async fn get_commit(conn: &mut PgConnection, txid: &[u8; 32], idx: u32) -> Result<Option<CommitRow>> {
    let row = sqlx::query("SELECT * FROM commits WHERE txid = $1 AND idx = $2")
        .bind(txid.as_slice())
        .bind(sql_i32(idx)?)
        .fetch_optional(conn)
        .await?;
    row.map(|r| commit_from_pg(&r)).transpose()
}

pub async fn upsert_commit(conn: &mut PgConnection, c: &CommitRow) -> Result<()> {
    sqlx::query(
        "INSERT INTO commits (txid, idx, commitment, funder_spk, value, accepted_daa) VALUES ($1, $2, $3, $4, $5, $6) \
         ON CONFLICT (txid, idx) DO UPDATE SET commitment = $3, funder_spk = $4, value = $5, accepted_daa = $6",
    )
    .bind(c.txid.as_slice())
    .bind(sql_i32(c.idx)?)
    .bind(c.commitment.as_slice())
    .bind(&c.funder_spk)
    .bind(sql_i64(c.value)?)
    .bind(sql_i64(c.accepted_daa)?)
    .execute(conn)
    .await?;
    Ok(())
}

pub async fn delete_commit(conn: &mut PgConnection, txid: &[u8; 32], idx: u32) -> Result<()> {
    sqlx::query("DELETE FROM commits WHERE txid = $1 AND idx = $2").bind(txid.as_slice()).bind(sql_i32(idx)?).execute(conn).await?;
    Ok(())
}

/// A repair write. The stream can have replaced the row since the probe read it.
pub async fn delete_commit_if_matches(conn: &mut PgConnection, c: &CommitRow) -> Result<bool> {
    let res = sqlx::query("DELETE FROM commits WHERE txid = $1 AND idx = $2 AND commitment = $3 AND funder_spk = $4 AND value = $5")
        .bind(c.txid.as_slice())
        .bind(sql_i32(c.idx)?)
        .bind(c.commitment.as_slice())
        .bind(&c.funder_spk)
        .bind(sql_i64(c.value)?)
        .execute(conn)
        .await?;
    Ok(res.rows_affected() > 0)
}

pub async fn commits_by_funder(conn: &mut PgConnection, funder_spk: &[u8]) -> Result<Vec<CommitRow>> {
    let rows = sqlx::query("SELECT * FROM commits WHERE funder_spk = $1 ORDER BY accepted_daa, txid, idx")
        .bind(funder_spk)
        .fetch_all(conn)
        .await?;
    rows.iter().map(commit_from_pg).collect()
}

pub async fn all_commits(conn: &mut PgConnection) -> Result<Vec<CommitRow>> {
    let rows = sqlx::query("SELECT * FROM commits ORDER BY txid, idx").fetch_all(conn).await?;
    rows.iter().map(commit_from_pg).collect()
}

pub async fn migration_list(conn: &mut PgConnection) -> Result<Vec<Leaf>> {
    let rows = sqlx::query("SELECT name, owner_type, owner FROM migration_list ORDER BY idx").fetch_all(conn).await?;
    rows.iter()
        .map(|r| {
            let ot = sql_u8(r.try_get("owner_type")?)?;
            let owner_type = OwnerType::from_byte(ot).ok_or_else(|| anyhow::anyhow!("unknown owner type {ot}"))?;
            Leaf::new(r.try_get("name")?, owner_type, key32(r.try_get("owner")?, "leaf owner")?).map_err(anyhow::Error::msg)
        })
        .collect()
}

pub async fn write_migration_list(conn: &mut PgConnection, leaves: &[Leaf]) -> Result<()> {
    delete_migration_list(conn).await?;
    for (i, leaf) in leaves.iter().enumerate() {
        sqlx::query("INSERT INTO migration_list (idx, name, owner_type, owner) VALUES ($1, $2, $3, $4)")
            .bind(i32::try_from(i)?)
            .bind(&leaf.name)
            .bind(i16::from(leaf.owner_type as u8))
            .bind(leaf.owner.as_slice())
            .execute(&mut *conn)
            .await?;
    }
    Ok(())
}

pub async fn delete_migration_list(conn: &mut PgConnection) -> Result<()> {
    sqlx::query("DELETE FROM migration_list").execute(conn).await?;
    Ok(())
}

/// A journal entry of the successor registry: the pre-images that undo restores, in write order.
pub async fn append_successor_event(
    conn: &mut PgConnection,
    block_hash: &[u8; 32],
    seq: i32,
    blue_score: u64,
    undo: &str,
) -> Result<()> {
    sqlx::query("INSERT INTO successor_events (block_hash, seq, blue_score, undo) VALUES ($1, $2, $3, $4)")
        .bind(block_hash.as_slice())
        .bind(seq)
        .bind(sql_i64(blue_score)?)
        .bind(undo)
        .execute(conn)
        .await?;
    Ok(())
}

pub async fn successor_event_exists(conn: &mut PgConnection, block_hash: &[u8; 32], seq: i32) -> Result<bool> {
    Ok(sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM successor_events WHERE block_hash = $1 AND seq = $2)")
        .bind(block_hash.as_slice())
        .bind(seq)
        .fetch_one(conn)
        .await?)
}

pub async fn successor_event_seqs(conn: &mut PgConnection, block_hash: &[u8; 32]) -> Result<HashSet<i32>> {
    let seqs: Vec<i32> = sqlx::query_scalar("SELECT seq FROM successor_events WHERE block_hash = $1")
        .bind(block_hash.as_slice())
        .fetch_all(conn)
        .await?;
    Ok(seqs.into_iter().collect())
}

/// The outpoints of `spent` that hold a catalogued commit.
pub async fn commits_among(conn: &mut PgConnection, spent: &[([u8; 32], u32)]) -> Result<HashSet<([u8; 32], u32)>> {
    if spent.is_empty() {
        return Ok(HashSet::new());
    }
    let txids: Vec<&[u8]> = spent.iter().map(|(txid, _)| txid.as_slice()).collect();
    let rows = sqlx::query("SELECT txid, idx FROM commits WHERE txid = ANY($1)").bind(txids).fetch_all(conn).await?;
    rows.iter().map(|r| Ok((key32(r.try_get("txid")?, "commit txid")?, sql_u32(r.try_get("idx")?)?))).collect()
}

/// Newest first, the order undo applies them in.
pub async fn successor_events_for_block_desc(conn: &mut PgConnection, block_hash: &[u8; 32]) -> Result<Vec<String>> {
    Ok(sqlx::query_scalar("SELECT undo FROM successor_events WHERE block_hash = $1 ORDER BY seq DESC")
        .bind(block_hash.as_slice())
        .fetch_all(conn)
        .await?)
}

pub async fn successor_events_since(conn: &mut PgConnection, blue_score: u64) -> Result<Vec<String>> {
    Ok(sqlx::query_scalar("SELECT undo FROM successor_events WHERE blue_score > $1")
        .bind(sql_i64(blue_score)?)
        .fetch_all(conn)
        .await?)
}

pub async fn delete_successor_events_for_block(conn: &mut PgConnection, block_hash: &[u8; 32]) -> Result<u64> {
    Ok(sqlx::query("DELETE FROM successor_events WHERE block_hash = $1")
        .bind(block_hash.as_slice())
        .execute(conn)
        .await?
        .rows_affected())
}

pub async fn prune_successor_events_below(conn: &mut PgConnection, blue_score: u64) -> Result<u64> {
    Ok(sqlx::query("DELETE FROM successor_events WHERE blue_score < $1")
        .bind(sql_i64(blue_score)?)
        .execute(conn)
        .await?
        .rows_affected())
}

/// The owners of a predecessor name's lifetime that a snapshot carried, oldest first.
pub async fn stored_lifetime(conn: &mut PgConnection, key: &[u8; 32]) -> Result<Vec<Owner>> {
    let rows = sqlx::query("SELECT owner_type, owner FROM predecessor_lifetimes WHERE key = $1 ORDER BY seq")
        .bind(key.as_slice())
        .fetch_all(conn)
        .await?;
    rows.iter()
        .map(|r| {
            let byte = sql_u8(r.try_get("owner_type")?)?;
            let owner_type = OwnerType::from_byte(byte).ok_or_else(|| anyhow::anyhow!("a stored owner type {byte:#04x}"))?;
            Ok((owner_type, key32(r.try_get("owner")?, "a stored owner")?))
        })
        .collect()
}

pub async fn write_stored_lifetime(conn: &mut PgConnection, key: &[u8; 32], owners: &[Owner]) -> Result<()> {
    sqlx::query("DELETE FROM predecessor_lifetimes WHERE key = $1").bind(key.as_slice()).execute(&mut *conn).await?;
    for (seq, (owner_type, owner)) in owners.iter().enumerate() {
        sqlx::query("INSERT INTO predecessor_lifetimes (key, seq, owner_type, owner) VALUES ($1, $2, $3, $4)")
            .bind(key.as_slice())
            .bind(i32::try_from(seq)?)
            .bind(i16::from(*owner_type as u8))
            .bind(owner.as_slice())
            .execute(&mut *conn)
            .await?;
    }
    Ok(())
}

/// A raw successor journal entry, for the snapshot's resume section.
#[derive(Debug, Clone)]
pub struct SuccessorEventRow {
    pub block_hash: [u8; 32],
    pub seq: i32,
    pub blue_score: u64,
    pub undo: String,
}

/// The successor's resume section, oldest first, bounded as `events_for_resume` bounds the predecessor's.
pub async fn successor_events_for_resume(conn: &mut PgConnection, window: u64, cap: i64) -> Result<Vec<SuccessorEventRow>> {
    let newest: Option<i64> = sqlx::query_scalar("SELECT max(blue_score) FROM successor_events").fetch_one(&mut *conn).await?;
    let Some(newest) = newest else { return Ok(Vec::new()) };
    let floor = u64::try_from(newest)?.saturating_sub(window);
    let rows = sqlx::query(
        "SELECT * FROM (
           SELECT block_hash, seq, blue_score, undo FROM successor_events WHERE blue_score >= $1
           ORDER BY blue_score DESC, block_hash DESC, seq DESC
           LIMIT $2
         ) newest ORDER BY blue_score, block_hash, seq",
    )
    .bind(i64::try_from(floor)?)
    .bind(cap.saturating_add(1))
    .fetch_all(conn)
    .await?;
    let mut out = rows
        .iter()
        .map(|r| {
            Ok(SuccessorEventRow {
                block_hash: r
                    .try_get::<Vec<u8>, _>("block_hash")?
                    .try_into()
                    .map_err(|_| anyhow::anyhow!("a block hash is not 32 bytes"))?,
                seq: r.try_get("seq")?,
                blue_score: u64::try_from(r.try_get::<i64, _>("blue_score")?)?,
                undo: r.try_get("undo")?,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    if i64::try_from(out.len())? > cap
        && let Some(oldest) = out.first().map(|e| e.blue_score)
    {
        out.retain(|e| e.blue_score != oldest);
    }
    Ok(out)
}
