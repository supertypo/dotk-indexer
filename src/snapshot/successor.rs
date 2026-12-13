//! The successor registry's part of a snapshot: its gaps with their positions, its deeds, the
//! live commits and the migration list, so an importer can make the root comparison.

use anyhow::{Context, Result, ensure};
use dotk_core::state::OwnerType;
use dotk_core::v2::{GapState, Leaf};
use serde::{Deserialize, Serialize};
use sqlx::PgConnection;
use utoipa::ToSchema;

use super::format::ExportDeed;
use crate::convert::{hex32, unhex32};
use crate::db::{self, CommitRow, SuccessorGap};
use crate::model::{DeedRow, OwnerTypeParam, Registry, RowKind};
use crate::successor::{Successor, VAR_MIGRATION_LIST};

/// The var that names the successor an export describes.
pub const VAR_SUCCESSOR: &str = "successor_covenant_id";

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SuccessorSnapshot {
    pub registry_covenant_id: String,
    pub gaps: Vec<ExportSuccessorGap>,
    pub deeds: Vec<ExportDeed>,
    pub commits: Vec<ExportCommit>,
    /// The list that this indexer built at the cutoff, absent before it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub migration_list: Option<Vec<ExportLeaf>>,
}

/// Binary fields are hex.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ExportSuccessorGap {
    pub lo: String,
    pub hi: String,
    pub root: String,
    pub count: u64,
    pub next: u64,
    pub outpoint_txid: String,
    pub outpoint_index: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ExportCommit {
    pub txid: String,
    pub idx: u32,
    pub commitment: String,
    /// Versioned, `0x0000 ‖ script`, as the commit's payload carries it.
    pub funder_spk: String,
    pub value: u64,
    pub accepted_daa: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ExportLeaf {
    pub name: String,
    #[schema(value_type = OwnerTypeParam)]
    pub owner_type: u8,
    pub owner: String,
}

impl From<&SuccessorGap> for ExportSuccessorGap {
    fn from(g: &SuccessorGap) -> Self {
        Self {
            lo: hex32(&g.state.lo),
            hi: hex32(&g.state.hi),
            root: hex32(&g.state.root),
            count: g.state.count,
            next: g.state.next,
            outpoint_txid: hex32(&g.txid),
            outpoint_index: g.index,
        }
    }
}

impl From<&CommitRow> for ExportCommit {
    fn from(c: &CommitRow) -> Self {
        Self {
            txid: hex32(&c.txid),
            idx: c.idx,
            commitment: hex32(&c.commitment),
            funder_spk: faster_hex::hex_string(&c.funder_spk),
            value: c.value,
            accepted_daa: c.accepted_daa,
        }
    }
}

impl TryFrom<&ExportCommit> for CommitRow {
    type Error = anyhow::Error;

    fn try_from(c: &ExportCommit) -> Result<Self> {
        let mut funder_spk = vec![0u8; c.funder_spk.len() / 2];
        faster_hex::hex_decode(c.funder_spk.as_bytes(), &mut funder_spk).context("a commit's funderSpk")?;
        Ok(Self {
            txid: unhex32(&c.txid)?,
            idx: c.idx,
            commitment: unhex32(&c.commitment)?,
            funder_spk,
            value: c.value,
            accepted_daa: c.accepted_daa,
        })
    }
}

pub(super) async fn export(conn: &mut PgConnection) -> Result<Option<SuccessorSnapshot>> {
    let Some(id) = db::get_var(conn, VAR_SUCCESSOR).await? else { return Ok(None) };
    let gaps = db::all_successor_gaps(conn).await?;
    let deeds = db::all_deeds_in(conn, Registry::Successor).await?;
    let commits = db::all_commits(conn).await?;
    let migration_list = match db::get_var(conn, VAR_MIGRATION_LIST).await?.as_deref() {
        Some("built" | "imported") => Some(db::migration_list(conn).await?),
        _ => None,
    };
    Ok(Some(SuccessorSnapshot {
        registry_covenant_id: id,
        gaps: gaps.iter().map(ExportSuccessorGap::from).collect(),
        deeds: deeds.iter().map(ExportDeed::from).collect(),
        commits: commits.iter().map(ExportCommit::from).collect(),
        migration_list: migration_list.map(|leaves| {
            leaves
                .iter()
                .map(|l| ExportLeaf { name: l.name.clone(), owner_type: l.owner_type as u8, owner: hex32(&l.owner) })
                .collect()
        }),
    }))
}

/// Nothing here is trusted. The successor's self-test proves the gaps, deeds and commits, and
/// the switchover proves the list against the root on chain.
pub(super) async fn import(conn: &mut PgConnection, section: &SuccessorSnapshot, s: &Successor) -> Result<()> {
    ensure!(
        section.registry_covenant_id == s.covenant_id_hex(),
        "the snapshot's successor is registry {}, but this indexer follows {}",
        section.registry_covenant_id,
        s.covenant_id_hex()
    );
    for g in &section.gaps {
        let gap = SuccessorGap {
            state: GapState { lo: unhex32(&g.lo)?, hi: unhex32(&g.hi)?, root: unhex32(&g.root)?, count: g.count, next: g.next },
            txid: unhex32(&g.outpoint_txid)?,
            index: g.outpoint_index,
        };
        ensure!(gap.state.lo < gap.state.hi, "a successor gap {} is empty", g.lo);
        db::upsert_successor_gap(conn, &gap).await?;
    }
    for d in &section.deeds {
        let (key, row) = <([u8; 32], DeedRow)>::try_from(d)?;
        ensure!(row.kind == RowKind::Active, "a successor deed {} is not ACTIVE", d.key);
        db::upsert_deed_in(conn, Registry::Successor, &key, &row).await?;
    }
    for c in &section.commits {
        db::upsert_commit(conn, &CommitRow::try_from(c)?).await?;
    }
    if let Some(list) = &section.migration_list {
        import_list(conn, list).await?;
    }
    db::set_var(conn, VAR_SUCCESSOR, s.covenant_id_hex()).await?;
    Ok(())
}

async fn import_list(conn: &mut PgConnection, list: &[ExportLeaf]) -> Result<()> {
    let leaves = list
        .iter()
        .map(|l| {
            let ot = OwnerType::from_byte(l.owner_type).with_context(|| format!("unknown owner type {}", l.owner_type))?;
            Leaf::new(&l.name, ot, unhex32(&l.owner)?).map_err(anyhow::Error::msg)
        })
        .collect::<Result<Vec<_>>>()
        .context("the snapshot's migration list")?;
    let sorted = dotk_core::v2::merkle::sorted(leaves.clone()).map_err(anyhow::Error::msg)?;
    ensure!(sorted == leaves, "the snapshot's migration list is not in key order");
    db::write_migration_list(conn, &leaves).await?;
    db::set_var(conn, VAR_MIGRATION_LIST, "imported").await?;
    Ok(())
}
