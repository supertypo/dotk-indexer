//! The migration list, rebuilt from the predecessor registry as it stands at the cutoff.

use std::collections::BTreeSet;

use anyhow::Result;
use dotk_core::state::{OwnerType, Status};
use dotk_core::v2::Leaf;
use dotk_core::v2::migration::{OldDeed, OldRegistry, OwnerRecord, migration_list};
use sqlx::PgConnection;

use crate::convert::hex32;
use crate::db;
use crate::model::{DeedRow, HistoryOp, Registry, RowKind};

/// Why the indexer holds no list. Each one withholds the switchover.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ListError {
    /// A deed whose owner the indexer cannot name, so its leaf is unknown.
    OwnerUnknown([u8; 32]),
    Refused(String),
}

impl std::fmt::Display for ListError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::OwnerUnknown(key) => write!(f, "the owner of key {} is unknown at the cutoff", hex32(key)),
            Self::Refused(why) => f.write_str(why),
        }
    }
}

/// The list from the predecessor's current rows and their history, which the caller reads at the
/// cutoff. `sellers` holds the `0x03` owners whose names go to their sellers.
pub async fn build_list(conn: &mut PgConnection, sellers: &BTreeSet<[u8; 32]>) -> Result<std::result::Result<Vec<Leaf>, ListError>> {
    let mut old = OldRegistry::default();
    for (key, row) in db::all_deeds(conn).await? {
        match row.kind {
            RowKind::Pending => continue,
            RowKind::OwnerUnknown => return Ok(Err(ListError::OwnerUnknown(key))),
            RowKind::Active => {}
        }
        let (Some(name), Some(owner)) = (row.name.clone(), owner_of(&row)) else {
            return Ok(Err(ListError::OwnerUnknown(key)));
        };
        let mut history = lifetime(conn, &key).await?;
        if history.last().map(|r| (r.owner_type, r.owner)) != Some(owner) {
            history.push(OwnerRecord { owner_type: owner.0, owner: owner.1, txid: [0; 32] });
        }
        old.deeds.insert(key, OldDeed { status: Status::Active, name: Some(name), history });
    }
    Ok(migration_list(&old, sellers).map(|m| m.into_iter().map(|m| m.leaf).collect()).map_err(ListError::Refused))
}

fn owner_of(row: &DeedRow) -> Option<(OwnerType, [u8; 32])> {
    Some((OwnerType::from_byte(row.owner_type?)?, row.owner?))
}

/// The owners of the name's current lifetime, oldest first. A release or an eviction ends a
/// lifetime, and an activation starts one. History that does not reach back to the activation, as after a snapshot import, starts from
/// the owners that the snapshot carried.
pub async fn lifetime(conn: &mut PgConnection, key: &[u8; 32]) -> Result<Vec<OwnerRecord>> {
    let rows = db::history_page(conn, key, i64::MAX, 0).await?;
    let mut out = Vec::new();
    let mut saw_start = false;
    for stored in rows.into_iter().filter(|s| s.row.registry == Registry::Predecessor) {
        let Some(state) = &stored.row.state else { break };
        if let Some((owner_type, owner)) = owner_of(state).filter(|_| state.kind == RowKind::Active)
            && out.last().is_none_or(|r: &OwnerRecord| (r.owner_type, r.owner) != (owner_type, owner))
        {
            out.push(OwnerRecord { owner_type, owner, txid: stored.row.txid });
        }
        if stored.row.op == HistoryOp::Activate {
            saw_start = true;
            break;
        }
    }
    out.reverse();
    if saw_start {
        return Ok(out);
    }
    let mut full: Vec<OwnerRecord> = Vec::new();
    for o in db::stored_lifetime(conn, key).await? {
        let owner_type =
            OwnerType::from_byte(o.owner_type).ok_or_else(|| anyhow::anyhow!("a stored owner type {:#04x}", o.owner_type))?;
        full.push(OwnerRecord { owner_type, owner: o.owner, txid: o.txid });
    }
    for r in out {
        if full.last().is_none_or(|l| (l.owner_type, l.owner) != (r.owner_type, r.owner)) {
            full.push(r);
        }
    }
    Ok(full)
}
