//! The migration list, rebuilt from the predecessor registry as it stands at the cutoff.

use std::collections::BTreeSet;

use anyhow::Result;
use dotk_core::state::OwnerType;
use dotk_core::v2::{Leaf, merkle};
use sqlx::PgConnection;

use crate::convert::hex32;
use crate::db;
use crate::model::{DeedRow, Registry, RowKind};

/// Why the indexer holds no list. Each one withholds the switchover.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ListError {
    /// A deed whose owner the indexer cannot name, so its leaf is unknown.
    OwnerUnknown([u8; 32]),
    /// A name held by a contract whose history shows no seller.
    NoSeller(String),
    Invalid(String),
}

impl std::fmt::Display for ListError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::OwnerUnknown(key) => write!(f, "the owner of key {} is unknown at the cutoff", hex32(key)),
            Self::NoSeller(name) => write!(f, "the history of {name} shows no seller"),
            Self::Invalid(why) => write!(f, "{why}"),
        }
    }
}

fn is_key_owner(t: u8) -> bool {
    matches!(OwnerType::from_byte(t), Some(OwnerType::Pubkey | OwnerType::P2pkEcdsaEven | OwnerType::P2pkEcdsaOdd))
}

/// Whether the list copies an owner as it is.
fn copied(t: u8, owner: &[u8; 32], sellers: &BTreeSet<[u8; 32]>) -> bool {
    is_key_owner(t) || (t == OwnerType::ScriptHash as u8 && !sellers.contains(owner))
}

/// The list from the predecessor's current rows, which the caller reads at the cutoff. A name
/// whose owner the list does not copy goes to the last copied owner in its history.
pub async fn build_list(conn: &mut PgConnection, sellers: &BTreeSet<[u8; 32]>) -> Result<std::result::Result<Vec<Leaf>, ListError>> {
    let mut leaves = Vec::new();
    for (key, row) in db::all_deeds(conn).await? {
        match row.kind {
            RowKind::Pending => continue,
            RowKind::OwnerUnknown => return Ok(Err(ListError::OwnerUnknown(key))),
            RowKind::Active => {}
        }
        let (Some(name), Some(t), Some(owner)) = (row.name.clone(), row.owner_type, row.owner) else {
            return Ok(Err(ListError::OwnerUnknown(key)));
        };
        let (t, owner) = if copied(t, &owner, sellers) {
            (t, owner)
        } else {
            match seller(conn, &key, sellers).await? {
                Some(s) => s,
                None => return Ok(Err(ListError::NoSeller(name))),
            }
        };
        let Some(owner_type) = OwnerType::from_byte(t) else {
            return Ok(Err(ListError::Invalid(format!("{name} has the unknown owner type {t}"))));
        };
        match Leaf::new(&name, owner_type, owner) {
            Ok(leaf) => leaves.push(leaf),
            Err(why) => return Ok(Err(ListError::Invalid(format!("{name}: {why}")))),
        }
    }
    let leaves = match merkle::sorted(leaves) {
        Ok(l) => l,
        Err(why) => return Ok(Err(ListError::Invalid(why))),
    };
    if leaves.is_empty() || leaves.len() as u64 > merkle::MAX_LEAVES {
        return Ok(Err(ListError::Invalid(format!("{} names is no list that a root can cover", leaves.len()))));
    }
    Ok(Ok(leaves))
}

/// The newest owner of the name's current lifetime that the list copies. A release ends a
/// lifetime, so an owner before it never counts.
async fn seller(conn: &mut PgConnection, key: &[u8; 32], sellers: &BTreeSet<[u8; 32]>) -> Result<Option<(u8, [u8; 32])>> {
    let rows = db::history_page(conn, key, i64::MAX, 0).await?;
    for stored in rows.into_iter().filter(|s| s.row.registry == Registry::Predecessor) {
        let Some(state) = stored.row.state else { return Ok(None) };
        if let DeedRow { kind: RowKind::Active, owner_type: Some(t), owner: Some(owner), .. } = state
            && copied(t, &owner, sellers)
        {
            return Ok(Some((t, owner)));
        }
    }
    Ok(None)
}
