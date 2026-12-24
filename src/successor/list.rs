//! The migration list, rebuilt from the predecessor registry as it stands at the cutoff.

use std::collections::BTreeSet;

use anyhow::Result;
use dotk_core::names::key_of;
use dotk_core::state::OwnerType;
use dotk_core::v2::{Leaf, merkle};
use sqlx::PgConnection;

use crate::convert::hex32;
use crate::db;
use crate::model::{DeedRow, HistoryOp, Registry, RowKind};

pub type Owner = (OwnerType, [u8; 32]);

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
    let mut leaves = Vec::new();
    for (key, row) in db::all_deeds(conn).await? {
        match row.kind {
            RowKind::Pending => continue,
            RowKind::OwnerUnknown => return Ok(Err(ListError::OwnerUnknown(key))),
            RowKind::Active => {}
        }
        let (Some(name), Some(owner)) = (row.name.clone(), owner_of(&row)) else {
            return Ok(Err(ListError::OwnerUnknown(key)));
        };
        if key_of(&name) != key {
            return Ok(Err(ListError::Refused(format!("{name} does not hash to its deed's key"))));
        }
        let mut owners = lifetime(conn, &key).await?;
        if owners.last() != Some(&owner) {
            owners.push(owner);
        }
        match leaf_of(&name, &owners, sellers) {
            Ok(leaf) => leaves.push(leaf),
            Err(why) => return Ok(Err(ListError::Refused(why))),
        }
    }
    let sorted = merkle::sorted(leaves).and_then(|l| merkle::root(&l).map(|_| l));
    Ok(sorted.map_err(ListError::Refused))
}

/// Whether the list copies an owner. A sale contract and a covenant give the name back to its
/// seller, the last copied owner before them.
fn copied((owner_type, owner): &Owner, sellers: &BTreeSet<[u8; 32]>) -> bool {
    match owner_type {
        OwnerType::CovenantId => false,
        OwnerType::ScriptHash => !sellers.contains(owner),
        _ => true,
    }
}

/// The leaf of a name from the owners of its lifetime, oldest first.
fn leaf_of(name: &str, owners: &[Owner], sellers: &BTreeSet<[u8; 32]>) -> Result<Leaf, String> {
    let (owner_type, owner) = owners
        .iter()
        .rfind(|o| copied(o, sellers))
        .ok_or_else(|| format!("{name} is held by a contract and its history shows no seller"))?;
    Leaf::new(name, *owner_type, *owner).map_err(|e| format!("{name}: {e}"))
}

fn owner_of(row: &DeedRow) -> Option<Owner> {
    Some((OwnerType::from_byte(row.owner_type?)?, row.owner?))
}

/// The owners of the name's current lifetime, oldest first. A release or an eviction ends a
/// lifetime, and an activation starts one. History that does not reach back to the activation, as
/// after a snapshot import, starts from the owners that the snapshot carried.
pub async fn lifetime(conn: &mut PgConnection, key: &[u8; 32]) -> Result<Vec<Owner>> {
    let mut out: Vec<Owner> = Vec::new();
    let mut saw_start = false;
    for stored in db::history_page(conn, key, i64::MAX, 0).await? {
        if stored.row.registry != Registry::Predecessor {
            continue;
        }
        let Some(state) = &stored.row.state else { break };
        if let Some(owner) = owner_of(state).filter(|_| state.kind == RowKind::Active) {
            out.push(owner);
        }
        if stored.row.op == HistoryOp::Activate {
            saw_start = true;
            break;
        }
    }
    if !saw_start {
        out.extend(db::stored_lifetime(conn, key).await?.into_iter().rev());
    }
    out.reverse();
    out.dedup();
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    const ALICE: [u8; 32] = [0xa1; 32];
    const BOB: [u8; 32] = [0xb0; 32];
    const ESCROW: [u8; 32] = [0xe5; 32];
    const VAULT: [u8; 32] = [0x7a; 32];

    #[test]
    fn a_name_goes_to_its_last_owner_that_is_no_sale_contract() {
        use OwnerType::{CovenantId, P2pkEcdsaEven, P2pkEcdsaOdd, Pubkey, ScriptHash};
        let sellers = BTreeSet::from([ESCROW]);
        let to = |owners: &[Owner]| leaf_of("name", owners, &sellers).map(|l| (l.owner_type, l.owner));
        for scheme in [Pubkey, P2pkEcdsaEven, P2pkEcdsaOdd] {
            assert_eq!(to(&[(scheme, ALICE)]), Ok((scheme, ALICE)));
        }
        assert_eq!(to(&[(Pubkey, ALICE), (ScriptHash, VAULT)]), Ok((ScriptHash, VAULT)), "a script that is no sale contract");
        assert_eq!(to(&[(P2pkEcdsaOdd, ALICE), (ScriptHash, ESCROW)]), Ok((P2pkEcdsaOdd, ALICE)), "a listing");
        assert_eq!(to(&[(Pubkey, ALICE), (ScriptHash, VAULT), (ScriptHash, ESCROW)]), Ok((ScriptHash, VAULT)));
        let resold = [(Pubkey, ALICE), (ScriptHash, ESCROW), (Pubkey, BOB), (CovenantId, VAULT)];
        assert_eq!(to(&resold), Ok((Pubkey, BOB)), "the seller after a resale");
        assert!(to(&[(CovenantId, VAULT)]).unwrap_err().contains("no seller"));
        assert!(to(&[(Pubkey, [0; 32])]).unwrap_err().contains("zero"));
    }
}
