//! The switchover rule. Reads move to the successor once its top gap holds a root over a list that
//! has fully migrated, and that root is the root of the list that this indexer built itself.
//! Public registration opens later, at `OPEN_DAA`, which the gap contract enforces.

use anyhow::Result;
use dotk_core::state::ZERO32;
use dotk_core::v2::{GapState, merkle};
use sqlx::PgConnection;

use super::Successor;
use super::apply::VAR_MIGRATION_LIST;
use crate::app::App;
use crate::convert::hex32;
use crate::db;

/// What the rule reads. `list` is the root and the length of this indexer's own list, or why it
/// holds none.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Facts {
    pub top: Option<GapState>,
    pub list: Result<([u8; 32], u64), String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Refusal {
    NoTopGap,
    NoRoot,
    EmptyList,
    Incomplete {
        next: u64,
        count: u64,
    },
    NoList(String),
    RootMismatch {
        chain_root: [u8; 32],
        chain_count: u64,
        own_root: [u8; 32],
        own_count: u64,
    },
    /// The node does not hold the top gap where the row says.
    TopGapUnproven,
}

impl std::fmt::Display for Refusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NoTopGap => f.write_str("the successor's top gap is not indexed"),
            Self::NoRoot => f.write_str("the top gap holds no root"),
            Self::EmptyList => f.write_str("the top gap holds a root over no leaves"),
            Self::Incomplete { next, count } => write!(f, "the migration is at leaf {next} of {count}"),
            Self::NoList(why) => write!(f, "this indexer holds no migration list: {why}"),
            Self::TopGapUnproven => f.write_str("the node does not hold the top gap that the rule read"),
            Self::RootMismatch { chain_root, chain_count, own_root, own_count } => write!(
                f,
                "the root on chain, {} over {chain_count} leaves, is not the root of this indexer's list, {} over {own_count}",
                hex32(chain_root),
                hex32(own_root)
            ),
        }
    }
}

/// The rule itself, pure so a test pins every refusal.
pub fn rule(facts: &Facts) -> Result<(), Refusal> {
    let top = facts.top.ok_or(Refusal::NoTopGap)?;
    if top.root == ZERO32 {
        return Err(Refusal::NoRoot);
    }
    if top.count == 0 {
        return Err(Refusal::EmptyList);
    }
    if top.next != top.count {
        return Err(Refusal::Incomplete { next: top.next, count: top.count });
    }
    mismatch(&top, &facts.list)
}

fn mismatch(top: &GapState, list: &Result<([u8; 32], u64), String>) -> Result<(), Refusal> {
    let (own_root, own_count) = list.clone().map_err(Refusal::NoList)?;
    if (own_root, own_count) != (top.root, top.count) {
        return Err(Refusal::RootMismatch { chain_root: top.root, chain_count: top.count, own_root, own_count });
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Switchover {
    pub switched: bool,
    pub refusal: Option<Refusal>,
    /// Set as soon as a root on chain differs from this indexer's list, during the review too.
    pub root_mismatch: bool,
    pub facts: Facts,
    /// The outpoint of the top gap that the rule read.
    pub top_outpoint: Option<([u8; 32], u32)>,
}

pub async fn evaluate(conn: &mut PgConnection) -> Result<Switchover> {
    let top_row = db::top_successor_gap(conn).await?;
    let top_outpoint = top_row.as_ref().map(|g| (g.txid, g.index));
    let top = top_row.map(|g| g.state);
    let list = match db::get_var(conn, VAR_MIGRATION_LIST).await?.as_deref() {
        None => Err("the chain has not reached the cutoff".to_string()),
        Some("built" | "imported") => {
            let leaves = db::migration_list(conn).await?;
            merkle::root(&leaves).map(|root| (root, leaves.len() as u64))
        }
        Some(why) => Err(why.to_string()),
    };
    let facts = Facts { top, list };
    let verdict = rule(&facts);
    let root_mismatch =
        top.filter(|t| t.root != ZERO32).is_some_and(|t| matches!(mismatch(&t, &facts.list), Err(Refusal::RootMismatch { .. })));
    Ok(Switchover { switched: verdict.is_ok(), refusal: verdict.err(), root_mismatch, facts, top_outpoint })
}

/// Evaluates against the last committed block and publishes the result. The status keeps the
/// previous result when the database cannot answer. A switched status never switches back.
pub async fn refresh(app: &App) {
    let Some(s) = &app.deployment.successor else { return };
    if s.is_current() {
        return;
    }
    let result = async {
        let mut conn = app.backends.db.acquire().await?;
        let mut next = evaluate(&mut conn).await?;
        drop(conn);
        if next.switched && !top_gap_on_node(app, s, &next).await? {
            next.switched = false;
            next.refusal = Some(Refusal::TopGapUnproven);
        }
        anyhow::Ok(next)
    }
    .await;
    match result {
        Ok(next) => {
            let mut status = s.status.write().expect("status lock");
            if status.switchover.as_ref().is_some_and(|o| o.switched) {
                return;
            }
            let was = status.switchover.as_ref().map(|o| o.root_mismatch);
            if next.switched {
                // A pass from before the switchover proved a registry that nobody read, and reads
                // are withheld until a pass proves the successor.
                status.verdict = None;
                app.verdict.trigger_selftest();
            }
            if next.switched || was != Some(next.root_mismatch) {
                match (&next.refusal, next.switched) {
                    (_, true) => log::info!("switchover: reads move to the successor registry {}", s.covenant_id_hex()),
                    (Some(r), false) if next.root_mismatch => log::error!("switchover refused: {r}"),
                    (Some(r), false) => log::info!("the predecessor registry stays current: {r}"),
                    (None, false) => {}
                }
            }
            status.switchover = Some(next);
        }
        Err(e) => log::warn!("evaluating the switchover failed (previous result kept): {e:#}"),
    }
}

/// The rule reads indexed rows, so the first switch asks the node for the top gap itself.
async fn top_gap_on_node(app: &App, s: &Successor, sw: &Switchover) -> Result<bool> {
    let (Some(top), Some(outpoint)) = (sw.facts.top, sw.top_outpoint) else { return Ok(false) };
    let spk = kaspa_consensus_core::tx::ScriptPublicKey::from_vec(0, s.templates.gap.p2sh_spk(&top.encode())?);
    let addr = kaspa_txscript::extract_script_pub_key_address(&spk, app.deployment.prefix)
        .map_err(|e| anyhow::anyhow!("the top gap's script has no address: {e}"))?;
    let hits = app.backends.kaspad.utxos_by_addresses(std::slice::from_ref(&addr)).await?;
    Ok(hits.iter().any(|h| (h.txid, h.index) == outpoint && h.covenant_id.as_deref() == Some(s.covenant_id_hex())))
}

#[cfg(test)]
mod tests {
    use super::*;
    use dotk_core::registry::{KEY_MAX, KEY_MIN};

    const ROOT: [u8; 32] = [7; 32];

    fn facts(root: [u8; 32], count: u64, next: u64, own: Result<([u8; 32], u64), String>) -> Facts {
        Facts { top: Some(GapState { lo: KEY_MIN, hi: KEY_MAX, root, count, next }), list: own }
    }

    #[test]
    fn every_condition_of_the_rule_refuses_on_its_own() {
        assert_eq!(rule(&facts(ROOT, 3, 3, Ok((ROOT, 3)))), Ok(()));
        assert_eq!(rule(&Facts { top: None, list: Ok((ROOT, 3)) }), Err(Refusal::NoTopGap));
        assert_eq!(rule(&facts(ZERO32, 0, 0, Ok((ROOT, 3)))), Err(Refusal::NoRoot));
        assert_eq!(rule(&facts(ROOT, 0, 0, Ok((ROOT, 3)))), Err(Refusal::EmptyList));
        assert_eq!(rule(&facts(ROOT, 3, 2, Ok((ROOT, 3)))), Err(Refusal::Incomplete { next: 2, count: 3 }));
        assert_eq!(rule(&facts(ROOT, 3, 3, Err("none".into()))), Err(Refusal::NoList("none".into())));
        let wrong = [8; 32];
        assert!(matches!(rule(&facts(wrong, 3, 3, Ok((ROOT, 3)))), Err(Refusal::RootMismatch { .. })));
        assert!(matches!(rule(&facts(ROOT, 4, 4, Ok((ROOT, 3)))), Err(Refusal::RootMismatch { .. })));
    }
}
