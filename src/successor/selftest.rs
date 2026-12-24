//! What the successor's self-test proves: every gap, deed and live commit the indexer holds is a
//! UTXO at its derived address, and the gaps and deeds partition the keyspace.

use std::sync::Arc;

use dotk_core::registry::{KEY_MAX, KEY_MIN};
use dotk_core::v2::GapState;

use crate::audit::Withheld;

#[derive(Debug, Clone, Default)]
pub struct SuccessorVerdict {
    pub proven: bool,
    pub finished_ms: u64,
    pub gaps_checked: u64,
    pub deeds_checked: u64,
    pub commits_checked: u64,
    /// `gap:`, `deed:` and `commit:` ids that the node does not hold where the row says.
    pub failing: Vec<String>,
    /// Refuted commits the pass removed from the catalogue.
    pub commits_dropped: u64,
    pub partition: Option<String>,
    pub repaired: SuccessorRepair,
    /// What lookups withhold while `proven`: the gaps and deeds that the last probe did not prove.
    pub withheld: Arc<Withheld>,
}

/// What the pass healed from the chain after a deviation repeated on every attempt.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SuccessorRepair {
    /// Gap rows rewritten to the state and outpoint of the UTXO the node holds at their `lo`.
    pub gaps_rebuilt: u64,
    /// Gap rows whose `lo` lies inside a gap the node holds.
    pub gaps_dropped: u64,
    /// Deed rows whose outpoint and value were rewritten from the UTXO at their address.
    pub deeds_rewritten: u64,
    /// Deed rows whose state no UTXO holds.
    pub deeds_dropped: u64,
}

impl SuccessorRepair {
    pub fn any(&self) -> bool {
        *self != Self::default()
    }
}

/// `None` when the gaps and the sorted deed keys alternate from `KEY_MIN` to `KEY_MAX`, every
/// gap names one root and one count, and at most one gap is the frontier.
pub fn partition_fault(gaps: &[GapState], keys: &[[u8; 32]]) -> Option<String> {
    let Some(first) = gaps.first() else {
        return (!keys.is_empty()).then(|| "deeds without gaps".to_string());
    };
    if gaps.len() != keys.len() + 1 {
        return Some(format!("{} gaps around {} deeds", gaps.len(), keys.len()));
    }
    let mut bound = KEY_MIN;
    for (i, g) in gaps.iter().enumerate() {
        if g.lo != bound {
            return Some(format!("gap {i} starts off its bound"));
        }
        if (g.root, g.count) != (first.root, first.count) {
            return Some(format!("gap {i} names another root or count"));
        }
        bound = g.hi;
        if let Some(k) = keys.get(i)
            && *k != g.hi
        {
            return Some(format!("gap {i} does not end at the next deed"));
        }
    }
    if bound != KEY_MAX {
        return Some("the last gap stops short of the top of the keyspace".to_string());
    }
    if gaps.iter().filter(|g| g.is_frontier()).count() > 1 {
        return Some("more than one frontier".to_string());
    }
    None
}
