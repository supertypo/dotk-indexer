//! What the last verdict withholds from lookups, so nothing unproven is served.

use anyhow::Result;
use sqlx::PgConnection;

use crate::app::Verdict;
use crate::db;
use crate::model::DeedRow;

/// Built once per verdict from the keys the pass could not prove. Every list is sorted, because
/// a lookup searches them.
#[derive(Debug, Default)]
pub struct Withheld {
    all: bool,
    /// `[lo, hi]` of every gap that failed or is in flux.
    blind_spots: Vec<[[u8; 32]; 2]>,
    keys: Vec<[u8; 32]>,
    provenance: Vec<[u8; 32]>,
}

impl Withheld {
    /// Before the first verdict, everything.
    pub fn all() -> Self {
        Withheld { all: true, ..Default::default() }
    }
    pub fn new(mut blind_spots: Vec<[[u8; 32]; 2]>, mut keys: Vec<[u8; 32]>, mut provenance: Vec<[u8; 32]>) -> Self {
        blind_spots.sort_unstable();
        keys.sort_unstable();
        provenance.sort_unstable();
        Withheld { all: false, blind_spots, keys, provenance }
    }

    /// A key inside a blind spot, one whose deed failed, or one whose two flanking gaps both
    /// failed, so nothing proves it either way.
    pub fn withholds_key(&self, key: &[u8; 32]) -> bool {
        self.withholds_deed(key) || (self.starts_at(key) && self.ends_at(key))
    }
    /// `withholds_key` for a registry whose deeds each prove on their own, so failed flanks say
    /// nothing about the key between them.
    pub fn withholds_deed(&self, key: &[u8; 32]) -> bool {
        self.all || self.keys.binary_search(key).is_ok() || self.at_or_below(key).is_some_and(|[lo, hi]| lo < key && key < hi)
    }
    /// A deed with its two flanking gaps, or a free key with the gap that covers it.
    pub fn withholds_neighborhood(&self, key: &[u8; 32]) -> bool {
        self.withholds_deed(key) || self.starts_at(key) || self.ends_at(key)
    }
    fn starts_at(&self, key: &[u8; 32]) -> bool {
        self.at_or_below(key).is_some_and(|[lo, _]| lo == key)
    }
    fn ends_at(&self, key: &[u8; 32]) -> bool {
        let below = self.blind_spots.partition_point(|[lo, _]| lo < key);
        below.checked_sub(1).is_some_and(|i| self.blind_spots[i][1] == *key)
    }
    fn at_or_below(&self, key: &[u8; 32]) -> Option<&[[u8; 32]; 2]> {
        let i = self.blind_spots.partition_point(|[lo, _]| lo <= key);
        i.checked_sub(1).map(|i| &self.blind_spots[i])
    }
    /// The gaps and the deeds.
    pub fn counts(&self) -> (usize, usize) {
        (self.blind_spots.len(), self.keys.len())
    }
    pub fn withholds_provenance(&self, key: &[u8; 32]) -> bool {
        self.all || self.provenance.binary_search(key).is_ok()
    }
}

#[derive(Debug)]
pub enum NameLookup {
    Active([u8; 32], DeedRow),
    Held,
    Unproven,
    Free,
}

pub async fn look_up_name(verdict: &Verdict, conn: &mut PgConnection, name: &str) -> Result<NameLookup> {
    let key = dotk_core::key_of(name);
    if verdict.withheld().await.withholds_key(&key) {
        return Ok(NameLookup::Unproven);
    }
    if let Some((key, row)) = db::deed_by_name(conn, name).await? {
        return Ok(NameLookup::Active(key, row));
    }
    Ok(if db::get_deed(conn, &key).await?.is_some() { NameLookup::Held } else { NameLookup::Free })
}
