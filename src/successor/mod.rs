//! The successor registry: the registry that replaces the built-in one at the switchover. The
//! indexer follows both, builds the migration list from the predecessor at the cutoff, and moves
//! its reads to the successor once the switchover rule passes.

mod apply;
mod list;
mod selftest;
mod switchover;

use std::collections::BTreeSet;
use std::path::Path;
use std::sync::{Arc, RwLock};

use anyhow::{Context, Result, ensure};
use axum::body::Bytes;
use dotk_core::v2::{GenesisFile, Templates};

pub use apply::{
    JournaledRows, VAR_MIGRATION_LIST, VAR_PRE_CUTOFF, VAR_SUCCESSOR_CHECKPOINT, after_block, before_block, check_database,
    journaled_rows, touched_since, undo_block,
};
pub use list::{ListError, Owner, build_list, lifetime};
pub use selftest::{SuccessorRepair, SuccessorVerdict, partition_fault};
pub use switchover::{Facts, Refusal, Switchover, evaluate, refresh, rule};

use crate::app::Tagged;
use crate::audit::Withheld;
use crate::convert::unhex32;

pub struct Successor {
    pub genesis: GenesisFile,
    /// The manifest bytes that `/genesis` serves after the switchover.
    pub genesis_raw: Tagged,
    pub templates: Templates,
    pub covenant_id: [u8; 32],
    /// The P2SH owners whose names go to their sellers.
    pub sellers: BTreeSet<[u8; 32]>,
    /// blake3 of the sellers file, which `/health` publishes so anyone can compare it.
    pub sellers_hash: [u8; 32],
    pub status: RwLock<Status>,
}

/// What the last evaluation found. Lookups read it on every request.
#[derive(Debug, Clone, Default)]
pub struct Status {
    pub switchover: Option<Switchover>,
    pub verdict: Option<SuccessorVerdict>,
}

impl Successor {
    pub fn load(manifest: &Path, sellers: Option<&Path>, network: &str, predecessor: &str) -> Result<Self> {
        let raw = std::fs::read(manifest).with_context(|| format!("reading {}", manifest.display()))?;
        let path = sellers.context("a successor needs --migration-sellers, and an empty JSON array states that there is none")?;
        let sellers = std::fs::read(path).with_context(|| format!("reading {}", path.display()))?;
        Self::parse(raw, &sellers, network, predecessor)
    }

    pub fn parse(raw: impl Into<Bytes>, sellers: &[u8], network: &str, predecessor: &str) -> Result<Self> {
        let raw = raw.into();
        let genesis: GenesisFile = serde_json::from_slice(&raw).context("parsing the successor manifest")?;
        ensure!(genesis.network == network, "the successor manifest is on {} but --network is {network}", genesis.network);
        ensure!(
            genesis.params.predecessor == predecessor,
            "the successor replaces registry {}, not this deployment's {predecessor}",
            genesis.params.predecessor
        );
        genesis.verify_genesis_binding().context("the successor manifest")?;
        let templates = Templates::from_manifest(&genesis).context("the successor manifest")?;
        let covenant_id = unhex32(&genesis.registry_covenant_id).context("the successor's covenant id")?;
        let sellers_raw = sellers;
        let sellers: Vec<String> = serde_json::from_slice(sellers).context("the migration sellers are a JSON array of hex owners")?;
        let sellers = sellers.iter().map(|s| unhex32(s)).collect::<Result<BTreeSet<_>>>().context("a migration seller")?;
        let sellers_hash = dotk_core::blake3_32(sellers_raw);
        Ok(Self {
            genesis,
            genesis_raw: Tagged::new(raw),
            templates,
            covenant_id,
            sellers,
            sellers_hash,
            status: RwLock::new(Status::default()),
        })
    }

    pub fn covenant_id_hex(&self) -> &str {
        &self.genesis.registry_covenant_id
    }

    /// Whether reads go to this registry.
    pub fn is_current(&self) -> bool {
        self.status.read().expect("status lock").switchover.as_ref().is_some_and(|s| s.switched)
    }

    /// What lookups withhold while the last self-test proves the rest of the state that they read.
    pub fn proven(&self) -> Option<Arc<Withheld>> {
        self.status.read().expect("status lock").verdict.as_ref().filter(|v| v.proven).map(|v| v.withheld.clone())
    }
}
