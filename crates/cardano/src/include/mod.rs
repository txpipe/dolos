use std::path::Path;

use dolos_core::{config::GenesisEra, Genesis};
use pallas::crypto::hash::Hasher;

pub mod devnet;
pub mod mainnet;
pub mod preprod;
pub mod preview;

#[derive(Debug, Clone, Copy)]
pub enum GenesisEntry {
    Required(&'static [u8]),
    Optional(Option<&'static [u8]>),
}

#[derive(Debug, Clone, Copy)]
pub struct EmbeddedGenesisFile {
    pub era: GenesisEra,
    pub entry: GenesisEntry,
}

impl EmbeddedGenesisFile {
    pub const fn required(era: GenesisEra, bytes: &'static [u8]) -> Self {
        Self {
            era,
            entry: GenesisEntry::Required(bytes),
        }
    }

    pub const fn optional(era: GenesisEra, bytes: Option<&'static [u8]>) -> Self {
        Self {
            era,
            entry: GenesisEntry::Optional(bytes),
        }
    }

    pub const fn bytes(self) -> Option<&'static [u8]> {
        match self.entry {
            GenesisEntry::Required(bytes) => Some(bytes),
            GenesisEntry::Optional(bytes) => bytes,
        }
    }
}

pub fn load_embedded(files: &[EmbeddedGenesisFile], force_protocol: Option<usize>) -> Genesis {
    let mut byron = None;
    let mut shelley = None;
    let mut shelley_hash = None;
    let mut alonzo = None;
    let mut conway = None;
    let mut dijkstra = None;

    for file in files {
        let Some(bytes) = file.bytes() else {
            assert!(!file.era.is_required(), "missing required {:?}", file.era);
            continue;
        };

        match file.era {
            GenesisEra::Byron => byron = Some(serde_json::from_slice(bytes).unwrap()),
            GenesisEra::Shelley => {
                shelley_hash = Some(Hasher::<256>::hash(bytes));
                shelley = Some(serde_json::from_slice(bytes).unwrap());
            }
            GenesisEra::Alonzo => alonzo = Some(serde_json::from_slice(bytes).unwrap()),
            GenesisEra::Conway => conway = Some(serde_json::from_slice(bytes).unwrap()),
            GenesisEra::Dijkstra => dijkstra = Some(serde_json::from_slice(bytes).unwrap()),
        }
    }

    Genesis {
        byron: byron.expect("missing required byron genesis"),
        shelley: shelley.expect("missing required shelley genesis"),
        alonzo: alonzo.expect("missing required alonzo genesis"),
        conway: conway.expect("missing required conway genesis"),
        dijkstra,
        shelley_hash: shelley_hash.expect("missing required shelley genesis"),
        force_protocol,
    }
}

pub fn save_embedded(files: &[EmbeddedGenesisFile], root: &Path) -> std::io::Result<()> {
    for file in files {
        if let Some(bytes) = file.bytes() {
            std::fs::write(root.join(file.era.file_name()), bytes)?;
        }
    }

    Ok(())
}
