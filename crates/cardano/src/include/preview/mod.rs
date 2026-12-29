use std::path::Path;

use dolos_core::{config::GenesisEra, Genesis};

use super::EmbeddedGenesisFile;

pub const BYRON: &[u8] = include_bytes!("byron.json");
pub const SHELLEY: &[u8] = include_bytes!("shelley.json");
pub const ALONZO: &[u8] = include_bytes!("alonzo.json");
pub const CONWAY: &[u8] = include_bytes!("conway.json");
pub const DIJKSTRA: &[u8] = include_bytes!("dijkstra.json");

pub const FILES: &[EmbeddedGenesisFile] = &[
    EmbeddedGenesisFile::required(GenesisEra::Byron, BYRON),
    EmbeddedGenesisFile::required(GenesisEra::Shelley, SHELLEY),
    EmbeddedGenesisFile::required(GenesisEra::Alonzo, ALONZO),
    EmbeddedGenesisFile::required(GenesisEra::Conway, CONWAY),
    EmbeddedGenesisFile::optional(GenesisEra::Dijkstra, Some(DIJKSTRA)),
];

pub fn load() -> Genesis {
    super::load_embedded(FILES, None)
}

pub fn save(root: &Path) -> std::io::Result<()> {
    super::save_embedded(FILES, root)
}
