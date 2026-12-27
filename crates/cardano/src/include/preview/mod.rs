use dolos_core::Genesis;
use pallas::crypto::hash::Hasher;
use std::path::Path;

pub const BYRON: &[u8] = include_bytes!("byron.json");
pub const SHELLEY: &[u8] = include_bytes!("shelley.json");
pub const ALONZO: &[u8] = include_bytes!("alonzo.json");
pub const CONWAY: &[u8] = include_bytes!("conway.json");
pub const DIJKSTRA: &[u8] = include_bytes!("dijkstra.json");

pub fn load() -> Genesis {
    let mut hasher = Hasher::<256>::new();
    hasher.input(SHELLEY);
    let shelley_hash = hasher.finalize();

    Genesis {
        alonzo: serde_json::from_slice(ALONZO).unwrap(),
        conway: serde_json::from_slice(CONWAY).unwrap(),
        byron: serde_json::from_slice(BYRON).unwrap(),
        shelley: serde_json::from_slice(SHELLEY).unwrap(),
        dijkstra: Some(serde_json::from_slice(DIJKSTRA).unwrap()),
        force_protocol: None,
        shelley_hash,
    }
}

pub fn save(root: &Path) -> std::io::Result<()> {
    std::fs::write(root.join("byron.json"), BYRON)?;
    std::fs::write(root.join("shelley.json"), SHELLEY)?;
    std::fs::write(root.join("alonzo.json"), ALONZO)?;
    std::fs::write(root.join("conway.json"), CONWAY)?;
    std::fs::write(root.join("dijkstra.json"), DIJKSTRA)?;

    Ok(())
}
