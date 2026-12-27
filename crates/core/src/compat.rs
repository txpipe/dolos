//! The contracts this release reads: the `compatibility` a configuration
//! declares, and the identity a persistent store records when it is created.

use std::{fmt::Display, path::PathBuf};

use crate::config::MIGRATION_GUIDE_URL;

/// The `compatibility` values a configuration may declare, the current one
/// first. A persistent store records the current one when it is created, and
/// this release opens only stores that record one of them.
pub const SUPPORTED_CONTRACTS: &[&str] = &["v2-beta.6", "v2-beta.1"];

/// The internal store format that introduced Dijkstra protocol parameter
/// variants (`PParamValue` indices `40..=63`). Older format-1 binaries cannot
/// decode those variants and refuse format-2 stores at open.
pub const STORE_FORMAT_DIJKSTRA_PPARAMS: u32 = 2;

/// The newest internal format this binary writes; it reads every format up
/// to it. Each store records the minimum internal format needed to read it
/// beside its identity, raising it in the same commit whenever a typed write
/// introduces values an older format cannot decode, and durably raising it
/// before an opaque snapshot restore or bulk log ingestion.
pub const STORE_FORMAT: u32 = STORE_FORMAT_DIJKSTRA_PPARAMS;

/// Whether this release opens a store that records `identity`.
pub fn reads_store_identity(identity: &str) -> bool {
    SUPPORTED_CONTRACTS.contains(&identity)
}

/// A persistent store this release refuses to open: one holding data with no
/// identity, written before stores recorded one, one created under a contract
/// this release does not read, or one recording no internal format or a newer
/// one than [`STORE_FORMAT`]. No configuration changes the answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IncompatibleStore {
    /// Which store: `state` or `archive`.
    pub store: &'static str,
    pub path: PathBuf,
    /// The identity the store records; `None` for a store holding data
    /// without one.
    pub found: Option<String>,
    /// The internal format the store records, read only for a store whose
    /// identity is supported: `None` when it records none.
    pub found_format: Option<u32>,
}

impl Display for IncompatibleStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "the {} store at {} ", self.store, self.path.display())?;

        match (&self.found, self.found_format) {
            (Some(found), _) if !reads_store_identity(found) => {
                write!(f, "records the compatibility identity `{found}`")?
            }
            (Some(_), None) => f.write_str("records no internal format")?,
            (Some(_), Some(format)) => write!(
                f,
                "was written in internal format {format} by a newer dolos; this one reads up to \
                 {STORE_FORMAT}"
            )?,
            (None, _) => f.write_str("holds data but records no compatibility identity")?,
        }

        write!(
            f,
            "; this dolos opens stores that record `{}`. Clear the stores (`dolos data reset \
             --yes`), then restore from a snapshot (`dolos bootstrap` with `[bootstrap.stelae]`), \
             replay a Cardano node database (`dolos sync immutabledb <db>`), or \
             sync from genesis (`dolos daemon`); see {MIGRATION_GUIDE_URL}",
            SUPPORTED_CONTRACTS.join("`, `")
        )
    }
}

impl std::error::Error for IncompatibleStore {}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Compatibility;

    #[test]
    fn the_refusal_names_what_it_found_and_the_remedy() {
        for found in [None, Some("v1".to_string())] {
            let message = IncompatibleStore {
                store: "state",
                path: PathBuf::from("data/state"),
                found: found.clone(),
                found_format: None,
            }
            .to_string();

            assert!(message.contains("data/state"), "{message}");
            for contract in SUPPORTED_CONTRACTS {
                assert!(message.contains(&format!("`{contract}`")), "{message}");
            }
            for remedy in [
                "dolos data reset --yes",
                "dolos bootstrap",
                "[bootstrap.stelae]",
                "dolos sync immutabledb <db>",
            ] {
                assert!(message.contains(remedy), "{message}");
            }
            assert!(!message.contains("bootstrap immutabledb"), "{message}");
            assert!(!message.contains("bootstrap stelae"), "{message}");
            assert!(!message.contains("--force"), "{message}");
            assert!(message.contains(MIGRATION_GUIDE_URL), "{message}");

            match found {
                Some(found) => assert!(message.contains(&format!("`{found}`")), "{message}"),
                None => assert!(message.contains("no compatibility identity"), "{message}"),
            }
        }
    }

    #[test]
    fn a_format_refusal_names_the_formats_and_the_remedy() {
        let refusal = |found_format| {
            IncompatibleStore {
                store: "archive",
                path: PathBuf::from("data/archive"),
                found: Some(SUPPORTED_CONTRACTS[0].to_string()),
                found_format,
            }
            .to_string()
        };

        let missing = refusal(None);
        assert!(missing.contains("records no internal format"), "{missing}");

        let newer = refusal(Some(STORE_FORMAT + 1));
        assert!(
            newer.contains(&format!(
                "internal format {} by a newer dolos; this one reads up to {STORE_FORMAT}",
                STORE_FORMAT + 1
            )),
            "{newer}"
        );

        for message in [missing, newer] {
            assert!(message.contains("data/archive"), "{message}");
            for contract in SUPPORTED_CONTRACTS {
                assert!(message.contains(&format!("`{contract}`")), "{message}");
            }
            assert!(message.contains("dolos data reset --yes"), "{message}");
            assert!(message.contains("dolos bootstrap"), "{message}");
            assert!(message.contains(MIGRATION_GUIDE_URL), "{message}");
        }
    }

    #[test]
    fn only_the_supported_contracts_are_read() {
        assert_eq!(Compatibility::current().as_str(), "v2-beta.6");
        assert!(reads_store_identity("v2-beta.6"));
        assert!(reads_store_identity("v2-beta.1"));
        assert!(!reads_store_identity("v2-alpha.2"));
        assert!(!reads_store_identity("v2-beta.2"));
        assert!(!reads_store_identity("v1"));
        assert!(!reads_store_identity(""));
    }
}
