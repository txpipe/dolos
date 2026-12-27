use pallas::ledger::traverse::Era;
use pallas::ledger::traverse::MultiEraBlock;
use pallas::network::miniprotocols::chainsync;

use crate::prelude::*;

fn era_to_header_variant(era: Era) -> Result<u8, Error> {
    match era {
        Era::Byron => Ok(0),
        Era::Shelley => Ok(1),
        Era::Allegra => Ok(2),
        Era::Mary => Ok(3),
        Era::Alonzo => Ok(4),
        Era::Babbage => Ok(5),
        Era::Conway => Ok(6),
        Era::Dijkstra => Ok(7),
        other => Err(Error::server(format!(
            "unsupported era for chainsync header: {other}"
        ))),
    }
}

fn define_byron_prefix(block: &MultiEraBlock) -> Option<(u8, u64)> {
    match block.era() {
        pallas::ledger::traverse::Era::Byron => {
            if block.header().as_eb().is_some() {
                Some((0, 0))
            } else {
                Some((1, 0))
            }
        }
        _ => None,
    }
}

pub fn header_cbor_to_chainsync(block: RawBlock) -> Result<chainsync::HeaderContent, Error> {
    let block = pallas::ledger::traverse::MultiEraBlock::decode(&block).map_err(Error::parse)?;

    let out = chainsync::HeaderContent {
        variant: era_to_header_variant(block.era())?,
        byron_prefix: define_byron_prefix(&block),
        cbor: block.header().cbor().to_vec(),
    };

    Ok(out)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use pallas::ledger::traverse::{Era, MultiEraBlock, MultiEraHeader};

    use super::*;

    #[test]
    fn era_to_header_variant_maps_known_eras() {
        let expected = [
            (Era::Byron, 0),
            (Era::Shelley, 1),
            (Era::Allegra, 2),
            (Era::Mary, 3),
            (Era::Alonzo, 4),
            (Era::Babbage, 5),
            (Era::Conway, 6),
            (Era::Dijkstra, 7),
        ];

        for (era, variant) in expected {
            assert_eq!(era_to_header_variant(era).unwrap(), variant, "{era}");
        }
    }

    #[test]
    fn dijkstra_header_converts_to_variant_seven_and_roundtrips() {
        let raw =
            hex::decode(include_str!("../../crates/cardano/test_data/dijkstra6.block").trim())
                .unwrap();
        let expected = MultiEraBlock::decode(&raw).unwrap();
        let expected_hash = expected.header().hash();

        let content = header_cbor_to_chainsync(Arc::new(raw)).unwrap();

        assert_eq!(content.variant, 7);
        assert_eq!(content.byron_prefix, None);

        let decoded = MultiEraHeader::decode(content.variant, None, &content.cbor).unwrap();
        assert_eq!(decoded.era(), Era::Dijkstra);
        assert_eq!(decoded.hash(), expected_hash);
    }
}
