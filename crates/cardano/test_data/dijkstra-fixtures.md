# Dijkstra fixtures

Copied verbatim from `txpipe/pallas` v1.6.0 `test_data/` (lowercase hex, no trailing newline).

| | |
| --- | --- |
| network | Musashi, network magic 164 |
| node release | ouroboros-leios `prototype-2026w36` |
| ledger commit | `1587f21a7d1306dc590c2749a5c66232ef66aad0` |
| shelley genesis hash | `1944510a4fd91415444285231058f6f6ff0f6f3ff3d0356c76c00c5a77f29567` |
| chain start | 2026-09-07T00:00:00Z, slot length 1, epoch length 21600 |

The fixtures were extracted from the immutable chunks of a relay's chain database with `pallas-hardano`'s chunk reader.

## `dijkstra6.block`

- Chunk/index: `00270/0`
- Slot: `291625`, block: `14278`
- Header hash (blake2b-256 of the header CBOR on that node release): `dec1d7087ff0191191fd3bac1559ae1b9c40b93ad33ec9cfba1f2e4722019a23`
- Size: `3483` bytes, block wrapper tag `8`
- Contents: four transactions carrying five certificates between them (certificate tags `2`, `3`, `7`; body keys `0, 1, 2, 4, 7`; witness key `0`; array outputs; tagged sets)

Note on header hash: Pallas's `MultiEraHeader::hash()` hashes a Dijkstra header over the bytes of its body followed by the bytes of its signature (the later Leios header rule), so `MultiEraHeader::hash()` returns a different value than the blake2b-256 over the whole header CBOR recorded by the `prototype-2026w36` node's secondary index.

## `dijkstra-subtx.tx`

- Block: `0c88b1e221beb608ed37dcfabed93a4a4e8f1ea0ec96f2d93b84c04816d5ddb4`, slot `853600`
- Transaction hash (blake2b-256 over the body): `74e2116ca6e0c809f156aa062a9d4ee8b156322618846f1bdea5d9ad7a206a12`
- Size: `728` bytes, four-element `block_transaction` form as stored in the block
- Contents: top-level body keys `0, 1, 2, 13, 18, 23`, where key `23` (`sub_transactions`) holds one sub transaction whose body carries keys `0, 1, 11, 14, 18` (including `guards` at key `14`)

Pallas v1.6.0's `test_data/` carries no `.block` file containing a sub transaction, so `dijkstra-subtx.tx` is kept in its original four-element `block_transaction` form and can be wrapped into a Dijkstra block in tests via `dolos_testing::blocks::make_dijkstra_block_with_raw_txs`.
