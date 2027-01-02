mod compare;
mod matrix;

use std::collections::HashMap;
use std::io::Write;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use compare::{compare_csvs_with_ignore, extract_row_from_csv, has_data, write_fixture};
use csv_diff::diff_row::DiffByteRecord;
use pallas::ledger::addresses::Network;
use pallas::ledger::primitives::StakeCredential;

use dolos_cardano::ewrap::AppliedReward;
use dolos_cardano::model::{EpochState, EraState, PParamKind, PParamValue, PParamsSet};
use dolos_cardano::pallas_extras;
use dolos_cardano::rupd::StakeSnapshot;
use dolos_cardano::CardanoWorkUnit;
use dolos_cardano::PoolHash;
use dolos_core::{Domain, StateStore};
use dolos_testing::harness::cardano::{copy_dir_recursive, Config, HarnessDomain, LedgerHarness};

fn discover_ground_truths(base: &Path) -> Vec<(String, u64)> {
    let entries = match std::fs::read_dir(base) {
        Ok(entries) => entries,
        Err(_) => return Vec::new(),
    };

    let mut results = Vec::new();

    for entry in entries.flatten() {
        if !entry.file_type().map(|ft| ft.is_dir()).unwrap_or(false) {
            continue;
        }

        let name = entry.file_name();
        let name = name.to_string_lossy();

        // Split on last '-' to get network and epoch
        if let Some(pos) = name.rfind('-') {
            let network = &name[..pos];
            if let Ok(epoch) = name[pos + 1..].parse::<u64>() {
                results.push((network.to_string(), epoch));
            }
        }
    }

    results.sort_by(|a, b| (&a.0, a.1).cmp(&(&b.0, b.1)));
    results
}

// ---------------------------------------------------------------------------
// Upstream discovery
// ---------------------------------------------------------------------------

fn discover_upstreams(base: &Path) -> HashMap<String, Vec<(u64, u64, PathBuf)>> {
    let entries = match std::fs::read_dir(base) {
        Ok(entries) => entries,
        Err(_) => return HashMap::new(),
    };

    let mut upstreams: HashMap<String, Vec<(u64, u64, PathBuf)>> = HashMap::new();

    for entry in entries.flatten() {
        if !entry.file_type().map(|ft| ft.is_dir()).unwrap_or(false) {
            continue;
        }

        let name = entry.file_name();
        let name = name.to_string_lossy();

        // Parse "{network}-{start}-{end}" by splitting on '-'
        let parts: Vec<&str> = name.rsplitn(3, '-').collect();
        if parts.len() == 3 {
            if let (Ok(end), Ok(start)) = (parts[0].parse::<u64>(), parts[1].parse::<u64>()) {
                let network = parts[2].to_string();
                upstreams
                    .entry(network)
                    .or_default()
                    .push((start, end, entry.path()));
            }
        }
    }

    for ranges in upstreams.values_mut() {
        ranges.sort_by_key(|(start, end, _)| (*start, *end));
    }

    upstreams
}

fn upstream_dir_for(
    upstreams: &HashMap<String, Vec<(u64, u64, PathBuf)>>,
    network: &str,
    epoch: u64,
) -> PathBuf {
    let ranges = upstreams
        .get(network)
        .unwrap_or_else(|| panic!("no upstream directories found for network {network}"));

    ranges
        .iter()
        .find(|(start, end, _)| *start <= epoch && epoch <= *end)
        .map(|(_, _, path)| path.clone())
        .unwrap_or_else(|| {
            panic!("no upstream directory covers epoch {epoch} for network {network}")
        })
}

// ---------------------------------------------------------------------------
// Tracing
// ---------------------------------------------------------------------------

fn init_tracing() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("dolos_cardano=info,dolos_cardano::rupd::loading=debug")
        .with_writer(std::io::stderr)
        .try_init();
}

// ---------------------------------------------------------------------------
// RUPD dump helpers
// ---------------------------------------------------------------------------

fn bech32_pool(pool: &PoolHash) -> std::io::Result<String> {
    let hrp = bech32::Hrp::parse_unchecked("pool");
    bech32::encode::<bech32::Bech32>(hrp, pool.as_slice()).map_err(std::io::Error::other)
}

fn dump_delegation_csv(
    snapshot: &StakeSnapshot,
    out_dir: &Path,
    epoch: u64,
) -> std::io::Result<()> {
    let path = out_dir.join(format!("delegation-{}.csv", epoch));
    let file = std::fs::File::create(&path)?;
    let mut writer = std::io::BufWriter::new(file);

    writeln!(writer, "pool_bech32,pool_hash,total_lovelace")?;

    let mut rows = Vec::with_capacity(snapshot.pool_stake.len());
    for (pool, stake) in snapshot.pool_stake.iter() {
        let pool_bech32 = bech32_pool(pool)?;
        let pool_hash = hex::encode(pool.as_slice());
        rows.push((pool_bech32, pool_hash, *stake));
    }

    rows.sort_by(|a, b| a.0.cmp(&b.0));

    for (pool_bech32, pool_hash, stake) in rows {
        writeln!(writer, "{},{},{}", pool_bech32, pool_hash, stake)?;
    }

    Ok(())
}

/// Write the per-account stake gathered from every shard of one RUPD.
fn dump_stake_csv(
    accounts: &[(PoolHash, StakeCredential, u64)],
    network: Network,
    out_dir: &Path,
    epoch: u64,
) -> std::io::Result<()> {
    let path = out_dir.join(format!("stake-{}.csv", epoch));
    let file = std::fs::File::create(&path)?;
    let mut writer = std::io::BufWriter::new(file);

    writeln!(writer, "stake,pool,lovelace")?;

    let mut rows = Vec::with_capacity(accounts.len());
    for (pool, credential, stake) in accounts {
        let address = pallas_extras::stake_credential_to_address(network, credential);
        let stake_address = address.to_bech32().map_err(std::io::Error::other)?;
        let pool_bech32 = bech32_pool(pool)?;
        rows.push((stake_address, pool_bech32, *stake));
    }

    rows.sort_by(|a, b| (&a.0, &a.1).cmp(&(&b.0, &b.1)));

    for (stake_address, pool_bech32, stake) in rows {
        writeln!(writer, "{},{},{}", stake_address, pool_bech32, stake)?;
    }

    Ok(())
}

/// Dump rewards that were actually applied (spendable) during the
/// `Ewrap` phase. Filters out rewards for accounts that deregistered
/// between RUPD and the boundary.
fn dump_applied_rewards_csv(
    applied_rewards: &[AppliedReward],
    network: Network,
    out_dir: &Path,
    epoch: u64,
) -> std::io::Result<()> {
    let path = out_dir.join(format!("rewards-{}.csv", epoch));
    let file = std::fs::File::create(&path)?;
    let mut writer = std::io::BufWriter::new(file);

    writeln!(writer, "stake,pool,amount,type,earned_epoch")?;

    let mut rows = Vec::new();
    for reward in applied_rewards {
        if reward.amount == 0 {
            continue;
        }

        let address = pallas_extras::stake_credential_to_address(network, &reward.credential);
        let stake_address = address.to_bech32().map_err(std::io::Error::other)?;
        let pool_bech32 = bech32_pool(&reward.pool)?;
        let rtype = if reward.as_leader { "leader" } else { "member" };

        rows.push((stake_address, pool_bech32, reward.amount, rtype, epoch));
    }

    rows.sort_by(|a, b| (&a.0, &a.1, &a.3).cmp(&(&b.0, &b.1, &b.3)));

    for (stake, pool, amount, rtype, earned) in rows {
        writeln!(writer, "{},{},{},{},{}", stake, pool, amount, rtype, earned)?;
    }

    Ok(())
}

// ---------------------------------------------------------------------------
// CSV dump helpers
// ---------------------------------------------------------------------------

fn rational_to_f64(r: &pallas::ledger::primitives::RationalNumber) -> f64 {
    if r.denominator == 0 {
        0.0
    } else {
        r.numerator as f64 / r.denominator as f64
    }
}

fn get_rational(pparams: &PParamsSet, kind: PParamKind) -> f64 {
    match pparams.get(kind) {
        Some(
            PParamValue::ExpansionRate(r)
            | PParamValue::TreasuryGrowthRate(r)
            | PParamValue::DecentralizationConstant(r)
            | PParamValue::PoolPledgeInfluence(r),
        ) => rational_to_f64(r),
        _ => 0.0,
    }
}

/// Write a single-row epochs CSV from an EpochState.
fn write_epoch_row(epoch: &EpochState, path: &Path) -> Result<()> {
    let mut wtr =
        csv::Writer::from_path(path).with_context(|| format!("creating {}", path.display()))?;

    wtr.write_record([
        "epoch_no",
        "protocol_major",
        "treasury",
        "reserves",
        "rewards",
        "utxo",
        "deposits_stake",
        "fees",
        "nonce",
        "block_count",
    ])?;

    let nonce = epoch
        .nonces
        .as_ref()
        .map(|x| hex::encode(x.active))
        .unwrap_or_default();

    let rolling = epoch.rolling.live();
    let pparams = epoch.pparams.live();
    let protocol_major = pparams
        .as_ref()
        .and_then(|x| x.protocol_major())
        .unwrap_or_default();

    wtr.write_record(&[
        epoch.number.to_string(),
        protocol_major.to_string(),
        epoch.initial_pots.treasury.to_string(),
        epoch.initial_pots.reserves.to_string(),
        epoch.initial_pots.rewards.to_string(),
        epoch.initial_pots.utxos.to_string(),
        epoch.initial_pots.stake_deposits().to_string(),
        epoch.initial_pots.fees.to_string(),
        nonce,
        rolling
            .map(|x| x.blocks_minted)
            .unwrap_or_default()
            .to_string(),
    ])?;

    wtr.flush()?;
    Ok(())
}

/// Write a single-row pparams CSV from an EpochState.
fn write_pparam_row(epoch: &EpochState, path: &Path) -> Result<()> {
    let mut wtr =
        csv::Writer::from_path(path).with_context(|| format!("creating {}", path.display()))?;

    wtr.write_record([
        "epoch_no",
        "protocol_major",
        "protocol_minor",
        "min_fee_a",
        "min_fee_b",
        "key_deposit",
        "pool_deposit",
        "expansion_rate",
        "treasury_growth_rate",
        "decentralisation",
        "desired_pool_number",
        "min_pool_cost",
        "influence",
    ])?;

    let pparams = epoch.pparams.live();
    if let Some(pparams) = pparams.as_ref() {
        let (major, minor) = pparams.protocol_version().unwrap_or((0, 0));

        wtr.write_record(&[
            epoch.number.to_string(),
            major.to_string(),
            minor.to_string(),
            pparams.min_fee_a().unwrap_or(0).to_string(),
            pparams.min_fee_b().unwrap_or(0).to_string(),
            pparams.key_deposit().unwrap_or(0).to_string(),
            pparams.pool_deposit().unwrap_or(0).to_string(),
            get_rational(pparams, PParamKind::ExpansionRate).to_string(),
            get_rational(pparams, PParamKind::TreasuryGrowthRate).to_string(),
            get_rational(pparams, PParamKind::DecentralizationConstant).to_string(),
            pparams
                .desired_number_of_stake_pools()
                .unwrap_or(0)
                .to_string(),
            pparams.min_pool_cost().unwrap_or(0).to_string(),
            get_rational(pparams, PParamKind::PoolPledgeInfluence).to_string(),
        ])?;
    }

    wtr.flush()?;
    Ok(())
}

fn dump_eras(state: &impl StateStore, last_epoch: u64, path: &Path) -> Result<()> {
    let eras = state
        .iter_entities_typed::<EraState>(None)
        .context("iterating eras")?
        .map(|result| result.map(|(_key, era)| era))
        .collect::<Result<Vec<_>, _>>()
        .context("decoding era")?;

    write_eras_csv(&eras, last_epoch, path)
}

/// Write the eras that start by `last_epoch`, the subject epoch. The replay
/// stops once the next epoch has started, so an era that begins there is
/// already in state, past what the ground truth covers.
fn write_eras_csv(eras: &[EraState], last_epoch: u64, path: &Path) -> Result<()> {
    let mut wtr =
        csv::Writer::from_path(path).with_context(|| format!("creating {}", path.display()))?;

    wtr.write_record(["protocol", "start_epoch", "epoch_length", "slot_length"])?;

    for era in eras.iter().filter(|era| era.start.epoch <= last_epoch) {
        wtr.write_record(&[
            era.protocol.to_string(),
            era.start.epoch.to_string(),
            era.epoch_length.to_string(),
            era.slot_length.to_string(),
        ])?;
    }

    wtr.flush()?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Core test runner
// ---------------------------------------------------------------------------

#[allow(clippy::too_many_arguments)]
fn run_epoch_pots_test(
    network: &str,
    subject_epoch: u64,
    seed_dir: &Path,
    upstream_dir: &Path,
    performance_epochs: &str,
    gt_pparams: &str,
    gt_eras: &str,
    gt_delegation: &str,
    gt_stake: &str,
    gt_rewards: &str,
) -> Result<()> {
    // stop_epoch = subject + 1 so the subject epoch completes fully
    let stop_epoch = subject_epoch + 1;

    // Delegation, stake and rewards are compared for the subject's
    // performance epoch, so only that epoch's RUPD and Ewrap are dumped.
    let performance_epoch = subject_epoch.saturating_sub(2);

    let genesis = match network {
        "mainnet" => dolos_cardano::include::mainnet::load(),
        "preprod" => dolos_cardano::include::preprod::load(),
        "preview" => dolos_cardano::include::preview::load(),
        other => anyhow::bail!("unsupported network: {other}"),
    };

    let keep_dir = std::env::var("EPOCH_POTS_KEEP_DIR")
        .map(|v| !v.is_empty() && v != "0" && v.to_lowercase() != "false")
        .unwrap_or(false);

    let tmp = tempfile::Builder::new()
        .prefix("epoch_pots_")
        .tempdir()
        .context("creating temp dir")?;
    let tmp_path = tmp.path().to_path_buf();

    if keep_dir {
        let _ = tmp.keep();
    }

    let work_state_dir = tmp_path.join("state");
    copy_dir_recursive(&seed_dir.join("state"), &work_state_dir).context("copying seed state")?;

    eprintln!(
        "running epoch_pots test: network={}, subject_epoch={}, stop_epoch={}, work_dir={}{}",
        network,
        subject_epoch,
        stop_epoch,
        tmp_path.display(),
        if keep_dir { " (KEEP)" } else { "" }
    );

    let harness = LedgerHarness::new(Config {
        state_dir: work_state_dir,
        immutable_dir: upstream_dir.join("immutable"),
        genesis,
        chain: dolos_cardano::CardanoLogicConfig {
            stop_epoch: Some(stop_epoch),
            ..Default::default()
        },
    })
    .map_err(|e| anyhow::anyhow!("{e}"))?;

    let dumps_dir = tmp_path.join("dumps");
    std::fs::create_dir_all(&dumps_dir)?;

    let cardano_network = dolos_cardano::network_from_genesis(&harness.domain().genesis());

    // Capture the completed subject epoch via the estart callback.
    // When estart fires for epoch N+1, ended_state() holds the completed epoch N.
    let mut captured_epoch: Option<EpochState> = None;

    // Accumulate applied rewards across all Ewrap work units for the
    // subject boundary. Each shard holds only its own slice in memory, but
    // the test harness needs the full set at the end for the CSV dump.
    let mut accumulated_applied: Vec<AppliedReward> = Vec::new();
    let mut accumulated_ending_epoch: Option<u64> = None;

    // Each RUPD shard's `load()` replaces the snapshot's per-account map,
    // so the stake rows are gathered shard by shard and dumped after
    // finalize.
    let mut accumulated_stake: Vec<(PoolHash, StakeCredential, u64)> = Vec::new();

    harness
        .run(100, |_domain, work, shard_index| {
            // The harness fires this callback once per shard (with
            // `shard_index = 0..total_shards`) and once after `finalize()`
            // (with `shard_index == total_shards`). Per-shard introspection
            // gates on `shard_index < total`; post-finalize introspection
            // gates on equality.
            let total = dolos_core::WorkUnit::<HarnessDomain>::total_shards(work).get();
            let post_finalize = shard_index == total;

            match work {
                CardanoWorkUnit::Estart(estart) if post_finalize => {
                    // Estart's `finalize()` ran the global Estart
                    // pass; `ended_state()` now holds the just-closed epoch.
                    if let Some(ended) = estart.ended_state() {
                        if ended.number == subject_epoch {
                            captured_epoch = Some(ended.clone());
                        }
                    }
                }
                CardanoWorkUnit::Rupd(rupd) if !post_finalize => {
                    if shard_index == 0 {
                        accumulated_stake.clear();
                    }
                    if let Some(w) = rupd.work() {
                        if w.stake_epochs().map(|(_, epoch)| epoch) == Some(performance_epoch) {
                            accumulated_stake.extend(w.snapshot.iter_accounts().map(
                                |(pool, credential, stake)| (*pool, credential.clone(), *stake),
                            ));
                        }
                    }
                }
                CardanoWorkUnit::Rupd(rupd) => {
                    // Post-finalize: delegation comes from the global pool
                    // totals, stake from every shard's accounts.
                    if let Some(w) = rupd.work() {
                        if w.stake_epochs().map(|(_, epoch)| epoch) == Some(performance_epoch) {
                            if let Err(e) =
                                dump_delegation_csv(&w.snapshot, &dumps_dir, performance_epoch)
                            {
                                eprintln!("failed to dump delegation csv: {e}");
                            }
                            if let Err(e) = dump_stake_csv(
                                &accumulated_stake,
                                cardano_network,
                                &dumps_dir,
                                performance_epoch,
                            ) {
                                eprintln!("failed to dump stake csv: {e}");
                            }
                        }
                    }
                    accumulated_stake.clear();
                }
                CardanoWorkUnit::Ewrap(shard) if !post_finalize => {
                    if shard_index == 0 {
                        // First shard of this boundary — reset accumulator
                        // and capture the ending epoch.
                        accumulated_applied.clear();
                        if let Some(boundary) = shard.boundary() {
                            accumulated_ending_epoch = Some(boundary.ending_state().number);
                        }
                    }
                    if let Some(boundary) = shard.boundary() {
                        accumulated_applied.extend(boundary.applied_rewards.iter().cloned());
                    }
                }
                CardanoWorkUnit::Ewrap(_) => {
                    // Post-finalize (Ewrap pass): dump accumulated rewards.
                    if let Some(ending_epoch) = accumulated_ending_epoch.take() {
                        if ending_epoch >= 1 && ending_epoch - 1 == performance_epoch {
                            if let Err(e) = dump_applied_rewards_csv(
                                &accumulated_applied,
                                cardano_network,
                                &dumps_dir,
                                performance_epoch,
                            ) {
                                eprintln!("failed to dump rewards csv: {e}");
                            }
                        }
                        accumulated_applied.clear();
                    }
                }
                _ => {}
            }
        })
        .map_err(|e| anyhow::anyhow!("{e}"))?;

    let epoch = captured_epoch
        .with_context(|| format!("epoch {subject_epoch} was never completed during the run"))?;

    eprintln!(
        "captured completed epoch {} from estart callback",
        epoch.number
    );

    let gt_dir = tmp_path.join("ground-truth");
    std::fs::create_dir_all(&gt_dir)?;

    let mut failures = Vec::new();
    let epoch_str = subject_epoch.to_string();

    // Epochs: single-row comparison
    {
        let dolos_path = dumps_dir.join("epochs.csv");
        let gt_path = gt_dir.join("epochs.csv");
        eprintln!("\nComparing epochs (subject epoch {})", subject_epoch);

        write_epoch_row(&epoch, &dolos_path)?;
        extract_row_from_csv(performance_epochs, &epoch_str, &gt_path)?;

        match compare_csvs_with_ignore(&dolos_path, &gt_path, &[0], 20, |_| false) {
            Ok(n) if n > 0 => failures.push(format!("epochs ({n} diffs)")),
            Err(e) => failures.push(format!("epochs compare failed: {e}")),
            _ => {}
        }
    }

    // PParams: single-row comparison
    {
        let dolos_path = dumps_dir.join("pparams.csv");
        let gt_path = gt_dir.join("pparams.csv");
        eprintln!("\nComparing pparams (subject epoch {})", subject_epoch);

        write_pparam_row(&epoch, &dolos_path)?;
        extract_row_from_csv(gt_pparams, &epoch_str, &gt_path)?;

        match compare_csvs_with_ignore(&dolos_path, &gt_path, &[0], 20, |_| false) {
            Ok(n) if n > 0 => failures.push(format!("pparams ({n} diffs)")),
            Err(e) => failures.push(format!("pparams compare failed: {e}")),
            _ => {}
        }
    }

    // Eras: full comparison
    {
        let dolos_path = dumps_dir.join("eras.csv");
        let gt_path = gt_dir.join("eras.csv");
        eprintln!("\nComparing eras");

        dump_eras(harness.state(), subject_epoch, &dolos_path)?;
        write_fixture(gt_eras, &gt_path)?;

        match compare_csvs_with_ignore(&dolos_path, &gt_path, &[0], 20, |diff| {
            let record = match diff {
                DiffByteRecord::Add(info) | DiffByteRecord::Delete(info) => info.byte_record(),
                DiffByteRecord::Modify { add, .. } => add.byte_record(),
            };
            record
                .get(0)
                .and_then(|v| std::str::from_utf8(v).ok())
                .and_then(|v| v.parse::<u16>().ok())
                .map(|p| p < 2)
                .unwrap_or(false)
        }) {
            Ok(n) if n > 0 => failures.push(format!("eras ({n} diffs)")),
            Err(e) => failures.push(format!("eras compare failed: {e}")),
            _ => {}
        }
    }

    // Delegation, stake, rewards: compare RUPD dumps against ground truth

    // Delegation
    {
        let dolos_path = dumps_dir.join(format!("delegation-{}.csv", performance_epoch));
        let gt_path = gt_dir.join(format!("delegation-{}.csv", performance_epoch));

        if has_data(gt_delegation) && dolos_path.exists() {
            eprintln!("\nComparing delegation (epoch {})", performance_epoch);
            write_fixture(gt_delegation, &gt_path)?;

            match compare_csvs_with_ignore(&dolos_path, &gt_path, &[0], 20, |_| false) {
                Ok(n) if n > 0 => failures.push(format!("delegation ({n} diffs)")),
                Err(e) => failures.push(format!("delegation compare failed: {e}")),
                _ => {}
            }
        } else {
            eprintln!(
                "\nSkipping delegation (epoch {}): no data",
                performance_epoch
            );
        }
    }

    // Stake
    {
        let dolos_path = dumps_dir.join(format!("stake-{}.csv", performance_epoch));
        let gt_path = gt_dir.join(format!("stake-{}.csv", performance_epoch));

        if has_data(gt_stake) && dolos_path.exists() {
            eprintln!("\nComparing stake (epoch {})", performance_epoch);
            write_fixture(gt_stake, &gt_path)?;

            match compare_csvs_with_ignore(&dolos_path, &gt_path, &[0, 1], 20, |_| false) {
                Ok(n) if n > 0 => failures.push(format!("stake ({n} diffs)")),
                Err(e) => failures.push(format!("stake compare failed: {e}")),
                _ => {}
            }
        } else {
            eprintln!("\nSkipping stake (epoch {}): no data", performance_epoch);
        }
    }

    // Rewards
    {
        let dolos_path = dumps_dir.join(format!("rewards-{}.csv", performance_epoch));
        let gt_path = gt_dir.join(format!("rewards-{}.csv", performance_epoch));

        if has_data(gt_rewards) && dolos_path.exists() {
            eprintln!("\nComparing rewards (epoch {})", performance_epoch);
            write_fixture(gt_rewards, &gt_path)?;

            match compare_csvs_with_ignore(&dolos_path, &gt_path, &[0, 1, 3, 4], 20, |_| false) {
                Ok(n) if n > 0 => failures.push(format!("rewards ({n} diffs)")),
                Err(e) => failures.push(format!("rewards compare failed: {e}")),
                _ => {}
            }
        } else {
            eprintln!("\nSkipping rewards (epoch {}): no data", performance_epoch);
        }
    }

    if !failures.is_empty() {
        panic!(
            "\nMismatches for {network} subject epoch {subject_epoch}:\n  - {}",
            failures.join("\n  - ")
        );
    }

    Ok(())
}

// ---------------------------------------------------------------------------
// Test functions
// ---------------------------------------------------------------------------

fn discover_seeds(base: &Path) -> HashMap<String, Vec<u64>> {
    let entries = match std::fs::read_dir(base) {
        Ok(entries) => entries,
        Err(_) => return HashMap::new(),
    };

    let mut seeds: HashMap<String, Vec<u64>> = HashMap::new();

    for entry in entries.flatten() {
        if !entry.file_type().map(|ft| ft.is_dir()).unwrap_or(false) {
            continue;
        }

        let name = entry.file_name();
        let name = name.to_string_lossy();

        if let Some(pos) = name.rfind('-') {
            let network = &name[..pos];
            if let Ok(epoch) = name[pos + 1..].parse::<u64>() {
                seeds.entry(network.to_string()).or_default().push(epoch);
            }
        }
    }

    for epochs in seeds.values_mut() {
        epochs.sort();
    }

    seeds
}

fn nearest_lower_seed(available: &[u64], subject_epoch: u64, network: &str) -> u64 {
    available
        .iter()
        .copied()
        .filter(|epoch| *epoch <= subject_epoch)
        .max()
        .unwrap_or_else(|| panic!("no seed available for {network} <= {subject_epoch}"))
}

fn seed_dir_for(
    base: &Path,
    seeds: &HashMap<String, Vec<u64>>,
    network: &str,
    subject_epoch: u64,
) -> PathBuf {
    let available = seeds
        .get(network)
        .unwrap_or_else(|| panic!("no seed directories found for network {network}"));

    let seed_epoch = nearest_lower_seed(available, subject_epoch, network);

    base.join(format!("{network}-{seed_epoch}"))
}

fn read_ground_truth(path: &Path) -> Result<String> {
    std::fs::read_to_string(path)
        .with_context(|| format!("reading ground truth {}", path.display()))
}

#[test]
fn epoch_tests() {
    let fixture_base = match std::env::var("DOLOS_FIXTURE_DIR") {
        Ok(v) => PathBuf::from(v),
        Err(_) => {
            eprintln!("DOLOS_FIXTURE_DIR not set, skipping epoch tests");
            return;
        }
    };
    let gt_base = fixture_base.join("ground-truth");
    let seed_base = fixture_base.join("seeds");
    let upstream_base = fixture_base.join("upstream");

    let ground_truths = discover_ground_truths(&gt_base);

    if ground_truths.is_empty() {
        eprintln!("no ground-truth directories found, skipping epoch tests");
        return;
    }

    init_tracing();

    let seeds = discover_seeds(&seed_base);
    let upstreams = discover_upstreams(&upstream_base);

    let mut failures = Vec::new();

    for (network, epoch) in &ground_truths {
        eprintln!("\n=== Running epoch test: {network}-{epoch} ===\n");

        let snapshot = epoch - 2;
        let seed_dir = seed_dir_for(&seed_base, &seeds, network, *epoch);
        let upstream_dir = upstream_dir_for(&upstreams, network, *epoch);
        let gt_dir = gt_base.join(format!("{network}-{epoch}"));

        let epochs = match read_ground_truth(&gt_dir.join("epochs.csv")) {
            Ok(v) => v,
            Err(e) => {
                failures.push(format!("{network}-{epoch}: {e}"));
                continue;
            }
        };
        let pparams = match read_ground_truth(&gt_dir.join("pparams.csv")) {
            Ok(v) => v,
            Err(e) => {
                failures.push(format!("{network}-{epoch}: {e}"));
                continue;
            }
        };
        let eras = match read_ground_truth(&gt_dir.join("eras.csv")) {
            Ok(v) => v,
            Err(e) => {
                failures.push(format!("{network}-{epoch}: {e}"));
                continue;
            }
        };
        let delegation = match read_ground_truth(&gt_dir.join(format!("delegation-{snapshot}.csv")))
        {
            Ok(v) => v,
            Err(e) => {
                failures.push(format!("{network}-{epoch}: {e}"));
                continue;
            }
        };
        let stake = match read_ground_truth(&gt_dir.join(format!("stake-{snapshot}.csv"))) {
            Ok(v) => v,
            Err(e) => {
                failures.push(format!("{network}-{epoch}: {e}"));
                continue;
            }
        };
        let rewards = match read_ground_truth(&gt_dir.join("rewards.csv")) {
            Ok(v) => v,
            Err(e) => {
                failures.push(format!("{network}-{epoch}: {e}"));
                continue;
            }
        };

        if let Err(e) = run_epoch_pots_test(
            network,
            *epoch,
            &seed_dir,
            &upstream_dir,
            &epochs,
            &pparams,
            &eras,
            &delegation,
            &stake,
            &rewards,
        ) {
            failures.push(format!("{network}-{epoch}: {e}"));
        }
    }

    if !failures.is_empty() {
        panic!("\nEpoch test failures:\n  - {}", failures.join("\n  - "));
    }
}

#[test]
fn eras_dump_stops_at_the_subject_epoch() {
    use dolos_cardano::model::EraBoundary;

    let era = |protocol, epoch| EraState {
        start: EraBoundary {
            epoch,
            slot: 0,
            timestamp: 0,
        },
        end: None,
        epoch_length: 432000,
        slot_length: 1,
        protocol,
    };
    let eras = [era(1, 0), era(9, 507), era(10, 537)];

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("eras.csv");
    let start_epochs = |last_epoch| {
        write_eras_csv(&eras, last_epoch, &path).unwrap();
        csv::Reader::from_path(&path)
            .unwrap()
            .records()
            .map(|record| record.unwrap()[1].to_string())
            .collect::<Vec<_>>()
    };

    // The era the replay's last Estart opened is past the subject.
    assert_eq!(start_epochs(536), ["0", "507"]);
    assert_eq!(start_epochs(537), ["0", "507", "537"]);
}
