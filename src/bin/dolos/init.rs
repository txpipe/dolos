use clap::Parser;
use dolos_cardano::networks::{self, KnownNetwork, Peer};
use dolos_core::config::{
    BootstrapCacheConfig, BootstrapConfig, ChainConfig, GrpcConfig, HistoryConfig, HistoryMode,
    HistoryWindow, MinibfConfig, MinikupoConfig, PeerConfig, RelayConfig, RootConfig,
    StelaeBootstrapConfig, TrpConfig, UpstreamConfig, ARCHIVE_CACHE_NAMESPACES,
    OFFCHAIN_CACHE_NAMESPACES,
};
use inquire::{Confirm, MultiSelect, Select, Text};
use miette::{Context as _, IntoDiagnostic};
use std::{fmt::Display, io::IsTerminal as _, path::Path};

fn chain_config(network: &KnownNetwork) -> ChainConfig {
    ChainConfig::known(network.name)
}

#[derive(Debug, Clone)]
pub enum HistoryPrunningOptions {
    Keep1Day,
    Keep1Week,
    Keep1Month,
    KeepEverything,
    Custom(u64),
}

impl HistoryPrunningOptions {
    const VARIANTS: &'static [Self] = &[
        Self::Keep1Day,
        Self::Keep1Week,
        Self::Keep1Month,
        Self::KeepEverything,
    ];
}

impl Display for HistoryPrunningOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Keep1Day => f.write_str("1 day"),
            Self::Keep1Week => f.write_str("1 week"),
            Self::Keep1Month => f.write_str("1 month"),
            Self::KeepEverything => f.write_str("keep everything"),
            Self::Custom(x) => write!(f, "{x} slots"),
        }
    }
}

impl From<HistoryPrunningOptions> for HistoryConfig {
    fn from(value: HistoryPrunningOptions) -> Self {
        let slots = match value {
            HistoryPrunningOptions::KeepEverything => return HistoryConfig::default(),
            HistoryPrunningOptions::Keep1Day => 24 * 60 * 60,
            HistoryPrunningOptions::Keep1Week => 7 * 24 * 60 * 60,
            HistoryPrunningOptions::Keep1Month => 30 * 24 * 60 * 60,
            HistoryPrunningOptions::Custom(x) => x,
        };

        HistoryConfig::rolling(HistoryWindow::slots(slots))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AvailableApi {
    UtxoRpc,
    Minibf,
    Minikupo,
    Trp,
    #[cfg(unix)]
    Ouroboros,
}

impl Display for AvailableApi {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::UtxoRpc => f.write_str("UTxO RPC (gRPC): Performant API for UTxO blockchains"),
            Self::Minibf => f.write_str("Mini-Blockfrost (HTTP): Blockfrost-compatible API"),
            Self::Minikupo => f.write_str("Mini-Kupo (HTTP): Kupo-compatible API"),
            Self::Trp => f.write_str("TRP (JSON-RPC): Tx3 transaction resolver protocol"),
            #[cfg(unix)]
            Self::Ouroboros => {
                f.write_str("Ouroboros (unix socket): node-to-client compatible API")
            }
        }
    }
}

impl AvailableApi {
    #[cfg(unix)]
    const VARIANTS: &'static [Self] = &[
        Self::UtxoRpc,
        Self::Minibf,
        Self::Minikupo,
        Self::Trp,
        Self::Ouroboros,
    ];

    #[cfg(windows)]
    const VARIANTS: &'static [Self] = &[Self::UtxoRpc, Self::Minibf, Self::Minikupo, Self::Trp];
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum RemotePeerChoice {
    Preset(Peer),
    Other,
}

impl Display for RemotePeerChoice {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RemotePeerChoice::Preset(preset) => {
                write!(f, "{} ({})", preset.name, preset.address)
            }
            RemotePeerChoice::Other => f.write_str("Other"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
enum BootstrapMethod {
    Snapshot,
    Mithril,
    Immutabledb,
    Upstream,
}

impl BootstrapMethod {
    const VARIANTS: &'static [Self] = &[
        Self::Snapshot,
        Self::Mithril,
        Self::Immutabledb,
        Self::Upstream,
    ];
}

impl Display for BootstrapMethod {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Snapshot => f.write_str("Stelae snapshot"),
            Self::Mithril => f.write_str("Mithril snapshot"),
            Self::Immutabledb => f.write_str("Local ImmutableDB"),
            Self::Upstream => f.write_str("Upstream peer"),
        }
    }
}

fn allowed_warm_namespaces(history: &HistoryConfig) -> Vec<&'static str> {
    let mut allowed = Vec::new();
    if history.mode == HistoryMode::Full {
        allowed.extend_from_slice(ARCHIVE_CACHE_NAMESPACES);
    }
    allowed.extend_from_slice(OFFCHAIN_CACHE_NAMESPACES);
    allowed
}

fn every_start_candidates(allowed: &[&'static str], once: &[&str]) -> Vec<&'static str> {
    allowed
        .iter()
        .copied()
        .filter(|ns| !once.contains(ns))
        .collect()
}

fn prune_disallowed_cache(config: &mut RootConfig) {
    let allowed = config
        .storage
        .cache
        .enabled
        .then(|| allowed_warm_namespaces(&config.history));
    let Some(bootstrap) = config.bootstrap.as_mut() else {
        return;
    };
    if let Some(cache) = bootstrap.cache.as_mut() {
        let keep = |ns: &String| allowed.as_ref().is_some_and(|a| a.contains(&ns.as_str()));
        cache.once.retain(keep);
        cache.every_start.retain(keep);
        if cache.is_empty() {
            bootstrap.cache = None;
        }
    }
    if bootstrap.stelae.is_none() && bootstrap.cache.is_none() {
        config.bootstrap = None;
    }
}

#[derive(Debug, Parser)]
pub struct Args {
    /// Use one of the well-known networks
    #[arg(long, value_parser = crate::common::parse_known_network)]
    known_network: Option<&'static KnownNetwork>,

    /// Remote peer to use as source
    #[arg(long)]
    remote_peer: Option<String>,

    /// How much history of the chain to keep on disk
    #[arg(long)]
    max_chain_history: Option<u64>,

    /// How the node loads its initial chain data (default: snapshot on a known
    /// network)
    #[arg(long, value_enum)]
    bootstrap: Option<BootstrapMethod>,

    /// Stelae snapshot source (`oci://HOST/PATH` or `file://DIR`)
    #[arg(long, value_name = "URL")]
    snapshot_source: Option<String>,

    /// Stelae snapshot point (`latest` or `epoch-N`)
    #[arg(long, value_name = "POINT")]
    snapshot_point: Option<String>,

    /// Cache namespaces to warm once per volume
    #[arg(long, value_name = "NS", value_delimiter = ',', num_args = 1..)]
    warm_once: Option<Vec<String>>,

    /// Cache namespaces to warm on every bootstrap run
    #[arg(long, value_name = "NS", value_delimiter = ',', num_args = 1..)]
    warm_every_start: Option<Vec<String>>,

    /// Serve clients via gRPC
    #[arg(long)]
    serve_grpc: Option<bool>,

    /// Serve clients minibf via HTTP
    #[arg(long)]
    serve_minibf: Option<bool>,

    /// Serve clients via a MiniKupo-compatible HTTP endpoint
    #[arg(long)]
    serve_minikupo: Option<bool>,

    /// Serve clients TRP
    #[arg(long)]
    serve_trp: Option<bool>,

    /// Serve clients via Ouroboros
    #[arg(long)]
    serve_ouroboros: Option<bool>,

    /// Enable relay operations
    #[arg(long)]
    enable_relay: Option<bool>,
}

struct ConfigEditor {
    config: RootConfig,
    bootstrap_method: Option<BootstrapMethod>,
}

impl Default for ConfigEditor {
    fn default() -> Self {
        let editor = Self {
            config: RootConfig::new(chain_config(&networks::MAINNET)),
            bootstrap_method: None,
        };

        let editor = editor
            .apply_serve_grpc(Some(true))
            .apply_serve_minibf(Some(true))
            .apply_serve_minikupo(Some(true))
            .apply_serve_trp(Some(true));

        #[cfg(unix)]
        let editor = editor.apply_serve_ouroboros(Some(true));

        editor
    }
}

impl ConfigEditor {
    fn from_existing(config: RootConfig) -> Self {
        let bootstrap_method = config
            .bootstrap
            .as_ref()
            .and_then(|b| b.stelae.as_ref())
            .map(|_| BootstrapMethod::Snapshot);

        Self {
            config,
            bootstrap_method,
        }
    }

    fn default_stelae_source(&self) -> Option<&'static str> {
        KnownNetwork::by_name(&self.config.chain.network).map(|n| n.stelae.registry)
    }

    /// Switching networks drops the peer and registry-specific snapshot
    /// settings chosen for the previous one. Names resolve without regard to
    /// case, so `Preview` is not a switch to `preview`.
    fn apply_known_network(mut self, network: Option<&'static KnownNetwork>) -> Self {
        if let Some(network) = network {
            let current = KnownNetwork::by_name(&self.config.chain.network);

            if !current.is_some_and(|current| std::ptr::eq(current, network)) {
                self.config.upstream = None;
                if let Some(stelae) = self
                    .config
                    .bootstrap
                    .as_mut()
                    .and_then(|b| b.stelae.as_mut())
                {
                    stelae.source = None;
                    stelae.point = StelaeBootstrapConfig::DEFAULT_POINT.to_string();
                    stelae.insecure = false;
                }
            }

            self.config.chain = chain_config(network);
        }

        self
    }

    /// `[upstream]` is written only for a peer other than the network's
    /// default, which the node uses without it.
    fn apply_remote_peer(mut self, value: Option<&String>) -> Self {
        if let Some(remote_peer) = value {
            let default = KnownNetwork::by_name(&self.config.chain.network).map(|x| x.default_peer);

            self.config.upstream =
                (default != Some(remote_peer.as_str())).then(|| UpstreamConfig::peer(remote_peer));
        }

        self
    }

    fn apply_history_pruning(mut self, value: HistoryPrunningOptions) -> Self {
        self.config.history = value.into();

        self
    }

    /// Only a given window replaces the file's history; without one it is kept.
    fn apply_max_chain_history(self, value: Option<u64>) -> Self {
        match value {
            Some(slots) => self.apply_history_pruning(HistoryPrunningOptions::Custom(slots)),
            None => self,
        }
    }

    fn stelae_mut(&mut self) -> &mut StelaeBootstrapConfig {
        self.config
            .bootstrap
            .get_or_insert_with(BootstrapConfig::default)
            .stelae
            .get_or_insert_with(StelaeBootstrapConfig::default)
    }

    fn apply_bootstrap_method(mut self, method: Option<BootstrapMethod>) -> Self {
        self.bootstrap_method = method;
        if method == Some(BootstrapMethod::Snapshot) {
            self.stelae_mut();
        } else if let Some(bootstrap) = self.config.bootstrap.as_mut() {
            bootstrap.stelae = None;
            if bootstrap.cache.is_none() {
                self.config.bootstrap = None;
            }
        }
        self
    }

    fn apply_snapshot_source(mut self, source: Option<&str>) -> Self {
        if let Some(raw) = source {
            let default = self.default_stelae_source();
            self.stelae_mut().source = (default != Some(raw)).then(|| raw.to_string());
        }
        self
    }

    fn apply_snapshot_point(mut self, point: Option<&str>) -> Self {
        if let Some(raw) = point {
            self.stelae_mut().point = raw.to_string();
        }
        self
    }

    fn apply_warm_namespaces(
        mut self,
        once: Option<&[String]>,
        every_start: Option<&[String]>,
    ) -> Self {
        if once.is_none() && every_start.is_none() {
            return self;
        }
        let bootstrap = self
            .config
            .bootstrap
            .get_or_insert_with(BootstrapConfig::default);
        let cache = bootstrap
            .cache
            .get_or_insert_with(BootstrapCacheConfig::default);
        if let Some(once) = once {
            cache.once = once.to_vec();
        }
        if let Some(every_start) = every_start {
            cache.every_start = every_start.to_vec();
        }
        if cache.is_empty() {
            bootstrap.cache = None;
        }
        if bootstrap.stelae.is_none() && bootstrap.cache.is_none() {
            self.config.bootstrap = None;
        }
        self
    }

    fn apply_serve_grpc(mut self, value: Option<bool>) -> Self {
        if let Some(value) = value {
            if value {
                self.config.serve.grpc = GrpcConfig::new("[::]:50051".into()).into();
            } else {
                self.config.serve.grpc = None;
            }
        }

        self
    }

    fn apply_serve_minibf(mut self, value: Option<bool>) -> Self {
        if let Some(value) = value {
            if value {
                self.config.serve.minibf = MinibfConfig::new("[::]:3000".parse().unwrap()).into();
            } else {
                self.config.serve.minibf = None;
            }
        }

        self
    }

    fn apply_serve_minikupo(mut self, value: Option<bool>) -> Self {
        if let Some(value) = value {
            if value {
                self.config.serve.minikupo =
                    MinikupoConfig::new("[::]:1442".parse().unwrap()).into();
            } else {
                self.config.serve.minikupo = None;
            }
        }

        self
    }

    fn apply_serve_trp(mut self, value: Option<bool>) -> Self {
        if let Some(value) = value {
            if value {
                self.config.serve.trp = TrpConfig::new("[::]:8164".parse().unwrap(), None).into();
            } else {
                self.config.serve.trp = None;
            }
        }

        self
    }

    #[cfg(unix)]
    fn apply_serve_ouroboros(mut self, value: Option<bool>) -> Self {
        if let Some(value) = value {
            if value {
                use dolos_core::config::OuroborosConfig;

                self.config.serve.ouroboros = OuroborosConfig {
                    listen_path: "dolos.socket".into(),
                }
                .into();
            } else {
                self.config.serve.ouroboros = None;
            }
        }

        self
    }

    #[cfg(windows)]
    fn apply_serve_ouroboros(self, _: Option<bool>) -> Self {
        // skip for windows
        self
    }

    fn apply_enable_relay(mut self, value: Option<bool>) -> Self {
        if let Some(value) = value {
            if value {
                self.config.relay = RelayConfig {
                    listen_address: "[::]:30031".into(),
                }
                .into();
            } else {
                self.config.relay = None;
            }
        }

        self
    }

    fn fill_values_from_args(self, args: &Args) -> miette::Result<Self> {
        if matches!(args.bootstrap, Some(m) if m != BootstrapMethod::Snapshot)
            && (args.snapshot_source.is_some() || args.snapshot_point.is_some())
        {
            return Err(crate::output::Usage::new(
                "--snapshot-source and --snapshot-point apply only with --bootstrap snapshot",
                None,
            )
            .into());
        }

        let editor = self
            .apply_known_network(args.known_network)
            .apply_remote_peer(args.remote_peer.as_ref())
            .apply_max_chain_history(args.max_chain_history)
            .apply_serve_grpc(args.serve_grpc)
            .apply_serve_minibf(args.serve_minibf)
            .apply_serve_minikupo(args.serve_minikupo)
            .apply_serve_trp(args.serve_trp)
            .apply_serve_ouroboros(args.serve_ouroboros)
            .apply_enable_relay(args.enable_relay);

        let method = if let Some(method) = args.bootstrap {
            Some(method)
        } else if args.snapshot_source.is_some() || args.snapshot_point.is_some() {
            Some(BootstrapMethod::Snapshot)
        } else if let Some(method) = editor.bootstrap_method {
            Some(method)
        } else if KnownNetwork::by_name(&editor.config.chain.network).is_some() {
            Some(BootstrapMethod::Snapshot)
        } else {
            None
        };

        let mut editor = editor.apply_bootstrap_method(method);
        if method == Some(BootstrapMethod::Snapshot) {
            editor = editor
                .apply_snapshot_source(args.snapshot_source.as_deref())
                .apply_snapshot_point(args.snapshot_point.as_deref());
        }

        Ok(editor
            .apply_warm_namespaces(args.warm_once.as_deref(), args.warm_every_start.as_deref()))
    }

    fn prompt_known_network(self) -> miette::Result<Self> {
        let options = KnownNetwork::all().to_vec();

        let selected = KnownNetwork::by_name(&self.config.chain.network);

        let starting_cursor = selected
            .and_then(|x| options.iter().position(|y| std::ptr::eq(*y, x)))
            .unwrap_or_default();

        let value = Select::new("Which network are you connecting to?", options)
            .with_starting_cursor(starting_cursor)
            .prompt()
            .into_diagnostic()
            .context("asking for network")?;

        Ok(self.apply_known_network(Some(value)))
    }

    fn prompt_remote_peer(self) -> miette::Result<Self> {
        let network = KnownNetwork::by_name(&self.config.chain.network);

        let current = match &self.config.upstream {
            Some(UpstreamConfig::Peer(PeerConfig {
                peer_address: Some(address),
            })) => address.as_str(),
            _ => network.map(|x| x.default_peer).unwrap_or_default(),
        };

        let Some(network) = network else {
            let value = Text::new("Which remote peer (relay) do you want to use?")
                .with_default(current)
                .prompt()
                .into_diagnostic()
                .context("asking for remote peer")?;

            return Ok(self.apply_remote_peer(Some(&value)));
        };

        let mut options: Vec<_> = network
            .peers
            .iter()
            .copied()
            .map(RemotePeerChoice::Preset)
            .collect();

        options.push(RemotePeerChoice::Other);

        let starting_cursor = options
            .iter()
            .position(
                |x| matches!(x, RemotePeerChoice::Preset(preset) if preset.address == current),
            )
            .unwrap_or(options.len() - 1);

        let selected = Select::new("Which remote peer (relay) do you want to use?", options)
            .with_starting_cursor(starting_cursor)
            .prompt()
            .into_diagnostic()
            .context("asking for remote peer")?;

        let value = match selected {
            RemotePeerChoice::Preset(preset) => preset.address.to_string(),
            RemotePeerChoice::Other => Text::new("Custom remote peer (relay address host:port):")
                .with_default(current)
                .with_help_message("Format: host:port")
                .prompt()
                .into_diagnostic()
                .context("asking for custom remote peer")?,
        };

        Ok(self.apply_remote_peer(Some(&value)))
    }

    fn prompt_bootstrap(self) -> miette::Result<Self> {
        let default_method =
            self.bootstrap_method
                .unwrap_or(if self.default_stelae_source().is_some() {
                    BootstrapMethod::Snapshot
                } else {
                    BootstrapMethod::Upstream
                });
        let starting_cursor = BootstrapMethod::VARIANTS
            .iter()
            .position(|m| *m == default_method)
            .unwrap_or_default();
        let method = Select::new(
            "How do you want to load the initial chain data?",
            BootstrapMethod::VARIANTS.to_vec(),
        )
        .with_starting_cursor(starting_cursor)
        .prompt()
        .into_diagnostic()
        .context("asking how to load initial chain data")?;

        let mut editor = self.apply_bootstrap_method(Some(method));
        if method != BootstrapMethod::Snapshot {
            prune_disallowed_cache(&mut editor.config);
            return Ok(editor);
        }

        let stelae = editor
            .config
            .bootstrap
            .as_ref()
            .and_then(|b| b.stelae.as_ref());
        let current_source = stelae
            .and_then(|s| s.source.as_deref())
            .or_else(|| editor.default_stelae_source())
            .unwrap_or_default()
            .to_string();
        let current_point = stelae
            .map(|s| s.point.as_str())
            .unwrap_or(StelaeBootstrapConfig::DEFAULT_POINT)
            .to_string();

        let source = Text::new("Snapshot source (oci://HOST/PATH or file://DIR):")
            .with_default(&current_source)
            .prompt()
            .into_diagnostic()
            .context("asking for snapshot source")?;
        let point = Text::new("Snapshot point (latest or epoch-N):")
            .with_default(&current_point)
            .prompt()
            .into_diagnostic()
            .context("asking for snapshot point")?;
        editor = editor
            .apply_snapshot_source(Some(&source))
            .apply_snapshot_point(Some(&point));

        if !editor.config.storage.cache.enabled {
            prune_disallowed_cache(&mut editor.config);
            return Ok(editor);
        }

        let allowed = allowed_warm_namespaces(&editor.config.history);
        let existing = editor
            .config
            .bootstrap
            .as_ref()
            .and_then(|b| b.cache.as_ref());
        let pick = |msg: &str, opts: &[&'static str], cur: Option<&[String]>| {
            let defaults: Vec<usize> = cur
                .into_iter()
                .flatten()
                .filter_map(|ns| opts.iter().position(|o| o == ns))
                .collect();
            MultiSelect::new(msg, opts.to_vec())
                .with_default(&defaults)
                .without_filtering()
                .prompt()
                .into_diagnostic()
        };

        let once = pick(
            "Which cache namespaces should be warmed once per volume?",
            &allowed,
            existing.map(|c| c.once.as_slice()),
        )
        .context("asking for once-warmed cache namespaces")?;
        let every_opts = every_start_candidates(&allowed, &once);
        let every_start = if every_opts.is_empty() {
            Vec::new()
        } else {
            pick(
                "Which cache namespaces should be warmed on every start?",
                &every_opts,
                existing.map(|c| c.every_start.as_slice()),
            )
            .context("asking for every-start cache namespaces")?
        };
        let to_owned = |v: Vec<&'static str>| v.into_iter().map(str::to_owned).collect::<Vec<_>>();
        Ok(editor.apply_warm_namespaces(Some(&to_owned(once)), Some(&to_owned(every_start))))
    }

    fn is_api_enabled(&self, api: AvailableApi) -> bool {
        match api {
            AvailableApi::UtxoRpc => self.config.serve.grpc.is_some(),
            AvailableApi::Minibf => self.config.serve.minibf.is_some(),
            AvailableApi::Minikupo => self.config.serve.minikupo.is_some(),
            AvailableApi::Trp => self.config.serve.trp.is_some(),
            #[cfg(unix)]
            AvailableApi::Ouroboros => self.config.serve.ouroboros.is_some(),
        }
    }

    fn default_api_indexes(&self) -> Vec<usize> {
        AvailableApi::VARIANTS
            .iter()
            .copied()
            .enumerate()
            .filter_map(|(idx, api)| self.is_api_enabled(api).then_some(idx))
            .collect()
    }

    fn prompt_serve_apis(self) -> miette::Result<Self> {
        let value = MultiSelect::new(
            "Which APIs do you want to enable?",
            AvailableApi::VARIANTS.to_vec(),
        )
        .with_default(&self.default_api_indexes())
        .without_filtering()
        .prompt()
        .into_diagnostic()
        .context("asking for APIs to serve")?;

        let config = self
            .apply_serve_grpc(Some(value.contains(&AvailableApi::UtxoRpc)))
            .apply_serve_minibf(Some(value.contains(&AvailableApi::Minibf)))
            .apply_serve_minikupo(Some(value.contains(&AvailableApi::Minikupo)))
            .apply_serve_trp(Some(value.contains(&AvailableApi::Trp)));

        #[cfg(unix)]
        let config = config.apply_serve_ouroboros(Some(value.contains(&AvailableApi::Ouroboros)));

        Ok(config)
    }

    fn prompt_enable_relay(self) -> miette::Result<Self> {
        let value = Confirm::new("Do you want to act as a relay for other nodes?")
            .with_default(self.config.relay.is_some())
            .prompt()
            .into_diagnostic()
            .context("asking for relay enabled")?;

        Ok(self.apply_enable_relay(Some(value)))
    }

    fn prompt_history_pruning(self) -> miette::Result<Self> {
        let value = Select::new(
            "How much history of the chain do you want to keep on disk?",
            HistoryPrunningOptions::VARIANTS.to_vec(),
        )
        .prompt()
        .into_diagnostic()
        .context("asking for history pruning")?;

        Ok(self.apply_history_pruning(value))
    }

    fn confirm_values(mut self) -> miette::Result<ConfigEditor> {
        self = self
            .prompt_known_network()?
            .prompt_remote_peer()?
            .prompt_history_pruning()?
            .prompt_bootstrap()?
            .prompt_serve_apis()?
            .prompt_enable_relay()?;

        Ok(self)
    }

    fn save(self, path: &Path) -> miette::Result<()> {
        self.config
            .validate()
            .into_diagnostic()
            .context("validating the generated config")?;

        crate::common::check_bootstrap(&self.config)
            .into_diagnostic()
            .context("validating the generated config")?;

        let config = toml::to_string_pretty(&self.config)
            .into_diagnostic()
            .context("serializing config toml")?;

        std::fs::write(path, config)
            .into_diagnostic()
            .context("saving config file")?;

        Ok(())
    }
}

/// Refuses a config file that is present but did not load, leaving it
/// untouched: the load error says what to change, and init never guesses at
/// the storage such a file names.
fn refuse_unreadable(
    config: miette::Result<RootConfig>,
    config_file: &Path,
) -> miette::Result<Option<RootConfig>> {
    match config {
        Ok(config) => Ok(Some(config)),
        Err(report) if config_file.exists() => Err(report.wrap_err(format!(
            "leaving the existing `{}` untouched",
            config_file.display()
        ))),
        Err(_) => Ok(None),
    }
}

/// Writes `config_file` from the configuration already there, `args`, and
/// what `confirm` settles on, and loads it back from the same file.
fn write_config(
    config: miette::Result<RootConfig>,
    config_file: &Path,
    args: &Args,
    confirm: impl FnOnce(ConfigEditor, bool) -> miette::Result<ConfigEditor>,
) -> miette::Result<(RootConfig, Option<BootstrapMethod>)> {
    let existing = refuse_unreadable(config, config_file)?;
    let has_existing = existing.is_some();
    let editor = existing
        .map(ConfigEditor::from_existing)
        .unwrap_or_default()
        .fill_values_from_args(args)?;

    let editor = confirm(editor, has_existing)?;
    let method = editor.bootstrap_method;
    editor.save(config_file)?;

    println!("config saved to {}", config_file.display());

    let loaded = crate::common::load_config(Some(config_file))
        .into_diagnostic()
        .context("loading configuration")?;

    Ok((loaded, method))
}

/// `dolos <command>` on `config_file`.
fn command_on(config_file: &Path, command: &str) -> String {
    if config_file == crate::common::config_file(None) {
        format!("dolos {command}")
    } else {
        format!("dolos --config {} {command}", config_file.display())
    }
}

fn next_hints(
    config: &RootConfig,
    config_file: &Path,
    method: Option<BootstrapMethod>,
) -> Vec<String> {
    let emulated = config
        .upstream
        .as_ref()
        .is_some_and(UpstreamConfig::is_emulator);
    let bootstrap = config.bootstrap.as_ref();
    let has_stelae = bootstrap.and_then(|b| b.stelae.as_ref()).is_some();
    let has_cache = bootstrap
        .and_then(|b| b.cache.as_ref())
        .is_some_and(|c| !c.is_empty());

    let mut hints = Vec::new();
    if !emulated {
        let sync = match method {
            Some(BootstrapMethod::Mithril) => Some(("sync mithril", "dolos sync mithril --help")),
            Some(BootstrapMethod::Immutabledb) => {
                Some(("sync immutabledb <PATH>", "dolos sync immutabledb --help"))
            }
            Some(BootstrapMethod::Upstream) => {
                Some(("sync upstream", "dolos sync upstream --help"))
            }
            Some(BootstrapMethod::Snapshot) | None => None,
        };
        if let Some((cmd, help)) = sync {
            hints.push(format!(
                "- run `{}` to load the chain data (see `{help}`)",
                command_on(config_file, cmd)
            ));
            if has_cache {
                hints.push(format!(
                    "- run `{}` to warm the configured cache namespaces",
                    command_on(config_file, "bootstrap")
                ));
            }
        } else if method == Some(BootstrapMethod::Snapshot) || has_stelae {
            hints.push(format!(
                "- run `{}` to load the chain data (see `dolos bootstrap --help`)",
                command_on(config_file, "bootstrap")
            ));
        } else if has_cache {
            hints.push(format!(
                "- run `{}` to warm the configured cache namespaces",
                command_on(config_file, "bootstrap")
            ));
        }
    }

    hints.push(format!(
        "- run `{}` to start the node",
        command_on(config_file, "daemon")
    ));
    hints
}

/// No terminal to prompt on and no network to write: a usage error, which
/// names the flags that make `init` unattended.
fn refuse_unattended() -> ! {
    clap::Error::raw(
        clap::error::ErrorKind::MissingRequiredArgument,
        "no terminal to prompt on; pass --known-network <NAME> to write the configuration \
         unattended, with --remote-peer, --max-chain-history, --bootstrap, --snapshot-source, \
         --snapshot-point, --warm-once, --warm-every-start, --serve-* and --enable-relay as \
         needed (see `dolos init --help`)\n",
    )
    .exit()
}

/// Writes the configuration and nothing else: on a terminal it prompts with
/// `args` as defaults, and without one `args` are the whole answer.
pub fn run(
    config: miette::Result<RootConfig>,
    config_file: &Path,
    args: &Args,
) -> miette::Result<()> {
    crate::banner::print_init_banner();

    let interactive = std::io::stdin().is_terminal();

    let (config, method) = write_config(config, config_file, args, |editor, has_existing| {
        if interactive {
            editor.confirm_values()
        } else if args.known_network.is_some() || has_existing {
            Ok(editor)
        } else {
            refuse_unattended()
        }
    })?;

    println!("\nnext:");
    for hint in next_hints(&config, config_file, method) {
        println!("{hint}");
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use dolos_core::config::MIGRATION_GUIDE_URL;
    use std::path::PathBuf;

    fn init_args(flags: &[&str]) -> Args {
        Args::parse_from(std::iter::once("init").chain(flags.iter().copied()))
    }

    /// `init` over `config_file` with nothing asked beyond its arguments.
    fn write_unprompted(config_file: &Path, args: &Args) -> miette::Result<RootConfig> {
        let config = dolos_core::config::load(Some(config_file)).map_err(miette::Report::from_err);

        write_config(config, config_file, args, |editor, _| Ok(editor)).map(|(cfg, _)| cfg)
    }

    /// The setup a fresh init writes works: the saved config loads, the
    /// stores open, and the first block appended lands in a segment file as a
    /// zstd frame with nothing having been configured for it.
    #[test]
    fn a_fresh_init_appends_compressed_frames() {
        use dolos_core::archive::{ArchiveStore as _, ArchiveWriter as _};
        use dolos_core::{ChainPoint, RawBlock};

        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("data");
        let config_file = dir.path().join("dolos.toml");

        let mut editor = ConfigEditor::default();
        editor.config.storage.path = data.clone();
        editor.save(&config_file).unwrap();

        // Parsed as written: `load` would apply the developer's `DOLOS_`
        // variables, which could point these stores anywhere.
        let config: dolos_core::config::RootConfig =
            toml::from_str(&std::fs::read_to_string(&config_file).unwrap()).unwrap();
        assert_eq!(config.storage.path, data);

        let stores =
            dolos::storage::open_data_stores::<dolos_cardano::CardanoDelta>(&config).unwrap();

        let body: RawBlock = std::sync::Arc::new("a block body ".repeat(64).into_bytes());
        let point = ChainPoint::Specific(7, pallas::crypto::hash::Hash::new([7u8; 32]));

        let writer = stores.archive.start_writer().unwrap();
        writer.apply(&point, &body).unwrap();
        writer.commit().unwrap();

        assert_eq!(
            stores.archive.get_block_by_slot(&7).unwrap().unwrap(),
            *body
        );

        let segments: Vec<PathBuf> = std::fs::read_dir(data.join("archive"))
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| path.extension().is_some_and(|ext| ext == "segment"))
            .collect();
        assert_eq!(segments.len(), 1, "one segment holds the first block");

        let frame = std::fs::read(&segments[0]).unwrap();
        assert_eq!(&frame[..4], &[0x28, 0xB5, 0x2F, 0xFD], "a zstd frame");
        assert!(
            frame.len() < body.len(),
            "the frame is compressed: {} bytes for a {} byte body",
            frame.len(),
            body.len()
        );

        stores.archive.shutdown().unwrap();
    }

    /// A fresh snapshot config writes `[bootstrap.stelae]`, omits default
    /// `source` and `point`, keeps legacy top-level sections absent, and loads.
    #[test]
    fn a_fresh_snapshot_config_writes_bootstrap_stelae() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("dolos.toml");

        ConfigEditor::default()
            .fill_values_from_args(&init_args(&["--known-network", "preprod"]))
            .unwrap()
            .save(&path)
            .unwrap();

        let written = std::fs::read_to_string(&path).unwrap();

        assert!(written.contains("[bootstrap.stelae]"), "{written}");
        for absent in [
            "[mithril",
            "[snapshot",
            "[stelae",
            "[bootstrap.cache]",
            "source =",
            "point =",
        ] {
            assert!(!written.contains(absent), "{absent} in {written}");
        }

        let loaded = dolos_core::config::load(Some(&path)).expect("the generated config loads");
        assert_eq!(
            loaded.bootstrap.unwrap().stelae.unwrap(),
            StelaeBootstrapConfig::default()
        );
    }

    /// A config an older `init` wrote carries `[mithril]`; init reports where
    /// it moved and leaves the file as it was.
    #[test]
    fn an_older_init_config_is_reported_and_left_untouched() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("dolos.toml");

        ConfigEditor::default()
            .apply_known_network(Some(&networks::PREPROD))
            .save(&path)
            .unwrap();

        let mut written = std::fs::read_to_string(&path).unwrap();
        written.push_str(
            "\n[mithril]\naggregator = \"https://aggregator.example\"\ngenesis_key = \"5b31\"\n",
        );
        std::fs::write(&path, &written).unwrap();

        let config = dolos_core::config::load(Some(&path)).map_err(miette::Report::from_err);

        let report = refuse_unreadable(config, &path).err().unwrap();
        let message = format!("{report:?}");

        assert!(message.contains("[mithril] moved to"), "{message}");
        assert!(message.contains("untouched"), "{message}");
        assert_eq!(std::fs::read_to_string(&path).unwrap(), written);
    }

    #[test]
    fn a_missing_config_is_a_fresh_init() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("dolos.toml");

        let config = dolos_core::config::load(Some(&path)).map_err(miette::Report::from_err);

        assert!(refuse_unreadable(config, &path).unwrap().is_none());
    }

    /// The selected file is the only one written, and init reloads it as the
    /// configuration it was written from.
    #[test]
    fn init_writes_and_reloads_the_selected_file() {
        let _guard = crate::common::ENV_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("other.toml");
        let args = init_args(&[
            "--known-network",
            "preview",
            "--remote-peer",
            "relay.example:3001",
        ]);

        let reloaded = write_unprompted(&path, &args).unwrap();

        let files: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(files, ["other.toml"]);

        let expected = ConfigEditor::default()
            .fill_values_from_args(&args)
            .unwrap()
            .config;
        assert_eq!(expected.chain, ChainConfig::known("preview"));
        assert_eq!(reloaded, expected);
        assert_eq!(dolos_core::config::load(Some(&path)).unwrap(), expected);
    }

    /// Without `--config`, init writes `dolos.toml` and nothing else.
    #[test]
    fn without_a_path_init_writes_the_default_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(crate::common::config_file(None));

        let reloaded =
            write_unprompted(&path, &init_args(&["--known-network", "preprod"])).unwrap();
        assert_eq!(reloaded.chain, ChainConfig::known("preprod"));

        let files: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(files, ["dolos.toml"]);
    }

    /// What init returns is read back from the file: a fresh init under a
    /// `DOLOS_` override carries the override, which the file does not hold.
    #[test]
    fn init_returns_the_config_read_back_from_the_file() {
        let _guard = crate::common::ENV_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("dolos.toml");
        let args = init_args(&["--known-network", "preview"]);

        std::env::set_var("DOLOS_SERVE__MAX_CONCURRENT_QUERIES", "7");
        let reloaded = write_config(
            Err(miette::miette!("no file yet")),
            &path,
            &args,
            |editor, _| Ok(editor),
        );
        std::env::remove_var("DOLOS_SERVE__MAX_CONCURRENT_QUERIES");

        assert_eq!(reloaded.unwrap().0.serve.max_concurrent_queries, 7);

        let written = std::fs::read_to_string(&path).unwrap();
        assert!(!written.contains("max_concurrent_queries = 7"), "{written}");
    }

    /// The hints name the file init wrote.
    #[test]
    fn the_hints_name_a_selected_file() {
        assert_eq!(
            command_on(Path::new("dolos.toml"), "daemon"),
            "dolos daemon"
        );
        assert_eq!(
            command_on(Path::new("conf/other.toml"), "bootstrap"),
            "dolos --config conf/other.toml bootstrap"
        );
    }

    fn with_peer(chain: ChainConfig) -> ConfigEditor {
        let mut config = RootConfig::new(chain);
        config.upstream = Some(UpstreamConfig::peer("my-relay:3001"));
        ConfigEditor::from_existing(config)
    }

    /// A re-run on the same network keeps a custom peer and snapshot override,
    /// whatever the case of the network's name; a switch, from a known or a
    /// custom network, drops them and resets registry-specific transport policy
    /// while preserving local staging, space-check, and cache policy.
    #[test]
    fn only_a_network_switch_drops_the_peer() {
        let peer = Some(UpstreamConfig::peer("my-relay:3001"));
        let cache = Some(BootstrapCacheConfig {
            once: vec!["totals".into()],
            every_start: vec!["pool-offchain".into()],
        });
        let staging = Some(PathBuf::from("staging"));
        let snapshot_bootstrap = |source: &str, point: &str| {
            Some(BootstrapConfig {
                stelae: Some(StelaeBootstrapConfig {
                    source: Some(source.into()),
                    point: point.into(),
                    insecure: true,
                    scratch_dir: staging.clone(),
                    skip_space_check: true,
                }),
                cache: cache.clone(),
            })
        };

        for network in ["preview", "Preview"] {
            let mut base = RootConfig::new(ChainConfig::known(network));
            base.upstream = peer.clone();
            base.bootstrap = snapshot_bootstrap("oci://mirror.example/preview", "epoch-500");
            let editor =
                ConfigEditor::from_existing(base).apply_known_network(Some(&networks::PREVIEW));
            assert_eq!(editor.config.upstream, peer, "{network}");
            assert_eq!(editor.config.chain, ChainConfig::known("preview"));
            let bootstrap = editor.config.bootstrap.unwrap();
            let stelae = bootstrap.stelae.unwrap();
            assert_eq!(
                stelae.source.as_deref(),
                Some("oci://mirror.example/preview")
            );
            assert_eq!(stelae.point, "epoch-500");
            assert!(stelae.insecure, "{network}");
            assert_eq!(stelae.scratch_dir, staging, "{network}");
            assert!(stelae.skip_space_check, "{network}");
            assert_eq!(bootstrap.cache, cache, "{network}");
        }

        let mut switched = RootConfig::new(ChainConfig::known("preview"));
        switched.upstream = peer.clone();
        switched.bootstrap = snapshot_bootstrap("oci://mirror.example/preview", "epoch-500");
        let editor =
            ConfigEditor::from_existing(switched).apply_known_network(Some(&networks::PREPROD));
        assert_eq!(editor.config.upstream, None);
        assert_eq!(editor.config.chain, ChainConfig::known("preprod"));
        let bootstrap = editor.config.bootstrap.unwrap();
        let stelae = bootstrap.stelae.unwrap();
        assert_eq!(stelae.source, None);
        assert_eq!(stelae.point, StelaeBootstrapConfig::DEFAULT_POINT);
        assert!(!stelae.insecure);
        assert_eq!(stelae.scratch_dir, staging);
        assert!(stelae.skip_space_check);
        assert_eq!(bootstrap.cache, cache);

        let custom = ChainConfig::custom(dolos_core::config::CardanoConfig {
            magic: 42,
            is_testnet: true,
            genesis: dolos_core::config::GenesisConfig::in_dir(Path::new("genesis")),
            custom_utxos: vec![],
        });
        let mut custom_editor = with_peer(custom);
        custom_editor.config.bootstrap =
            snapshot_bootstrap("oci://127.0.0.1:5000/custom", "epoch-12");
        let editor = custom_editor.apply_known_network(Some(&networks::PREVIEW));
        assert_eq!(editor.config.upstream, None);
        assert_eq!(editor.config.chain, ChainConfig::known("preview"));
        let bootstrap = editor.config.bootstrap.unwrap();
        let stelae = bootstrap.stelae.unwrap();
        assert_eq!(stelae.source, None);
        assert_eq!(stelae.point, StelaeBootstrapConfig::DEFAULT_POINT);
        assert!(!stelae.insecure);
        assert_eq!(stelae.scratch_dir, staging);
        assert!(stelae.skip_space_check);
        assert_eq!(bootstrap.cache, cache);

        let mut unchanged = with_peer(ChainConfig::known("preview"));
        unchanged.config.bootstrap =
            snapshot_bootstrap("oci://mirror.example/preview", "epoch-500");
        let editor = unchanged.apply_known_network(None);
        assert_eq!(editor.config.upstream, peer);
        assert!(editor.config.bootstrap.unwrap().stelae.unwrap().insecure);
    }

    /// A known network carries its genesis, peer, rollback window, store
    /// tuning and default snapshot source/point, so the written file names
    /// none of them while still carrying `[bootstrap.stelae]`.
    #[test]
    fn a_known_network_config_writes_no_derived_fields() {
        for network in KnownNetwork::all() {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("dolos.toml");

            write_unprompted(&path, &init_args(&["--known-network", network.name])).unwrap();

            let written = std::fs::read_to_string(&path).unwrap();
            assert!(
                written.starts_with(&format!(
                    "compatibility = \"{}\"",
                    dolos_core::config::Compatibility::current()
                )),
                "{written}"
            );
            assert!(
                written.contains("[bootstrap.stelae]"),
                "{}: missing [bootstrap.stelae] in {written}",
                network.name
            );

            for absent in [
                "upstream",
                "genesis",
                "rollback",
                "wal",
                "[sync",
                "preset",
                "source =",
                "point =",
                "[bootstrap.cache]",
            ] {
                assert!(
                    !written.contains(absent),
                    "{}: {absent} in {written}",
                    network.name
                );
            }

            let files = std::fs::read_dir(dir.path()).unwrap().count();
            assert_eq!(files, 1, "{}: only the config is written", network.name);
        }
    }

    /// `[upstream]` names a peer only when it is not the network's default.
    #[test]
    fn upstream_is_written_only_for_another_peer() {
        let peer = |remote_peer: &str| {
            let args = init_args(&["--known-network", "preview", "--remote-peer", remote_peer]);
            ConfigEditor::default()
                .fill_values_from_args(&args)
                .unwrap()
                .config
                .upstream
        };

        assert_eq!(peer(networks::PREVIEW.default_peer), None);
        assert_eq!(
            peer("relay.example:3001"),
            Some(UpstreamConfig::peer("relay.example:3001"))
        );
    }

    /// An alpha.0 file at the selected path is reported with the schema's
    /// diagnostic and kept byte for byte.
    #[test]
    fn an_alpha_config_is_reported_and_left_untouched() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("other.toml");
        std::fs::copy(
            Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("tests/fixtures/config/legacy/v2.0.0-alpha.0-sync-mainnet.toml"),
            &path,
        )
        .unwrap();
        let before = std::fs::read(&path).unwrap();

        let report = write_unprompted(&path, &init_args(&["--known-network", "preview"]))
            .err()
            .unwrap();
        let message = format!("{report:?}");

        assert!(message.contains(MIGRATION_GUIDE_URL), "{message}");
        assert!(message.contains("untouched"), "{message}");
        assert_eq!(std::fs::read(&path).unwrap(), before);
    }

    #[test]
    fn history_choices_map_onto_history_modes() {
        assert_eq!(
            HistoryConfig::from(HistoryPrunningOptions::KeepEverything),
            HistoryConfig::default()
        );
        assert_eq!(
            HistoryConfig::from(HistoryPrunningOptions::Keep1Day).max_slots(),
            Some(86_400)
        );

        let editor =
            ConfigEditor::default().apply_history_pruning(HistoryPrunningOptions::Custom(5));
        editor.config.validate().unwrap();
        assert_eq!(editor.config.history.max_slots(), Some(5));
    }

    #[test]
    fn snapshot_omits_defaults_and_writes_overrides_and_warms() {
        let args = init_args(&[
            "--known-network",
            "mainnet",
            "--snapshot-source",
            networks::MAINNET.stelae.registry,
            "--snapshot-point",
            "latest",
        ]);
        let editor = ConfigEditor::default()
            .fill_values_from_args(&args)
            .unwrap();
        let stelae = editor.config.bootstrap.unwrap().stelae.unwrap();
        assert_eq!(stelae.source, None);
        assert_eq!(stelae.point, "latest");

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("dolos.toml");
        let args = init_args(&[
            "--known-network",
            "mainnet",
            "--snapshot-source",
            "oci://mirror.example/mainnet",
            "--snapshot-point",
            "epoch-500",
            "--warm-once",
            "totals,assets",
            "--warm-every-start",
            "pool-offchain",
            "--warm-every-start",
            "drep-offchain",
        ]);
        let cfg = write_unprompted(&path, &args).unwrap();
        let written = std::fs::read_to_string(&path).unwrap();
        assert!(
            written.contains("source = \"oci://mirror.example/mainnet\""),
            "{written}"
        );
        assert!(written.contains("point = \"epoch-500\""), "{written}");
        assert!(written.contains("[bootstrap.cache]"), "{written}");

        let bootstrap = cfg.bootstrap.as_ref().unwrap();
        let cache = bootstrap.cache.as_ref().unwrap();
        assert_eq!(cache.once, ["totals", "assets"]);
        assert_eq!(cache.every_start, ["pool-offchain", "drep-offchain"]);

        let hints = next_hints(
            &cfg,
            Path::new("dolos.toml"),
            Some(BootstrapMethod::Snapshot),
        );
        assert_eq!(
            hints,
            [
                "- run `dolos bootstrap` to load the chain data (see `dolos bootstrap --help`)",
                "- run `dolos daemon` to start the node",
            ]
        );
    }

    #[test]
    fn warm_flags_accept_multiple_space_separated_values() {
        let args = init_args(&[
            "--known-network",
            "preview",
            "--warm-once",
            "totals",
            "assets",
            "--warm-every-start",
            "pool-offchain",
            "proposal-offchain",
        ]);
        let editor = ConfigEditor::default()
            .fill_values_from_args(&args)
            .unwrap();
        let cache = editor.config.bootstrap.unwrap().cache.unwrap();
        assert_eq!(cache.once, ["totals", "assets"]);
        assert_eq!(cache.every_start, ["pool-offchain", "proposal-offchain"]);
    }

    #[test]
    fn sync_sources_omit_stelae_and_print_matching_hints() {
        let cases = [
            (
                "mithril",
                BootstrapMethod::Mithril,
                "dolos sync mithril",
                "dolos sync mithril --help",
            ),
            (
                "immutabledb",
                BootstrapMethod::Immutabledb,
                "dolos sync immutabledb <PATH>",
                "dolos sync immutabledb --help",
            ),
            (
                "upstream",
                BootstrapMethod::Upstream,
                "dolos sync upstream",
                "dolos sync upstream --help",
            ),
        ];

        for (flag, method, cmd, help) in cases {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("dolos.toml");
            let cfg = write_unprompted(
                &path,
                &init_args(&["--known-network", "preview", "--bootstrap", flag]),
            )
            .unwrap();
            assert!(cfg.bootstrap.is_none(), "{flag}: {:?}", cfg.bootstrap);
            let written = std::fs::read_to_string(&path).unwrap();
            assert!(!written.contains("[bootstrap"), "{flag}: {written}");
            assert_eq!(
                next_hints(&cfg, Path::new("dolos.toml"), Some(method)),
                [
                    format!("- run `{cmd}` to load the chain data (see `{help}`)"),
                    "- run `dolos daemon` to start the node".to_string(),
                ]
            );

            let with_warm = write_unprompted(
                &path,
                &init_args(&[
                    "--known-network",
                    "preview",
                    "--bootstrap",
                    flag,
                    "--warm-once",
                    "pool-offchain",
                ]),
            )
            .unwrap();
            let bootstrap = with_warm.bootstrap.as_ref().unwrap();
            assert!(bootstrap.stelae.is_none(), "{flag}");
            assert_eq!(bootstrap.cache.as_ref().unwrap().once, ["pool-offchain"]);
            assert_eq!(
                next_hints(&with_warm, Path::new("dolos.toml"), Some(method)),
                [
                    format!("- run `{cmd}` to load the chain data (see `{help}`)"),
                    "- run `dolos bootstrap` to warm the configured cache namespaces".to_string(),
                    "- run `dolos daemon` to start the node".to_string(),
                ]
            );
        }
    }

    #[test]
    fn custom_network_defaults_to_no_bootstrap_and_requires_source_for_snapshot() {
        let custom = || {
            let mut config =
                RootConfig::new(ChainConfig::custom(dolos_core::config::CardanoConfig {
                    magic: 42,
                    is_testnet: true,
                    genesis: dolos_core::config::GenesisConfig::in_dir(Path::new("genesis")),
                    custom_utxos: vec![],
                }));
            config.upstream = Some(UpstreamConfig::peer("relay.example:3001"));
            config
        };

        let editor = ConfigEditor::from_existing(custom())
            .fill_values_from_args(&init_args(&[]))
            .unwrap();
        assert_eq!(editor.bootstrap_method, None);
        assert_eq!(editor.config.bootstrap, None);

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("dolos.toml");
        let missing_source = ConfigEditor::from_existing(custom())
            .fill_values_from_args(&init_args(&["--bootstrap", "snapshot"]))
            .unwrap();
        let err = format!("{:?}", missing_source.save(&path).unwrap_err());
        assert!(err.contains("bootstrap.stelae.source"), "{err}");
        assert!(!path.exists());

        let with_source = ConfigEditor::from_existing(custom())
            .fill_values_from_args(&init_args(&[
                "--bootstrap",
                "snapshot",
                "--snapshot-source",
                "oci://registry.example/custom",
            ]))
            .unwrap();
        with_source.save(&path).unwrap();
    }

    #[test]
    fn warm_candidates_follow_history_mode_and_exclude_once() {
        let full = allowed_warm_namespaces(&HistoryConfig::default());
        assert_eq!(
            full,
            [
                "totals",
                "assets",
                "pool-offchain",
                "drep-offchain",
                "proposal-offchain",
            ]
        );
        assert_eq!(
            every_start_candidates(&full, &["totals", "pool-offchain"]),
            ["assets", "drep-offchain", "proposal-offchain"]
        );

        let rolling = allowed_warm_namespaces(&HistoryConfig::rolling(HistoryWindow::slots(100)));
        assert_eq!(
            rolling,
            ["pool-offchain", "drep-offchain", "proposal-offchain"]
        );

        let none = allowed_warm_namespaces(&HistoryConfig::none());
        assert_eq!(
            none,
            ["pool-offchain", "drep-offchain", "proposal-offchain"]
        );
    }

    #[test]
    fn contradictory_and_invalid_bootstrap_args_fail_without_writing() {
        let err = ConfigEditor::default()
            .fill_values_from_args(&init_args(&[
                "--known-network",
                "preview",
                "--bootstrap",
                "mithril",
                "--snapshot-source",
                "oci://mirror.example/preview",
            ]))
            .err()
            .unwrap();
        assert!(
            err.downcast_ref::<crate::output::Usage>().is_some(),
            "{err:?}"
        );

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("dolos.toml");
        std::fs::write(&path, "original\n").unwrap();

        for bad in [
            vec!["--known-network", "preview", "--warm-once", "unknown-ns"],
            vec![
                "--known-network",
                "preview",
                "--max-chain-history",
                "86400",
                "--warm-once",
                "totals",
            ],
            vec![
                "--known-network",
                "preview",
                "--warm-once",
                "totals",
                "--warm-every-start",
                "totals",
            ],
            vec![
                "--known-network",
                "preview",
                "--snapshot-source",
                "https://bad.example/snap",
            ],
            vec![
                "--known-network",
                "preview",
                "--snapshot-point",
                "not-a-point",
            ],
        ] {
            let editor = ConfigEditor::default()
                .fill_values_from_args(&init_args(&bad))
                .unwrap();
            assert!(editor.save(&path).is_err(), "{bad:?}");
            assert_eq!(
                std::fs::read_to_string(&path).unwrap(),
                "original\n",
                "{bad:?}"
            );
        }
    }
}
