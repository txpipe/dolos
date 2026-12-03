use dolos_core::config::ServeConfig;
use futures_util::stream::FuturesUnordered;
use tokio_util::sync::CancellationToken;
use tracing::info;

use crate::adapters::DomainAdapter;
use crate::prelude::*;

pub(crate) mod accept;

#[cfg(feature = "grpc")]
pub mod grpc;

#[cfg(unix)]
pub mod o7s_unix;

#[cfg(unix)]
pub use o7s_unix as o7s;

#[cfg(windows)]
pub mod o7s_win;

#[cfg(windows)]
pub use o7s_win as o7s;

#[cfg(feature = "blockfrost")]
pub use dolos_blockfrost as blockfrost;

#[cfg(feature = "minikupo")]
pub use dolos_minikupo as minikupo;

#[cfg(feature = "trp")]
pub use dolos_trp as trp;

#[allow(unused)]
macro_rules! feature_not_included {
    ($service_name:expr) => {
        panic!(
            "{} service is not available in this build of Dolos. Please rebuild with the '{}' feature enabled.",
            $service_name,
            $service_name.to_lowercase()
        )
    };
}

pub fn load_drivers(
    all_drivers: &FuturesUnordered<tokio::task::JoinHandle<Result<(), ServeError>>>,
    config: ServeConfig,
    network_magic: u64,
    domain: DomainAdapter,
    exit: CancellationToken,
) {
    if let Some(cfg) = config.ouroboros {
        info!("found Ouroboros config");

        let driver = o7s::Driver::run(
            o7s::DriverConfig {
                service: cfg.clone(),
                network_magic,
            },
            domain.clone(),
            CancelTokenImpl(exit.clone()),
        );

        let task = tokio::spawn(driver);

        all_drivers.push(task);
    }

    #[cfg(feature = "grpc")]
    if let Some(cfg) = config.grpc {
        info!("found gRPC config");

        let driver = grpc::Driver::run(cfg.clone(), domain.clone(), CancelTokenImpl(exit.clone()));

        let task = tokio::spawn(driver);

        all_drivers.push(task);
    }

    #[cfg(feature = "blockfrost")]
    if let Some(cfg) = config.blockfrost {
        info!("found blockfrost config");

        let driver =
            blockfrost::Driver::run(cfg.clone(), domain.clone(), CancelTokenImpl(exit.clone()));

        let task = tokio::spawn(driver);

        all_drivers.push(task);
    }

    #[cfg(feature = "minikupo")]
    if let Some(cfg) = config.minikupo {
        info!("found minikupo config");

        let driver =
            minikupo::Driver::run(cfg.clone(), domain.clone(), CancelTokenImpl(exit.clone()));

        let task = tokio::spawn(driver);

        all_drivers.push(task);
    }

    #[cfg(feature = "trp")]
    if let Some(cfg) = config.trp {
        info!("found trp config");

        let driver = trp::Driver::run(cfg.clone(), domain.clone(), CancelTokenImpl(exit.clone()));

        let task = tokio::spawn(driver);

        all_drivers.push(task);
    }
}
