//! A running server serves UTxO RPC v1 only when `enable_v1` is on.

use std::time::Duration;

use dolos_core::{config::GrpcConfig, Driver as _};
use dolos_testing::toy_domain::ToyDomain;
use tokio::time::{sleep, timeout};
use tonic::{
    transport::{Channel, Endpoint},
    Code,
};
use tonic_reflection::pb::v1::{
    server_reflection_client::ServerReflectionClient, server_reflection_request::MessageRequest,
    server_reflection_response::MessageResponse, ServerReflectionRequest,
};

use super::{
    fairness_tests::{archive_chain, spending_chain},
    v1, v1beta, Driver,
};
use crate::serve::CancelTokenImpl;

/// A connection to a server with `enable_v1` set as given.
async fn connect(enable_v1: Option<bool>) -> Channel {
    let domain = ToyDomain::new(None, None);
    archive_chain(&domain, &spending_chain(2, 1));

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);

    let mut config = GrpcConfig::new(address.to_string());
    config.enable_v1 = enable_v1;
    tokio::spawn(Driver::run(config, domain, CancelTokenImpl::default()));

    let endpoint = Endpoint::from_shared(format!("http://{address}")).unwrap();
    let connected = async {
        loop {
            match endpoint.connect().await {
                Ok(channel) => break channel,
                Err(_) => sleep(Duration::from_millis(20)).await,
            }
        }
    };

    timeout(Duration::from_secs(10), connected)
        .await
        .expect("the server did not start")
}

async fn reflect(channel: &Channel, request: MessageRequest) -> Result<MessageResponse, Code> {
    let request = ServerReflectionRequest {
        host: String::new(),
        message_request: Some(request),
    };

    let mut responses = ServerReflectionClient::new(channel.clone())
        .server_reflection_info(futures_util::stream::iter([request]))
        .await
        .unwrap()
        .into_inner();

    match responses.message().await {
        Ok(response) => Ok(response.unwrap().message_response.unwrap()),
        Err(status) => Err(status.code()),
    }
}

/// The v1 services reflection lists.
async fn listed_v1_services(channel: &Channel) -> Vec<String> {
    let response = reflect(channel, MessageRequest::ListServices(String::new())).await;
    let Ok(MessageResponse::ListServicesResponse(list)) = response else {
        panic!("expected a list of services, got {response:?}");
    };

    list.service
        .into_iter()
        .map(|service| service.name)
        .filter(|name| name.starts_with("utxorpc.v1."))
        .collect()
}

/// How reflection answers for the file that declares the v1 `Block`.
async fn v1_block_file(channel: &Channel) -> Result<(), Code> {
    let symbol = MessageRequest::FileContainingSymbol("utxorpc.v1.cardano.Block".into());

    reflect(channel, symbol).await.map(|_| ())
}

/// The slot of the tip that `ReadTip` of a schema sends.
macro_rules! read_tip {
    ($schema:ident, $channel:expr) => {
        $schema::spec::sync::sync_service_client::SyncServiceClient::new($channel.clone())
            .read_tip($schema::spec::sync::ReadTipRequest::default())
            .await
            .map(|response| response.into_inner().tip.unwrap().slot)
            .map_err(|status| status.code())
    };
}

#[tokio::test]
async fn v1_is_not_served_unless_enabled() {
    for enable_v1 in [None, Some(false)] {
        let channel = connect(enable_v1).await;

        assert!(listed_v1_services(&channel).await.is_empty());
        assert_eq!(v1_block_file(&channel).await, Err(Code::NotFound));
        assert_eq!(read_tip!(v1, channel), Err(Code::Unimplemented));
        assert!(read_tip!(v1beta, channel).is_ok());
    }
}

#[tokio::test]
async fn v1_sync_is_served_when_enabled() {
    let channel = connect(Some(true)).await;

    assert_eq!(
        listed_v1_services(&channel).await,
        ["utxorpc.v1.sync.SyncService"]
    );
    assert_eq!(v1_block_file(&channel).await, Ok(()));

    let tip = read_tip!(v1, channel);
    assert!(tip.is_ok());
    assert_eq!(tip, read_tip!(v1beta, channel));
}
