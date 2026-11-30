//! buffa messages through the plugin: a service with buffa types and the
//! `BuffaCodec` (README "Use buffa"). The plugin needs no change for this.
//! These tests keep the README path from rot.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, missing_docs)]

mod common;

#[path = "buffa/codec.rs"]
mod codec;

use std::pin::Pin;
use std::time::Duration;

use autumn_plugin_grpc::GrpcPlugin;
use autumn_web::AppState;
use autumn_web::actuator::MetricFamily;
use autumn_web::test::TestApp;
use common::{Prefix, boot, boot_with, channel};
use tokio_stream::{Stream, StreamExt as _};
use tonic::{Code, Request, Response, Status};

/// buffa messages and tonic stubs, from `proto/echo.proto` (see
/// `tests/codegen.rs`).
mod bpb {
    // `unused_imports`: the view types that this test does not use.
    #![allow(
        clippy::all,
        clippy::pedantic,
        clippy::nursery,
        missing_docs,
        unused_imports
    )]
    include!("buffa/generated/autumn.echo.v1.rs");
    include!("buffa/generated/autumn.echo.v1.Echo.rs");
}

use bpb::echo_client::EchoClient;
use bpb::echo_server::{Echo, EchoServer};

/// The echo service on buffa types. `Say` adds the `Prefix` from
/// `AppState`. The message `fail` gives `INVALID_ARGUMENT`.
struct BuffaEcho;

type Ticks = Pin<Box<dyn Stream<Item = Result<bpb::Tick, Status>> + Send>>;

#[tonic::async_trait]
impl Echo for BuffaEcho {
    async fn say(
        &self,
        request: Request<bpb::SayRequest>,
    ) -> Result<Response<bpb::SayReply>, Status> {
        let prefix = request
            .extensions()
            .get::<AppState>()
            .and_then(AppState::extension::<Prefix>)
            .map(|p| p.0.clone())
            .unwrap_or_default();
        let message = request.into_inner().message;
        if message == "fail" {
            return Err(Status::invalid_argument("fail"));
        }
        Ok(Response::new(bpb::SayReply {
            message: format!("{prefix}{message}"),
            ..Default::default()
        }))
    }

    type TicksStream = Ticks;

    async fn ticks(&self, request: Request<bpb::TicksRequest>) -> Result<Response<Ticks>, Status> {
        let count = request.into_inner().count;
        let ticks = (0..count).map(|index| {
            Ok(bpb::Tick {
                index,
                ..Default::default()
            })
        });
        Ok(Response::new(Box::pin(tokio_stream::iter(ticks))))
    }
}

fn buffa_plugin() -> GrpcPlugin {
    GrpcPlugin::new()
        .config(common::local_config())
        .development(true)
        .add_service(EchoServer::new(BuffaEcho))
        .file_descriptor_set(common::DESCRIPTOR)
}

fn say(message: &str) -> bpb::SayRequest {
    bpb::SayRequest {
        message: message.to_owned(),
        ..Default::default()
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn serves_buffa_messages() {
    let app = TestApp::new().state_initializer(|state| {
        state.insert_extension(Prefix("state:".to_owned()));
    });
    let (_http, handle) = boot_with(app, buffa_plugin());
    let mut client = EchoClient::new(channel(&handle).await);

    let reply = client.say(say("hello")).await.unwrap().into_inner();
    assert_eq!(reply.message, "state:hello");

    let stream = client
        .ticks(bpb::TicksRequest {
            count: 3,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    let ticks: Vec<u32> = stream.map(|t| t.unwrap().index).collect().await;
    assert_eq!(ticks, [0, 1, 2]);

    let status = client.say(say("fail")).await.unwrap_err();
    assert_eq!(status.code(), Code::InvalidArgument);
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn buffa_and_prost_peers_agree_on_the_wire() {
    // A prost client calls the buffa server.
    let (_http, buffa_server) = boot(buffa_plugin());
    let mut prost_client = common::EchoClient::new(channel(&buffa_server).await);
    let reply = prost_client
        .say(common::pb::SayRequest {
            message: "from prost".into(),
        })
        .await
        .unwrap();
    assert_eq!(reply.into_inner().message, "from prost");
    buffa_server.shutdown().await;

    // A buffa client calls the prost server.
    let (_http, prost_server) = boot(common::echo_plugin());
    let mut buffa_client = EchoClient::new(channel(&prost_server).await);
    let reply = buffa_client.say(say("from buffa")).await.unwrap();
    assert_eq!(reply.into_inner().message, "from buffa");
    prost_server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_bad_message_is_internal() {
    let (_http, handle) = boot(buffa_plugin());
    let mut grpc = tonic::client::Grpc::new(channel(&handle).await);
    grpc.ready().await.unwrap();
    // `count` (field 1, varint) where `SayRequest` has a string.
    let path = http::uri::PathAndQuery::from_static("/autumn.echo.v1.Echo/Say");
    let codec =
        tonic_prost::ProstCodec::<common::pb::TicksRequest, common::pb::SayReply>::default();
    let request = common::pb::TicksRequest {
        count: 7,
        interval_ms: 0,
    };
    let status = grpc
        .unary(Request::new(request), path, codec)
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::Internal, "{status:?}");
    assert!(status.message().contains("wire type"), "{status:?}");
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn metrics_and_reflection_see_the_buffa_service() {
    let (_http, handle) = boot(buffa_plugin());
    let mut client = EchoClient::new(channel(&handle).await);
    client.say(say("ok")).await.unwrap();
    common::settle(&handle).await;

    let ok = [
        ("grpc_service", "autumn.echo.v1.Echo"),
        ("grpc_method", "Say"),
        ("grpc_code", "OK"),
    ];
    assert_eq!(
        sample(&handle.metric_families(), "grpc_server_handled_total", &ok),
        Some(1.0)
    );

    let mut reflection =
        tonic_reflection::pb::v1::server_reflection_client::ServerReflectionClient::new(
            channel(&handle).await,
        );
    let request = tonic_reflection::pb::v1::ServerReflectionRequest {
        host: String::new(),
        message_request: Some(
            tonic_reflection::pb::v1::server_reflection_request::MessageRequest::ListServices(
                String::new(),
            ),
        ),
    };
    let mut responses = reflection
        .server_reflection_info(tokio_stream::once(request))
        .await
        .unwrap()
        .into_inner();
    let response = tokio::time::timeout(Duration::from_secs(5), responses.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let text = format!("{response:?}");
    assert!(text.contains("autumn.echo.v1.Echo"), "{text}");
    handle.shutdown().await;
}

fn sample(families: &[MetricFamily], name: &str, labels: &[(&str, &str)]) -> Option<f64> {
    families
        .iter()
        .find(|f| f.name == name)?
        .samples
        .iter()
        .find(|s| {
            labels
                .iter()
                .all(|(k, v)| s.labels.iter().any(|(lk, lv)| lk == k && lv == v))
        })
        .map(|s| s.value)
}

/// A handler calls a buffa service with `GrpcClient`.
#[cfg(feature = "client")]
mod client {
    use autumn_plugin_grpc::{GrpcChannel, GrpcClient, GrpcConfig, GrpcPlugin, GrpcResultExt};
    use autumn_web::AutumnError;
    use autumn_web::test::TestApp;
    use axum::extract::Path;
    use axum::routing::get;

    use super::{BuffaEcho, EchoClient, EchoServer, say};

    async fn call(
        Path(message): Path<String>,
        GrpcClient(mut echo): GrpcClient<EchoClient<GrpcChannel>>,
    ) -> Result<String, AutumnError> {
        let reply = echo.say(say(&message)).await.or_http()?;
        Ok(reply.into_inner().message)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_handler_calls_a_buffa_service() {
        let mut config = GrpcConfig::default();
        config.enabled = false;
        let plugin = GrpcPlugin::new()
            .config(config)
            .development(true)
            .client("echo", EchoClient::new)
            .client_double("echo", EchoServer::new(BuffaEcho));
        let http = TestApp::new()
            .merge(axum::Router::new().route("/say/{message}", get(call)))
            .plugin(plugin)
            .build();
        assert_eq!(http.get("/say/hi").send().await.text(), "hi");
        assert_eq!(http.get("/say/fail").send().await.status, 400);
    }
}
