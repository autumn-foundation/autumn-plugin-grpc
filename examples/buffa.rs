//! The echo app with buffa messages in place of prost. gRPC is on port
//! 50051, HTTP on port 3000.
//!
//! ```text
//! cargo run --example buffa
//!
//! grpcurl -plaintext -d '{"message":"hello"}' \
//!   localhost:50051 autumn.echo.v1.Echo/Say
//! grpcurl -plaintext -d '{"count":3,"interval_ms":200}' \
//!   localhost:50051 autumn.echo.v1.Echo/Ticks
//! ```
//!
//! The plugin does not know the message library. It serves any tonic
//! service. Two files make the buffa service:
//!
//! - `tests/buffa/codec.rs`: `BuffaCodec`, a tonic codec for buffa
//!   messages.
//! - `tests/buffa/generated/`: the descriptor set, buffa messages, and
//!   tonic stubs that use `BuffaCodec`, from `proto/echo.proto` (see
//!   `generate_buffa` in `tests/codegen.rs`).

use std::pin::Pin;
use std::time::Duration;

use autumn_plugin_grpc::GrpcPlugin;
use autumn_plugin_grpc::tonic::{self, Request, Response, Status};
use tokio_stream::Stream;

#[path = "../tests/buffa/codec.rs"]
mod codec;

mod pb {
    // `unused_imports`: the view types that this example does not use.
    #![allow(
        clippy::all,
        clippy::pedantic,
        clippy::nursery,
        missing_docs,
        unused_imports
    )]
    include!("../tests/buffa/generated/autumn.echo.v1.rs");
    include!("../tests/buffa/generated/autumn.echo.v1.Echo.rs");
}

/// For reflection and exact metric labels.
const DESCRIPTOR: &[u8] = include_bytes!("../tests/buffa/generated/echo_descriptor.bin");

struct EchoService;

type Ticks = Pin<Box<dyn Stream<Item = Result<pb::Tick, Status>> + Send>>;

#[tonic::async_trait]
impl pb::echo_server::Echo for EchoService {
    async fn say(
        &self,
        request: Request<pb::SayRequest>,
    ) -> Result<Response<pb::SayReply>, Status> {
        // buffa messages keep unknown fields, so fill the rest with defaults.
        Ok(Response::new(pb::SayReply {
            message: request.into_inner().message,
            ..Default::default()
        }))
    }

    type TicksStream = Ticks;

    async fn ticks(&self, request: Request<pb::TicksRequest>) -> Result<Response<Ticks>, Status> {
        let pb::TicksRequest {
            count, interval_ms, ..
        } = request.into_inner();
        let interval = Duration::from_millis(u64::from(interval_ms.max(1)));
        let ticks = (0..count).map(|index| {
            Ok(pb::Tick {
                index,
                ..Default::default()
            })
        });
        let stream = tokio_stream::StreamExt::throttle(tokio_stream::iter(ticks), interval);
        Ok(Response::new(Box::pin(stream)))
    }
}

/// Autumn needs one typed route to boot.
#[autumn_web::get("/")]
async fn index() -> &'static str {
    "HTTP on :3000, gRPC (buffa) on :50051\n"
}

#[autumn_web::main]
async fn main() {
    Box::pin(
        autumn_web::app()
            .routes(autumn_web::routes![index])
            .plugin(
                GrpcPlugin::new()
                    .add_service(pb::echo_server::EchoServer::new(EchoService))
                    .file_descriptor_set(DESCRIPTOR),
            )
            .run(),
    )
    .await;
}
