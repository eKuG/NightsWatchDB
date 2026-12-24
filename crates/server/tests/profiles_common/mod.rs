//! What the tests of the profile routes share: sending a request through the
//! gRPC door.

use crate::common::connect;
use bytes::Bytes;
use http::Request;
use http_body_util::{BodyExt, Full};
use nwdb_server::Server;

/// Sends one export request and checks that all of it was stored.
pub async fn send_request(server: &Server, payload: Vec<u8>) {
    let mut m = vec![0u8];
    m.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    m.extend_from_slice(&payload);
    let mut conn = connect::<Full<Bytes>>(server.otlp_grpc_addr()).await;
    let req = Request::post(
        "http://localhost\
         /opentelemetry.proto.collector.profiles.v1development.ProfilesService/Export",
    )
    .header("content-type", "application/grpc")
    .body(Full::new(Bytes::from(m)))
    .unwrap();
    conn.ready().await.unwrap();
    let (head, body) = conn.send_request(req).await.unwrap().into_parts();
    let collected = body.collect().await.unwrap();
    let status = head
        .headers
        .get("grpc-status")
        .or_else(|| collected.trailers().and_then(|t| t.get("grpc-status")))
        .unwrap();
    assert_eq!(status, "0");
    // An empty reply message: nothing was refused.
    assert_eq!(collected.to_bytes().len(), 5);
}
