//! The README: a read route answers GET and every other method is a 405
//! (`GET` also answered `HEAD`, and ran the whole query, until the API
//! refused it). The same for `/healthz`, which the README describes as a GET
//! only. A path that does not exist is a 404 for any method.

mod common;

use nwdb_server::Server;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_method_but_get_is_a_405_on_every_read_route() {
    let dir = tempfile::tempdir().unwrap();
    let server = Server::start(common::opts(dir.path())).await.unwrap();
    let api = server.api_addr();
    let trace = format!("/api/v1/traces/{}", "0".repeat(32));
    let routes = [
        "/healthz",
        "/api/v1/stats",
        "/api/v1/traces",
        trace.as_str(),
        "/api/v1/tokens",
        "/api/v1/search",
        "/api/v1/logs",
        "/api/v1/logs?limit=1",
        "/api/v1/traces?limit=1",
    ];
    let mut wrong = Vec::new();
    for route in routes {
        for method in ["HEAD", "OPTIONS", "TRACE", "POST", "PUT", "DELETE", "PATCH"] {
            let r = common::http(api, method, route, "").await;
            if r.status != 405 {
                wrong.push(format!("{method} {route}: {}", r.status));
            }
        }
        let r = common::http(api, "GET", route, "").await;
        if r.status == 405 || r.status == 404 && route != trace {
            wrong.push(format!("GET {route}: {}", r.status));
        }
    }
    let r = common::http(api, "HEAD", "/nothing", "").await;
    if r.status != 404 {
        wrong.push(format!("HEAD /nothing: {}", r.status));
    }
    server.shutdown().await.unwrap();
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
