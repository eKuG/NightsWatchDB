//! The reply of a profile route is bounded: names that JSON writes six times
//! their length come back as they were sent up to the limit of a reply, and
//! past it the query is refused, without the heap of the process passing a
//! stated figure.
//!
//! It is the only test in this file because the allocator counts the whole
//! process.

use common::{Resp, now_ns, opts};
use nwdb_server::Server;
use nwdb_testkit::alloc::{Counting, live, peak, reset_peak};
use opentelemetry_proto::tonic::collector::profiles::v1development::ExportProfilesServiceRequest;
use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value::Value as V};
use opentelemetry_proto::tonic::profiles::v1development::{
    Function, Line, Location, Profile, ProfilesDictionary, ResourceProfiles, Sample, ScopeProfiles,
    Stack, ValueType,
};
use opentelemetry_proto::tonic::resource::v1::Resource;
use profiles_common::send_request;
use prost::Message;
use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::time::Duration;

mod common;
mod profiles_common;

#[global_allocator]
static ALLOC: Counting = Counting;

/// The most bytes of one reply.
const REPLY: usize = 64 << 20;
/// What one query may add to the heap: the reply, the result it is written
/// from and the walk of these inputs.
const PEAK: isize = 160 << 20;

/// A name of 4 KiB that JSON writes as 24 KiB.
fn name(i: usize) -> String {
    format!("{}{i:06}", "\u{1}".repeat(4090))
}

/// A request of one service: for each profile its period and the names of its
/// samples, each sample on a stack of one function.
fn request(service: &str, profiles: &[(i64, std::ops::Range<usize>)]) -> Vec<u8> {
    let mut d = ProfilesDictionary {
        string_table: vec![String::new(), "cpu".into(), "nanoseconds".into()],
        function_table: vec![Function::default()],
        location_table: vec![Location::default()],
        stack_table: vec![Stack::default()],
        ..Default::default()
    };
    let mut strings = BTreeMap::new();
    let cpu = ValueType {
        type_strindex: 1,
        unit_strindex: 2,
    };
    let profiles = profiles
        .iter()
        .map(|(period, names)| Profile {
            sample_type: Some(cpu),
            period_type: Some(cpu),
            period: *period,
            time_unix_nano: now_ns() - 60_000_000_000,
            samples: names
                .clone()
                .map(|i| {
                    // Each name is in the request once.
                    let name_strindex = *strings.entry(i).or_insert_with(|| {
                        d.string_table.push(name(i));
                        d.string_table.len() as i32 - 1
                    });
                    d.function_table.push(Function {
                        name_strindex,
                        ..Default::default()
                    });
                    d.location_table.push(Location {
                        lines: vec![Line {
                            function_index: d.function_table.len() as i32 - 1,
                            ..Default::default()
                        }],
                        ..Default::default()
                    });
                    d.stack_table.push(Stack {
                        location_indices: vec![d.location_table.len() as i32 - 1],
                    });
                    Sample {
                        stack_index: d.stack_table.len() as i32 - 1,
                        values: vec![1],
                        ..Default::default()
                    }
                })
                .collect(),
            ..Default::default()
        })
        .collect();
    ExportProfilesServiceRequest {
        resource_profiles: vec![ResourceProfiles {
            resource: Some(Resource {
                attributes: vec![KeyValue {
                    key: "service.name".into(),
                    value: Some(AnyValue {
                        value: Some(V::StringValue(service.into())),
                    }),
                    ..Default::default()
                }],
                ..Default::default()
            }),
            scope_profiles: vec![ScopeProfiles {
                profiles,
                ..Default::default()
            }],
            ..Default::default()
        }],
        dictionary: Some(d),
    }
    .encode_to_vec()
}

/// The reply and how far the heap rose above what was live before it.
async fn measured(api: SocketAddr, target: &str) -> (Resp, isize) {
    let before = live();
    reset_peak();
    let r = common::http(api, "GET", target, "Content-Length: 0\r\n").await;
    let rose = peak() - before;
    eprintln!(
        "{target}: {} with {} bytes, the heap rose by {rose}",
        r.status,
        r.body.len()
    );
    (r, rose)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reply_is_at_most_64_mib_and_its_names_are_as_sent() {
    let dir = tempfile::tempdir().unwrap();
    let mut o = opts(dir.path());
    o.engine.flush_interval = Duration::from_secs(3600);
    let server = Server::start(o).await.unwrap();
    let api = server.api_addr();
    let refusal = format!("the query needs more than {REPLY} bytes of state; narrow the range");
    let flame = "/api/v1/profiles/flamegraph?type=cpu&max_nodes=65536&service=a";

    send_request(&server, request("a", &[(1, 0..800)])).await;
    let (r, rose) = measured(api, flame).await;
    assert_eq!(r.status, 200);
    assert!(r.body.len() > 800 * 24_000 && r.body.len() <= REPLY);
    // The client's copy of the reply is in the count too.
    assert!(rose < PEAK, "{rose}");
    let reply = r.json();
    let got: BTreeSet<&str> = reply["names"]
        .as_array()
        .unwrap()
        .iter()
        .map(|n| n.as_str().unwrap())
        .collect();
    let sent: Vec<String> = (0..800).map(name).collect();
    let mut want: BTreeSet<&str> = sent.iter().map(String::as_str).collect();
    want.insert("all");
    assert!(got == want, "the names are not the ones sent");

    for from in [800, 1600, 2400] {
        send_request(&server, request("a", &[(1, from..from + 800)])).await;
    }
    let (r, rose) = measured(api, flame).await;
    assert_eq!((r.status, r.error()), (400, refusal.clone()));
    assert!(rose < PEAK, "{rose}");

    // The list of types repeats the service in every entry. A service name is
    // at most 1,024 bytes, which JSON writes as 6 KiB here, so it takes some
    // twelve thousand entries to pass the limit of a reply.
    let service = "\u{1}".repeat(1024);
    let periods: Vec<_> = (0..12_000).map(|p| (p, 0..1)).collect();
    send_request(&server, request(&service, &periods[..100])).await;
    let (r, _) = measured(api, "/api/v1/profiles/types").await;
    assert_eq!(r.status, 200);
    assert!(
        r.json()["types"]
            .as_array()
            .unwrap()
            .iter()
            .any(|t| t["service"] == service.as_str())
    );
    for some in periods[100..].chunks(100) {
        send_request(&server, request(&service, some)).await;
    }
    let (r, rose) = measured(api, "/api/v1/profiles/types").await;
    assert_eq!((r.status, r.error()), (400, refusal));
    assert!(rose < PEAK, "{rose}");
    server.shutdown().await.unwrap();
}
