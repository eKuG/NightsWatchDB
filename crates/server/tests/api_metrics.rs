//! The metric read routes over HTTP: points are sent through the gRPC door and
//! read back, from the buffer and from a part. The semantics of each function
//! are the engine's tests; these pin what the server adds: parameters, stream
//! selection, grouping by attribute text, the shape of each reply and its
//! limits.

mod common;
mod metrics_common;

use metrics_common::*;
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::common::v1::any_value::Value as AnyV;
use opentelemetry_proto::tonic::metrics::v1::{Exemplar, exemplar};
use opentelemetry_proto::tonic::resource::v1::Resource;
use prost::Message;
use serde_json::{Value as Json, json};

const S: i64 = SECOND;

fn range(t: i64) -> String {
    format!("from={t}&to={}", t + 60 * S)
}

/// Every bad parameter is a 400 whose message names it and is short.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn each_bad_metric_parameter_is_400_with_a_short_message() {
    let dir = tempfile::tempdir().unwrap();
    let server = server(dir.path()).await;
    let m = "/api/v1/metrics";
    let cases = [
        (format!("{m}?limit=0"), "`limit` must be 1 to 1000"),
        (format!("{m}?limit=1001"), "`limit` must be 1 to 1000"),
        (format!("{m}?limit=abc"), "`limit` must be 1 to 1000"),
        (
            format!("{m}?from=-1"),
            "`from` must be at least 0 and less than `to`",
        ),
        (
            format!("{m}?from=5&to=5"),
            "`from` must be at least 0 and less than `to`",
        ),
        (
            format!("{m}?from=6&to=5"),
            "`from` must be at least 0 and less than `to`",
        ),
        (format!("{m}?from=x"), "`from` must be an integer"),
        (format!("{m}?to=x"), "`to` must be an integer"),
        (format!("{m}?bogus=1"), "unknown parameter `bogus`"),
        (format!("{m}?name=x"), "unknown parameter `name`"),
        (format!("{m}/series"), "`name` is required"),
        (
            format!("{m}/series?name=x&kind=bogus"),
            "`kind` must be one of",
        ),
        (
            format!("{m}/series?name=x&temporality=x"),
            "`temporality` must be delta or cumulative",
        ),
        (
            format!("{m}/series?name=x&monotonic=1"),
            "`monotonic` must be true or false",
        ),
        (
            format!("{m}/series?name=x&after=abc"),
            "`after` must be 32 hex digits",
        ),
        (
            format!("{m}/series?name=x&after={}", "g".repeat(32)),
            "`after` must be 32 hex digits",
        ),
        (
            format!("{m}/series?name=x&attr.k=1&attr.k=2"),
            "must be given once",
        ),
        (format!("{m}/series?name=x&attr.=1"), "must be given once"),
        (
            format!("{m}/series?name=x&step=5"),
            "unknown parameter `step`",
        ),
        (
            format!("{m}/series?name=x&fn=last"),
            "unknown parameter `fn`",
        ),
        (format!("{m}/query?name=x"), "`fn` is required"),
        (format!("{m}/query?name=x&fn=bogus"), "`fn` must be one of"),
        (format!("{m}/query?name=x&fn=quantile"), "`q` is required"),
        (
            format!("{m}/query?name=x&fn=quantile&q=2"),
            "`q` must be 0 to 1",
        ),
        (
            format!("{m}/query?name=x&fn=quantile&q=-0.1"),
            "`q` must be 0 to 1",
        ),
        (
            format!("{m}/query?name=x&fn=quantile&q=NaN"),
            "`q` must be a finite number",
        ),
        (
            format!("{m}/query?name=x&fn=last&q=0.5"),
            "`q` is only allowed",
        ),
        (
            format!("{m}/query?name=x&fn=last&step=0"),
            "`step` must be at least 1",
        ),
        (
            format!("{m}/query?name=x&fn=last&step=x"),
            "`step` must be an integer",
        ),
        (
            format!("{m}/query?name=x&fn=last&by="),
            "`by` must be 1 to 3",
        ),
        (
            format!("{m}/query?name=x&fn=last&by=a,a"),
            "`by` must be 1 to 3",
        ),
        (
            format!("{m}/query?name=x&fn=last&by=a,,b"),
            "`by` must be 1 to 3",
        ),
        (
            format!("{m}/query?name=x&fn=last&by=a,b,c,d"),
            "`by` must be 1 to 3",
        ),
        (
            format!("{m}/query?name=x&fn=last&from=0&to=2001&step=1"),
            "more than 2000 buckets",
        ),
        (
            format!("{m}/exemplars?name=x&limit=0"),
            "`limit` must be 1 to 1000",
        ),
        (
            format!("{m}/exemplars?name=x&attr.a=1&attr.a=1"),
            "must be given once",
        ),
        (
            format!("{m}/exemplars?name=x&by=a"),
            "unknown parameter `by`",
        ),
    ];
    for (target, want) in cases {
        let r = get(&server, &target).await;
        assert_eq!(r.status, 400, "{target}");
        assert!(r.error().contains(want), "{target}: {}", r.error());
        assert!(
            r.body.len() < 1024,
            "{target}: a 400 of {} bytes",
            r.body.len()
        );
    }
    // A long name of a parameter is not repeated.
    let long = "%01".repeat(20_000);
    let r = get(&server, &format!("{m}?{long}=1")).await;
    assert_eq!(r.status, 400);
    assert!(r.body.len() < 1024, "a 400 of {} bytes", r.body.len());
    server.shutdown().await.unwrap();
}

/// Range, step, function and stream errors that need a stream.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn range_step_function_and_missing_stream_errors() {
    let dir = tempfile::tempdir().unwrap();
    let server = server(dir.path()).await;
    let t = t0();
    let points = vec![
        int_point(t + 10 * S, 0, 1, vec![]),
        int_point(t + 500, 0, 1, vec![]),
    ];
    send(&server, "svc", vec![gauge("g", "1", points)]).await;
    let q = |extra: &str| format!("/api/v1/metrics/query?name=g&{}&{extra}", range(t));

    // A function the stream does not allow is named with the allowed ones.
    for f in ["sum", "rate", "increase", "quantile&q=0.5"] {
        let e = bad(&server, &q(&format!("fn={f}"))).await;
        assert!(
            e.contains("not allowed on this stream; allowed: last, min, max, avg, count"),
            "{f}: {e}"
        );
    }
    // No stream: 404, for an unknown name and for a narrowing that leaves none.
    for target in [
        format!("/api/v1/metrics/series?name=nope&{}", range(t)),
        format!("/api/v1/metrics/query?name=nope&fn=last&{}", range(t)),
        format!("/api/v1/metrics/exemplars?name=nope&{}", range(t)),
        format!("/api/v1/metrics/series?name=g&kind=histogram&{}", range(t)),
        format!("/api/v1/metrics/series?name=g&unit=By&{}", range(t)),
        format!(
            "/api/v1/metrics/series?name=g&temporality=delta&{}",
            range(t)
        ),
        format!("/api/v1/metrics/series?name=g&monotonic=true&{}", range(t)),
        // No point in a window the range touches (windows are 2 hours).
        format!(
            "/api/v1/metrics/series?name=g&from={}&to={}",
            t - 5 * 3600 * S,
            t - 4 * 3600 * S
        ),
    ] {
        let r = get(&server, &target).await;
        assert_eq!(r.status, 404, "{target}");
        assert!(
            r.error().contains("no metric stream named"),
            "{target}: {}",
            r.error()
        );
    }
    // The default step is a hundredth of the range, and at least 60 s.
    let j = ok(
        &server,
        &format!(
            "/api/v1/metrics/query?name=g&fn=last&from={}&to={}",
            t,
            t + 3600 * S
        ),
    )
    .await;
    assert_eq!(j["step"], json!(60 * S));
    let j = ok(
        &server,
        &format!(
            "/api/v1/metrics/query?name=g&fn=last&from={}&to={}",
            t,
            t + 10_000 * S
        ),
    )
    .await;
    assert_eq!(j["step"], json!(100 * S));
    // 334 buckets are fine and 2001 are not.
    let j = ok(
        &server,
        &format!(
            "/api/v1/metrics/query?name=g&fn=last&from={t}&to={}&step=3",
            t + 1000
        ),
    )
    .await;
    assert_eq!(j["groups"][0]["values"].as_array().unwrap().len(), 334);
    assert_eq!(j["step"], json!(3));
    let e = bad(
        &server,
        &format!(
            "/api/v1/metrics/query?name=g&fn=last&from={t}&to={}&step=1",
            t + 2001
        ),
    )
    .await;
    assert!(e.contains("more than 2000 buckets"), "{e}");
    server.shutdown().await.unwrap();
}

/// Two streams of one name: the error lists them, and `monotonic` picks one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_ambiguous_name_lists_its_streams() {
    let dir = tempfile::tempdir().unwrap();
    let server = server(dir.path()).await;
    let t = t0();
    let pt = |v| vec![int_point(t + 10 * S, t, v, vec![])];
    send(
        &server,
        "svc",
        vec![
            sum("x", "1", true, true, pt(5)),
            sum("x", "1", true, false, pt(6)),
        ],
    )
    .await;
    // Twelve streams of one name.
    let gauges = (0..12)
        .map(|i| gauge("m", &format!("u{i:02}"), pt(1)))
        .collect();
    send(&server, "svc", gauges).await;

    let both = "`x` matches 2 streams; add the parameters of one: \
        kind=sum&unit=1&temporality=cumulative&monotonic=false | \
        kind=sum&unit=1&temporality=cumulative&monotonic=true";
    for route in ["query", "series", "exemplars"] {
        let extra = if route == "query" { "&fn=count" } else { "" };
        let target = format!("/api/v1/metrics/{route}?name=x&{}{extra}", range(t));
        assert_eq!(bad(&server, &target).await, both, "{route}");
    }
    let e = bad(
        &server,
        &format!("/api/v1/metrics/series?name=m&{}", range(t)),
    )
    .await;
    assert!(e.contains("`m` matches 12 streams"), "{e}");
    assert!(e.contains("unit=u09") && !e.contains("unit=u10"), "{e}");
    assert!(e.ends_with("and 2 more"), "{e}");

    // `monotonic` selects one, and the reply says which.
    for (mono, value) in [(true, 5), (false, 6)] {
        let j = ok(
            &server,
            &format!(
                "/api/v1/metrics/query?name=x&monotonic={mono}&fn=last&{}",
                range(t)
            ),
        )
        .await;
        assert_eq!(j["monotonic"], json!(mono));
        assert_eq!(j["groups"][0]["values"][0], json!(value));
    }
    // So do `kind`, `unit` and `temporality`, which a gauge does not have.
    let j = ok(
        &server,
        &format!(
            "/api/v1/metrics/series?name=m&unit=u03&kind=gauge&{}",
            range(t)
        ),
    )
    .await;
    assert_eq!(j["series"].as_array().unwrap().len(), 1);
    assert_eq!(
        get(
            &server,
            &format!(
                "/api/v1/metrics/series?name=m&unit=u03&temporality=delta&{}",
                range(t)
            )
        )
        .await
        .status,
        404
    );
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn host_check_applies_and_post_is_405() {
    let dir = tempfile::tempdir().unwrap();
    let server = server(dir.path()).await;
    let api = server.api_addr();
    let routes = [
        "/api/v1/metrics",
        "/api/v1/metrics/series?name=x",
        "/api/v1/metrics/query?name=x&fn=last",
        "/api/v1/metrics/exemplars?name=x",
    ];
    for route in routes {
        let r = common::http(api, "GET", route, "Host: evil.example\r\n").await;
        assert_eq!(r.status, 421, "{route}");
        assert!(r.error().contains("api-allowed-hosts"), "{route}");
        for method in ["POST", "PUT", "DELETE", "PATCH", "HEAD", "OPTIONS"] {
            let r = common::http(api, method, route, "").await;
            assert_eq!(r.status, 405, "{method} {route}");
        }
        // Allowed Host, a GET: a reply of ours (no stream x is a 404).
        let r = common::http(api, "GET", route, "Host: 127.0.0.1:4320\r\n").await;
        assert!(matches!(r.status, 200 | 404), "{route}: {}", r.status);
        assert!(r.headers.contains("application/json"), "{route}");
        r.json();
    }
    server.shutdown().await.unwrap();
}

/// Exemplars and attributes that are not what the writer expects still give
/// JSON that parses: an exemplar that cannot be read keeps its series and
/// point time and its bytes as `$unparsed`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hostile_stored_exemplar_bytes_render_valid_json() {
    let dir = tempfile::tempdir().unwrap();
    let server = server(dir.path()).await;
    let t = t0();
    let broken = Exemplar {
        time_unix_nano: (t + 5 * S) as u64,
        value: Some(exemplar::Value::AsInt(5)),
        trace_id: vec![0xAB; 16],
        ..Default::default()
    };
    let odd_key = Exemplar {
        time_unix_nano: (t + 6 * S) as u64,
        value: Some(exemplar::Value::AsDouble(1.5)),
        filtered_attributes: vec![kv("zz", "v")],
        ..Default::default()
    };
    let p = hist_point(t + 10 * S, t, &[1.0], &[1, 1], vec![broken, odd_key]);
    let request = ExportMetricsServiceRequest {
        resource_metrics: vec![resource_metrics(
            "svc",
            vec![histogram("hostile", "s", false, vec![p])],
        )],
    };
    let mut payload = request.encode_to_vec();
    let patch = |bytes: &mut Vec<u8>, from: &[u8], to: &[u8]| {
        let at = bytes
            .windows(from.len())
            .position(|w| w == from)
            .expect("pattern");
        bytes[at..at + to.len()].copy_from_slice(to);
    };
    // The trace id's field now has a wire type that does not exist, and a key
    // is not UTF-8.
    let mut from = vec![0x2A, 0x10];
    from.extend([0xAB; 16]);
    patch(&mut payload, &from, &[0x2B]);
    patch(
        &mut payload,
        &[0x0A, 0x02, b'z', b'z'],
        &[0x0A, 0x02, 0xFF, 0xFE],
    );
    export_raw(server.otlp_grpc_addr(), payload).await;

    let target = format!("/api/v1/metrics/exemplars?name=hostile&{}", range(t));
    for flushed in [false, true] {
        if flushed {
            flush(&server).await;
        }
        let j = ok(&server, &target).await;
        let items = j["exemplars"].as_array().unwrap();
        assert_eq!(items.len(), 2, "{j}");
        let id = items[0]["series"].as_str().unwrap();
        assert_eq!(id.len(), 32);
        assert_eq!(items[0]["point_time"], json!(t + 10 * S));
        let keys: Vec<_> = items[0].as_object().unwrap().keys().cloned().collect();
        assert_eq!(keys, ["$unparsed", "point_time", "series"], "{j}");
        assert!(!items[0]["$unparsed"].as_str().unwrap().is_empty());
        // The odd key is shown with replacement characters.
        let attrs = items[1]["attributes"].as_object().unwrap();
        assert_eq!(attrs.len(), 1, "{j}");
        assert!(attrs.keys().next().unwrap().contains('\u{fffd}'), "{j}");
        assert_eq!(items[1]["value"], json!(1.5));
        assert_eq!(j["truncated"], json!(false));
    }
    // The other routes still read the series.
    let j = ok(
        &server,
        &format!("/api/v1/metrics/series?name=hostile&{}", range(t)),
    )
    .await;
    assert_eq!(j["series"].as_array().unwrap().len(), 1);
    let j = ok(
        &server,
        &format!(
            "/api/v1/metrics/query?name=hostile&fn=increase&{}",
            range(t)
        ),
    )
    .await;
    assert_eq!(j["groups"][0]["values"][0], json!(2));
    server.shutdown().await.unwrap();
}

/// NaN and the infinities are values; in a reply they are strings.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn non_finite_values_render_as_strings() {
    let dir = tempfile::tempdir().unwrap();
    let server = server(dir.path()).await;
    let t = t0();
    let pts = |vs: &[f64]| {
        vs.iter()
            .enumerate()
            .map(|(i, v)| point(t + (10 + i as i64) * S, 0, *v, vec![]))
            .collect::<Vec<_>>()
    };
    let nan = f64::NAN;
    let exemplars = [nan, f64::INFINITY, f64::NEG_INFINITY]
        .iter()
        .enumerate()
        .map(|(i, v)| exemplar_double(t + i as i64 + 1, *v))
        .collect();
    send(
        &server,
        "svc",
        vec![
            gauge("some.nan", "1", pts(&[nan, 1.0, 3.0])),
            gauge("all.nan", "1", pts(&[nan, nan])),
            gauge("infs", "1", pts(&[f64::INFINITY, f64::NEG_INFINITY])),
            histogram(
                "hist",
                "s",
                false,
                vec![hist_point(t + 10 * S, t, &[1.0], &[1, 1], exemplars)],
            ),
        ],
    )
    .await;
    let values = |name: &'static str, f: &'static str| {
        let server = &server;
        async move {
            let j = ok(
                server,
                &format!(
                    "/api/v1/metrics/query?name={name}&fn={f}&{}&step=60000000000",
                    range(t)
                ),
            )
            .await;
            j["groups"][0]["values"].clone()
        }
    };
    for flushed in [false, true] {
        if flushed {
            flush(&server).await;
        }
        assert_eq!(values("some.nan", "min").await, json!([1]));
        assert_eq!(values("some.nan", "max").await, json!([3]));
        assert_eq!(values("some.nan", "avg").await, json!(["NaN"]));
        assert_eq!(values("some.nan", "count").await, json!([3]));
        assert_eq!(values("some.nan", "last").await, json!([3]));
        assert_eq!(values("all.nan", "min").await, json!(["NaN"]));
        assert_eq!(values("infs", "max").await, json!(["+Inf"]));
        assert_eq!(values("infs", "min").await, json!(["-Inf"]));
        assert_eq!(values("infs", "avg").await, json!(["NaN"]));
        assert_eq!(values("infs", "count").await, json!([2]));
        let j = ok(
            &server,
            &format!("/api/v1/metrics/exemplars?name=hist&{}", range(t)),
        )
        .await;
        let got: Vec<&Json> = j["exemplars"]
            .as_array()
            .unwrap()
            .iter()
            .map(|e| &e["value"])
            .collect();
        assert_eq!(got, [&json!("NaN"), &json!("+Inf"), &json!("-Inf")]);
    }
    server.shutdown().await.unwrap();
}

/// A series is listed once and an exemplar page stops at 4 MiB of rendered
/// values, plus the item that passed it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn series_and_exemplar_pages_stay_within_4_mib() {
    const MIB: usize = 1 << 20;
    let dir = tempfile::tempdir().unwrap();
    let server = server(dir.path()).await;
    let t = t0();
    // A control character is six bytes in JSON, so each value is 240 KB.
    let big = "\u{1}".repeat(40_000);
    let item = 6 * 40_000 + 1000;
    for batch in 0..6 {
        let points = (0..10)
            .map(|i| {
                let n = batch * 10 + i;
                int_point(
                    t + 10 * S,
                    0,
                    1,
                    vec![kv("i", &n.to_string()), kv("big", &big)],
                )
            })
            .collect();
        send(&server, "svc", vec![gauge("wide", "1", points)]).await;
    }
    let with_exemplars = (0..60)
        .map(|i| {
            let mut e = exemplar_double(t + i, 1.0);
            e.filtered_attributes = vec![kv("big", &big)];
            hist_point(t + 10 * S + i, t, &[1.0], &[1, 1], vec![e])
        })
        .collect();
    send(
        &server,
        "svc",
        vec![histogram("tall", "s", false, with_exemplars)],
    )
    .await;

    for flushed in [false, true] {
        if flushed {
            flush(&server).await;
        }
        let mut seen = std::collections::BTreeSet::new();
        let mut after = String::new();
        let mut pages = 0;
        loop {
            let r = get(
                &server,
                &format!(
                    "/api/v1/metrics/series?name=wide&{}&limit=1000{after}",
                    range(t)
                ),
            )
            .await;
            assert_eq!(r.status, 200);
            assert!(
                r.body.len() <= 4 * MIB + item,
                "a page of {} bytes",
                r.body.len()
            );
            let j = r.json();
            for s in j["series"].as_array().unwrap() {
                assert!(
                    seen.insert(s["id"].as_str().unwrap().to_owned()),
                    "listed twice"
                );
            }
            pages += 1;
            match j.get("next") {
                Some(n) => after = format!("&after={}", n.as_str().unwrap()),
                None => break,
            }
        }
        assert_eq!(seen.len(), 60);
        assert!(pages >= 3, "{pages} pages");

        let r = get(
            &server,
            &format!(
                "/api/v1/metrics/exemplars?name=tall&{}&limit=1000",
                range(t)
            ),
        )
        .await;
        assert_eq!(r.status, 200);
        assert!(
            r.body.len() <= 4 * MIB + item,
            "a reply of {} bytes",
            r.body.len()
        );
        let j = r.json();
        let n = j["exemplars"].as_array().unwrap().len();
        assert!((10..60).contains(&n), "{n} exemplars");
        assert_eq!(j["truncated"], json!(true));
        // The same range with fewer exemplars is not cut.
        let j = ok(
            &server,
            &format!("/api/v1/metrics/exemplars?name=tall&{}&limit=5", range(t)),
        )
        .await;
        assert_eq!(j["exemplars"].as_array().unwrap().len(), 5);
        assert_eq!(j["truncated"], json!(true));
    }
    server.shutdown().await.unwrap();
}

fn resource_of(
    attrs: Vec<opentelemetry_proto::tonic::common::v1::KeyValue>,
    metrics: Vec<opentelemetry_proto::tonic::metrics::v1::Metric>,
) -> opentelemetry_proto::tonic::metrics::v1::ResourceMetrics {
    let mut r = resource_metrics("unused", metrics);
    r.resource = Some(Resource {
        attributes: attrs,
        ..Default::default()
    });
    r
}

/// Key text: point attributes before resource attributes, a missing key is
/// null, and an int and a double are different text.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn group_keys_compare_and_sort_as_text() {
    let dir = tempfile::tempdir().unwrap();
    let server = server(dir.path()).await;
    let t = t0();
    let g = |attrs| vec![gauge("g", "1", vec![int_point(t + 10 * S, 0, 1, attrs)])];
    let res = |n: &str, v: &str| kv(n, v);
    export(
        &server,
        vec![
            resource_of(vec![res("s", "A")], g(vec![kv("k", "a")])),
            resource_of(vec![res("s", "B"), res("k", "b")], g(vec![])),
            resource_of(vec![res("s", "C"), res("k", "r")], g(vec![kv("k", "c")])),
            resource_of(vec![res("s", "D")], g(vec![])),
            resource_of(
                vec![res("s", "E")],
                g(vec![kv_any("k", AnyV::DoubleValue(1.0))]),
            ),
            resource_of(vec![res("s", "F")], g(vec![kv_any("k", AnyV::IntValue(1))])),
            resource_of(
                vec![res("s", "G")],
                g(vec![kv_any("k", AnyV::BoolValue(true))]),
            ),
        ],
    )
    .await;
    for flushed in [false, true] {
        if flushed {
            flush(&server).await;
        }
        let j = ok(
            &server,
            &format!("/api/v1/metrics/query?name=g&fn=count&by=k&{}", range(t)),
        )
        .await;
        let keys: Vec<Json> = j["groups"]
            .as_array()
            .unwrap()
            .iter()
            .map(|g| g["key"]["k"].clone())
            .collect();
        assert_eq!(
            keys,
            [
                json!(null),
                json!("1"),
                json!("1.0"),
                json!("a"),
                json!("b"),
                json!("c"),
                json!("true")
            ]
        );
        assert!(
            j["groups"]
                .as_array()
                .unwrap()
                .iter()
                .all(|g| g["series"] == json!(1))
        );
        // A filter takes the same text, and never matches a missing key.
        for (v, n) in [
            ("1", 1),
            ("1.0", 1),
            ("true", 1),
            ("c", 1),
            ("r", 0),
            ("b", 1),
            ("zz", 0),
        ] {
            let j = ok(
                &server,
                &format!("/api/v1/metrics/series?name=g&{}&attr.k={v}", range(t)),
            )
            .await;
            assert_eq!(j["series"].as_array().unwrap().len(), n, "attr.k={v}");
        }
        // Two filters must both match.
        let j = ok(
            &server,
            &format!(
                "/api/v1/metrics/series?name=g&{}&attr.k=c&attr.s=C",
                range(t)
            ),
        )
        .await;
        assert_eq!(j["series"].as_array().unwrap().len(), 1);
        let j = ok(
            &server,
            &format!(
                "/api/v1/metrics/series?name=g&{}&attr.k=c&attr.s=A",
                range(t)
            ),
        )
        .await;
        assert_eq!(j["series"].as_array().unwrap().len(), 0);
    }
    server.shutdown().await.unwrap();
}

/// One, three and four keys of `by`, and groups made of resource and point
/// attributes together.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn by_takes_one_to_three_keys() {
    let dir = tempfile::tempdir().unwrap();
    let server = server(dir.path()).await;
    let t = t0();
    let at = |a: &str, b: &str, c: &str| vec![kv("a", a), kv("b", b), kv("c", c)];
    send(
        &server,
        "svc",
        vec![gauge(
            "g",
            "1",
            vec![
                int_point(t + 10 * S, 0, 1, at("x", "p", "1")),
                int_point(t + 10 * S, 0, 2, at("x", "p", "2")),
                int_point(t + 10 * S, 0, 4, at("x", "q", "1")),
                int_point(t + 10 * S, 0, 8, at("y", "p", "1")),
            ],
        )],
    )
    .await;
    let q = |by: &str| format!("/api/v1/metrics/query?name=g&fn=last&{}&by={by}", range(t));
    for flushed in [false, true] {
        if flushed {
            flush(&server).await;
        }
        let j = ok(&server, &q("a")).await;
        assert_eq!(j["by"], json!(["a"]));
        let got: Vec<(Json, Json)> = j["groups"]
            .as_array()
            .unwrap()
            .iter()
            .map(|g| (g["key"]["a"].clone(), g["values"][0].clone()))
            .collect();
        assert_eq!(got, [(json!("x"), json!(7)), (json!("y"), json!(8))]);
        let j = ok(&server, &q("a,b,c")).await;
        assert_eq!(j["by"], json!(["a", "b", "c"]));
        assert_eq!(j["groups"].as_array().unwrap().len(), 4);
        assert_eq!(
            j["groups"][0],
            json!({"key": {"a": "x", "b": "p", "c": "1"}, "series": 1, "values": [1], "incompatible": []})
        );
        // A resource key is a key too.
        let j = ok(&server, &q("host.name,a")).await;
        assert_eq!(j["groups"][0]["key"], json!({"host.name": "h1", "a": "x"}));
        assert_eq!(j["groups"][0]["values"][0], json!(7));
        assert!(
            bad(&server, &q("a,b,c,d"))
                .await
                .contains("`by` must be 1 to 3")
        );
    }
    server.shutdown().await.unwrap();
}

/// 100 listed groups are served and the 101st is the spec's error.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn more_than_100_groups_is_the_spec_error() {
    let dir = tempfile::tempdir().unwrap();
    let server = server(dir.path()).await;
    let t = t0();
    let pts = |n: usize| {
        (0..n)
            .map(|i| int_point(t + 10 * S, 0, 1, vec![kv("i", &i.to_string())]))
            .collect::<Vec<_>>()
    };
    send(
        &server,
        "svc",
        vec![
            gauge("hundred", "1", pts(100)),
            gauge("more", "1", pts(101)),
        ],
    )
    .await;
    for flushed in [false, true] {
        if flushed {
            flush(&server).await;
        }
        let j = ok(
            &server,
            &format!(
                "/api/v1/metrics/query?name=hundred&fn=last&by=i&{}",
                range(t)
            ),
        )
        .await;
        assert_eq!(j["groups"].as_array().unwrap().len(), 100);
        let e = bad(
            &server,
            &format!("/api/v1/metrics/query?name=more&fn=last&by=i&{}", range(t)),
        )
        .await;
        assert_eq!(
            e,
            "more than 100 groups; add filters or group by fewer keys"
        );
        // Fewer keys or a filter bring it back under the limit.
        let j = ok(
            &server,
            &format!("/api/v1/metrics/query?name=more&fn=last&{}", range(t)),
        )
        .await;
        assert_eq!(j["groups"][0]["series"], json!(101));
        let j = ok(
            &server,
            &format!(
                "/api/v1/metrics/query?name=more&fn=last&by=i&attr.i=7&{}",
                range(t)
            ),
        )
        .await;
        assert_eq!(j["groups"].as_array().unwrap().len(), 1);
    }
    server.shutdown().await.unwrap();
}

/// The counters of `/api/v1/stats` for metrics.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_stats_have_the_metric_fields() {
    let dir = tempfile::tempdir().unwrap();
    let server = server(dir.path()).await;
    let t = t0();
    let fields = [
        "metrics_buffered",
        "metric_parts",
        "metric_bytes",
        "metric_points",
        "metric_points_deduplicated",
    ];
    let j = ok(&server, "/api/v1/stats").await;
    for f in fields {
        assert_eq!(j[f], json!(0), "{f}");
    }
    // Four points, two of them the same point.
    let pts = vec![
        int_point(t + 10 * S, 0, 1, vec![]),
        int_point(t + 20 * S, 0, 2, vec![]),
        int_point(t + 20 * S, 0, 9, vec![]),
        int_point(t + 30 * S, 0, 3, vec![]),
    ];
    send(&server, "svc", vec![gauge("g", "1", pts)]).await;
    let j = ok(&server, "/api/v1/stats").await;
    assert_eq!(j["metrics_buffered"], json!(4));
    assert_eq!(j["metric_parts"], json!(0));
    flush(&server).await;
    let j = ok(&server, "/api/v1/stats").await;
    assert_eq!(j["metrics_buffered"], json!(0));
    assert_eq!(j["metric_parts"], json!(1));
    assert_eq!(j["metric_points"], json!(3));
    assert_eq!(j["metric_points_deduplicated"], json!(1));
    assert!(j["metric_bytes"].as_u64().unwrap() > 0);
    server.shutdown().await.unwrap();
}

/// One request with a gauge, a counter and a histogram with exemplars, read
/// through every route from the buffer and from a part: the answers are the
/// same.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_route_answers_from_the_buffer_and_from_a_part() {
    let dir = tempfile::tempdir().unwrap();
    let server = server(dir.path()).await;
    let t = t0();
    let qa = || vec![kv("q", "a")];
    let ex = vec![
        Exemplar {
            time_unix_nano: (t + 9 * S) as u64,
            value: Some(exemplar::Value::AsDouble(0.84)),
            trace_id: vec![0x5b; 16],
            span_id: vec![0xee; 8],
            ..Default::default()
        },
        Exemplar {
            time_unix_nano: (t + 8 * S) as u64,
            value: Some(exemplar::Value::AsInt(7)),
            filtered_attributes: vec![kv("retry", "yes")],
            ..Default::default()
        },
        Exemplar {
            time_unix_nano: (t + 7 * S) as u64,
            ..Default::default()
        },
    ];
    send(
        &server,
        "svc",
        vec![
            gauge(
                "queue.depth",
                "1",
                vec![
                    int_point(t + 10 * S, 0, 1, qa()),
                    int_point(t + 40 * S, 0, 3, qa()),
                    int_point(t + 20 * S, 0, 10, vec![kv("q", "b")]),
                ],
            ),
            sum(
                "requests",
                "1",
                true,
                true,
                vec![
                    int_point(t + 10 * S, t - 5 * S, 4, vec![]),
                    int_point(t + 40 * S, t - 5 * S, 9, vec![]),
                ],
            ),
            histogram(
                "latency",
                "s",
                false,
                vec![hist_point(
                    t + 10 * S,
                    t,
                    &[1.0, 2.0, 4.0],
                    &[0, 2, 2, 0],
                    ex,
                )],
            ),
        ],
    )
    .await;
    let step = 30 * S;
    let query = |name: &str, f: &str, extra: &str| {
        format!(
            "/api/v1/metrics/query?name={name}&from={t}&to={}&step={step}&fn={f}{extra}",
            t + 60 * S
        )
    };
    let reply = |name: &str,
                 kind: &str,
                 unit: &str,
                 f: &str,
                 by: Json,
                 groups: Json,
                 read: u64,
                 more: Json| {
        let mut j = json!({"name": name, "kind": kind, "unit": unit});
        for (k, v) in more.as_object().unwrap() {
            j[k] = v.clone();
        }
        j["fn"] = json!(f);
        j["step"] = json!(step);
        j["from"] = json!(t);
        j["to"] = json!(t + 60 * S);
        j["by"] = by;
        j["groups"] = groups;
        j["points_read"] = json!(read);
        j
    };
    let gauge_group = |series: u64, values: Json| json!([{"key": {}, "series": series, "values": values, "incompatible": []}]);

    let mut ids = Vec::new();
    for flushed in [false, true] {
        if flushed {
            flush(&server).await;
        }
        // The list.
        let j = ok(&server, &format!("/api/v1/metrics?{}", range(t))).await;
        assert_eq!(
            j,
            json!({"metrics": [
                {"name": "latency", "kind": "histogram", "temporality": "delta", "unit": "s", "points": 1, "series_max": 1},
                {"name": "queue.depth", "kind": "gauge", "unit": "1", "points": 3, "series_max": 2},
                {"name": "requests", "kind": "sum", "temporality": "cumulative", "monotonic": true, "unit": "1", "points": 2, "series_max": 1}]})
        );
        let j = ok(&server, &format!("/api/v1/metrics?{}&limit=2", range(t))).await;
        assert_eq!(j["metrics"].as_array().unwrap().len(), 2);
        assert_eq!(j["next"], json!("queue.depth"));
        let j = ok(
            &server,
            &format!("/api/v1/metrics?{}&limit=2&after=queue.depth", range(t)),
        )
        .await;
        assert_eq!(j["metrics"][0]["name"], json!("requests"));
        assert!(j.get("next").is_none());
        // No point in a window the range touches is an empty list.
        let j = ok(
            &server,
            &format!(
                "/api/v1/metrics?from={}&to={}",
                t - 5 * 3600 * S,
                t - 4 * 3600 * S
            ),
        )
        .await;
        assert_eq!(j, json!({"metrics": []}));

        // The series.
        let j = ok(
            &server,
            &format!("/api/v1/metrics/series?name=queue.depth&{}", range(t)),
        )
        .await;
        let list = j["series"].as_array().unwrap();
        assert_eq!(list.len(), 2);
        assert!(list[0]["id"].as_str().unwrap() < list[1]["id"].as_str().unwrap());
        let mut qs: Vec<&str> = list
            .iter()
            .map(|s| s["attributes"]["q"].as_str().unwrap())
            .collect();
        qs.sort();
        assert_eq!(qs, ["a", "b"]);
        for s in list {
            assert_eq!(
                s["resource"],
                json!({"service.name": "svc", "host.name": "h1"})
            );
            assert_eq!(
                s["scope"],
                json!({"name": "meter", "version": "1.0", "attributes": {}})
            );
            assert!(
                s["id"]
                    .as_str()
                    .unwrap()
                    .bytes()
                    .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
            );
        }
        let j = ok(
            &server,
            &format!(
                "/api/v1/metrics/series?name=queue.depth&{}&attr.q=a",
                range(t)
            ),
        )
        .await;
        assert_eq!(j["series"].as_array().unwrap().len(), 1);
        assert_eq!(j["series"][0]["attributes"], json!({"q": "a"}));
        assert!(j.get("next").is_none());
        // Paging by id, upper case accepted.
        let j = ok(
            &server,
            &format!(
                "/api/v1/metrics/series?name=queue.depth&{}&limit=1",
                range(t)
            ),
        )
        .await;
        let first = j["series"][0]["id"].as_str().unwrap().to_owned();
        assert_eq!(j["next"], json!(first));
        let j = ok(
            &server,
            &format!(
                "/api/v1/metrics/series?name=queue.depth&{}&limit=1&after={}",
                range(t),
                first.to_uppercase()
            ),
        )
        .await;
        assert_eq!(j["series"][0]["id"], list[1]["id"]);
        assert!(j.get("next").is_none());

        // The query.
        let j = ok(&server, &query("queue.depth", "last", "")).await;
        assert_eq!(
            j,
            reply(
                "queue.depth",
                "gauge",
                "1",
                "last",
                json!([]),
                gauge_group(2, json!([11, 3])),
                3,
                json!({})
            )
        );
        let j = ok(&server, &query("queue.depth", "count", "&by=q")).await;
        assert_eq!(
            j,
            reply(
                "queue.depth",
                "gauge",
                "1",
                "count",
                json!(["q"]),
                json!([
                    {"key": {"q": "a"}, "series": 1, "values": [1, 1], "incompatible": []},
                    {"key": {"q": "b"}, "series": 1, "values": [1, null], "incompatible": []}]),
                3,
                json!({})
            )
        );
        let mono = json!({"temporality": "cumulative", "monotonic": true});
        let j = ok(&server, &query("requests", "increase", "")).await;
        assert_eq!(
            j,
            reply(
                "requests",
                "sum",
                "1",
                "increase",
                json!([]),
                gauge_group(1, json!([4, 5])),
                2,
                mono.clone()
            )
        );
        let j = ok(&server, &query("requests", "rate", "")).await;
        assert_eq!(
            j,
            reply(
                "requests",
                "sum",
                "1",
                "rate",
                json!([]),
                gauge_group(1, json!([4.0 / 30.0, 5.0 / 30.0])),
                2,
                mono
            )
        );
        let delta = json!({"temporality": "delta"});
        let j = ok(&server, &query("latency", "quantile", "&q=0.5")).await;
        assert_eq!(
            j,
            reply(
                "latency",
                "histogram",
                "s",
                "quantile",
                json!([]),
                gauge_group(1, json!([2, null])),
                1,
                delta.clone()
            )
        );
        let j = ok(&server, &query("latency", "increase", "")).await;
        assert_eq!(
            j,
            reply(
                "latency",
                "histogram",
                "s",
                "increase",
                json!([]),
                gauge_group(1, json!([4, null])),
                1,
                delta
            )
        );
        // A filter that matches nothing leaves no group.
        let j = ok(&server, &query("queue.depth", "last", "&attr.q=zz")).await;
        assert_eq!(j["groups"], json!([]));

        // The exemplars.
        let j = ok(
            &server,
            &format!("/api/v1/metrics/series?name=latency&{}", range(t)),
        )
        .await;
        let id = j["series"][0]["id"].as_str().unwrap().to_owned();
        let j = ok(
            &server,
            &format!("/api/v1/metrics/exemplars?name=latency&{}", range(t)),
        )
        .await;
        let at = |time: i64, rest: Json| {
            let mut e = json!({"series": id, "point_time": t + 10 * S, "time": time});
            for (k, v) in rest.as_object().unwrap() {
                e[k] = v.clone();
            }
            e
        };
        assert_eq!(
            j,
            json!({"exemplars": [
                at(t + 9 * S, json!({"value": 0.84, "trace_id": "5b".repeat(16), "span_id": "ee".repeat(8), "attributes": {}})),
                at(t + 8 * S, json!({"value": 7, "attributes": {"retry": "yes"}})),
                at(t + 7 * S, json!({"attributes": {}}))],
             "truncated": false})
        );
        let j = ok(
            &server,
            &format!(
                "/api/v1/metrics/exemplars?name=latency&{}&limit=2",
                range(t)
            ),
        )
        .await;
        assert_eq!(j["exemplars"].as_array().unwrap().len(), 2);
        assert_eq!(j["truncated"], json!(true));
        // A filter that matches no series is an empty list.
        let j = ok(
            &server,
            &format!(
                "/api/v1/metrics/exemplars?name=latency&{}&attr.q=a",
                range(t)
            ),
        )
        .await;
        assert_eq!(j["exemplars"], json!([]));
        ids.push(id);
    }
    // A flush does not change the id of a series.
    assert_eq!(ids[0], ids[1]);
    server.shutdown().await.unwrap();
}
