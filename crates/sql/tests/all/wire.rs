//! The wire front end, with raw protocol checks against an in-process server (Describe before execution,
//! SSLRequest, cancel request, the recorded statements).

use std::sync::Arc;
use std::time::{Duration, Instant};

use nwdb_sql::wire::{Cfg, serve};
use nwdb_sql::{Limits, Sql};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use crate::support::{GenTable, TestSource};

async fn server() -> std::net::SocketAddr {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    let source = TestSource::product(vec![
        Arc::new(GenTable::endless("slow")),
        Arc::new(GenTable::new("big", 250, 8192, Duration::ZERO)),
    ]);
    let limits = Limits {
        memory_bytes: 64 << 20,
        deadline: Duration::from_secs(30),
        ..Limits::default()
    };
    tokio::spawn(serve(
        l,
        Cfg {
            sql: Sql::new(source, limits),
            max_rows: 1_000_000,
        },
    ));
    addr
}

fn msg(tag: u8, body: &[u8]) -> Vec<u8> {
    let mut v = vec![tag];
    v.extend(((body.len() + 4) as i32).to_be_bytes());
    v.extend(body);
    v
}

async fn read_msg(s: &mut TcpStream) -> (u8, Vec<u8>) {
    let mut h = [0u8; 5];
    s.read_exact(&mut h).await.unwrap();
    let len = i32::from_be_bytes([h[1], h[2], h[3], h[4]]) as usize - 4;
    let mut b = vec![0; len];
    s.read_exact(&mut b).await.unwrap();
    (h[0], b)
}

async fn until_ready(s: &mut TcpStream) -> Vec<(u8, Vec<u8>)> {
    let mut out = vec![];
    loop {
        let m = read_msg(s).await;
        let done = m.0 == b'Z';
        out.push(m);
        if done {
            return out;
        }
    }
}

async fn connect(addr: std::net::SocketAddr) -> (TcpStream, i32, Vec<u8>) {
    let mut s = TcpStream::connect(addr).await.unwrap();
    // SSLRequest first: the answer must be a single 'N'.
    s.write_all(&[0, 0, 0, 8, 0x04, 0xd2, 0x16, 0x2f])
        .await
        .unwrap();
    let mut n = [0u8; 1];
    s.read_exact(&mut n).await.unwrap();
    assert_eq!(n[0], b'N');
    let mut body = 196608i32.to_be_bytes().to_vec();
    body.extend(b"user\0nwdb\0database\0nwdb\0\0");
    let mut m = ((body.len() + 4) as i32).to_be_bytes().to_vec();
    m.extend(body);
    s.write_all(&m).await.unwrap();
    let msgs = until_ready(&mut s).await;
    assert_eq!(msgs[0].0, b'R', "AuthenticationOk first (trust auth)");
    let k = msgs.iter().find(|m| m.0 == b'K').expect("BackendKeyData");
    let pid = i32::from_be_bytes(k.1[0..4].try_into().unwrap());
    let key = k.1[4..].to_vec();
    println!(
        "WIRE startup messages: {:?}; BackendKeyData pid={pid} secret_key_len={}",
        msgs.iter().map(|m| m.0 as char).collect::<String>(),
        key.len()
    );
    (s, pid, key)
}

#[tokio::test(flavor = "multi_thread")]
async fn describe_before_execute() {
    let addr = server().await;
    let (mut s, _, _) = connect(addr).await;
    // Parse (unnamed types), Describe statement, Sync.
    let mut parse = b"s1\0".to_vec();
    parse.extend(
        b"SELECT service_name, kind, start_time FROM spans WHERE kind = $1 AND service_name = $2\0",
    );
    parse.extend(0i16.to_be_bytes());
    let mut d = vec![b'S'];
    d.extend(b"s1\0");
    let mut out = msg(b'P', &parse);
    out.extend(msg(b'D', &d));
    out.extend(msg(b'S', &[]));
    s.write_all(&out).await.unwrap();
    let resp = until_ready(&mut s).await;
    println!(
        "WIRE describe-statement response tags: {:?}",
        resp.iter().map(|m| m.0 as char).collect::<String>()
    );
    let pd = resp
        .iter()
        .find(|m| m.0 == b't')
        .expect("ParameterDescription");
    let n = i16::from_be_bytes(pd.1[0..2].try_into().unwrap());
    let oids: Vec<i32> = (0..n as usize)
        .map(|i| i32::from_be_bytes(pd.1[2 + i * 4..6 + i * 4].try_into().unwrap()))
        .collect();
    println!("WIRE parameter oids inferred before execution: {oids:?} (23=int4 25=text 20=int8)");
    let rd = resp.iter().find(|m| m.0 == b'T').expect("RowDescription");
    let cols = i16::from_be_bytes(rd.1[0..2].try_into().unwrap());
    let mut names = vec![];
    let mut pos = 2;
    for _ in 0..cols {
        let end = pos + rd.1[pos..].iter().position(|b| *b == 0).unwrap();
        names.push(String::from_utf8_lossy(&rd.1[pos..end]).into_owned());
        pos = end + 1 + 18;
    }
    println!("WIRE row description before execution: {cols} columns {names:?}");
    assert_eq!(cols, 3);
    assert_eq!(oids, vec![23, 25]);
}

#[tokio::test(flavor = "multi_thread")]
async fn cancel_request_stops_a_running_statement() {
    let addr = server().await;
    let (mut s, pid, key) = connect(addr).await;
    // slow endless table is not in this server's default Cfg timeout (30 s): cancel must beat it.
    let mut q = b"SELECT count(*) FROM slow\0".to_vec();
    let msgq = msg(b'Q', &q);
    q.clear();
    s.write_all(&msgq).await.unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    // CancelRequest on a NEW connection: length 16 (protocol 3.0), code 80877102, pid, secret key.
    let t = Instant::now();
    let mut c = TcpStream::connect(addr).await.unwrap();
    let mut body = vec![];
    body.extend(80877102i32.to_be_bytes());
    body.extend(pid.to_be_bytes());
    body.extend(&key);
    let mut m = ((body.len() + 4) as i32).to_be_bytes().to_vec();
    m.extend(body);
    c.write_all(&m).await.unwrap();
    let resp = until_ready(&mut s).await;
    let err = resp.iter().find(|m| m.0 == b'E').expect("ErrorResponse");
    println!(
        "WIRE cancel: error after {:?}: {}",
        t.elapsed(),
        String::from_utf8_lossy(&err.1).replace('\0', " | ")
    );
    assert!(t.elapsed() < Duration::from_secs(5));
}

#[derive(serde::Deserialize)]
struct Item {
    client: String,
    proto: String,
    params: Vec<String>,
    sql: String,
}

#[tokio::test(flavor = "multi_thread")]
async fn corpus_over_the_wire() {
    let items: Vec<Item> = serde_json::from_str(include_str!("../corpus.json")).unwrap();
    let addr = server().await;
    let (mut s, _, _) = connect(addr).await;
    let (mut ok, mut rows_total) = (0, 0);
    for (i, it) in items.iter().enumerate() {
        let mut out = vec![];
        if it.proto == "simple" {
            let mut q = it.sql.clone().into_bytes();
            q.push(0);
            out.extend(msg(b'Q', &q));
        } else {
            let mut parse = b"\0".to_vec();
            parse.extend(it.sql.as_bytes());
            parse.push(0);
            parse.extend(0i16.to_be_bytes());
            out.extend(msg(b'P', &parse));
            let mut bind = b"\0\0".to_vec();
            bind.extend(0i16.to_be_bytes());
            bind.extend((it.params.len() as i16).to_be_bytes());
            for p in &it.params {
                bind.extend((p.len() as i32).to_be_bytes());
                bind.extend(p.as_bytes());
            }
            bind.extend(0i16.to_be_bytes());
            out.extend(msg(b'B', &bind));
            out.extend(msg(b'D', b"P\0"));
            out.extend(msg(b'E', &[0, 0, 0, 0, 0]));
            out.extend(msg(b'S', &[]));
        }
        s.write_all(&out).await.unwrap();
        let resp = until_ready(&mut s).await;
        let rows = resp.iter().filter(|m| m.0 == b'D').count();
        let err = resp
            .iter()
            .find(|m| m.0 == b'E')
            .map(|m| String::from_utf8_lossy(&m.1).replace('\0', " | "));
        rows_total += rows;
        if err.is_none() {
            ok += 1;
        }
        println!(
            "WIREC|{i}|{}|{}|{rows} rows|{}",
            it.client,
            if err.is_none() { "ok" } else { "ERROR" },
            err.unwrap_or_default()
                .chars()
                .take(200)
                .collect::<String>()
        );
    }
    assert_eq!(
        ok,
        items.len(),
        "every recorded statement is answered without an error"
    );
    assert!(rows_total > 50);
}
