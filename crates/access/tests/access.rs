//! Credentials, reading the files again, and the TLS handshake.

use nwdb_access::{Access, Listener, Refused, Right, Secret, Settings, TlsFiles, token_of};
use nwdb_testkit::tls::{Certificate, certificate, connect};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const ONE: &str = "one-0123456789abcdef0123456789abcdef";
const TWO: &str = "two-0123456789abcdef0123456789abcdef";
const LISTENERS: [Listener; 3] = [Listener::Otlp, Listener::Api, Listener::Sql];

fn peer() -> SocketAddr {
    "10.0.0.7:5123".parse().unwrap()
}

fn file(dir: &Path, content: impl AsRef<[u8]>) -> PathBuf {
    let path = dir.join("auth");
    std::fs::write(&path, content).unwrap();
    path
}

fn with_file(path: &Path) -> Settings {
    Settings {
        auth_file: Some(path.to_owned()),
        ..Settings::default()
    }
}

fn open(settings: &Settings) -> Result<Arc<Access>, String> {
    Access::open(settings)
}

fn failure(settings: &Settings) -> String {
    match open(settings) {
        Ok(_) => panic!("the settings were accepted"),
        Err(e) => e,
    }
}

fn passes(access: &Access, token: &str) -> Result<(), Refused> {
    access
        .check(Some(token.as_bytes()), Right::Read, Listener::Api, peer())
        .map(drop)
}

#[test]
fn each_malformed_file_is_an_error_that_names_the_line_and_no_token() {
    let dir = tempfile::tempdir().unwrap();
    let secret = "s3cr3t-0123456789abcdef0123456789ab";
    let long = format!("{secret}{}", "x".repeat(512));
    let many: String = (0..1001)
        .map(|i| format!("n read {secret}{i:04}\n"))
        .collect();
    let big = format!("a read {secret}\n#{}\n", "x".repeat(1 << 20));
    let first = format!("# a comment\n\na ingest {secret}\n");
    let cases: Vec<(Vec<u8>, &str)> = vec![
        (format!("{first}{secret} read\n").into(), "line 4: expected"),
        (
            format!("{first}b read {secret} more\n").into(),
            "line 4: expected",
        ),
        (
            format!("{first}b write {secret}x\n").into(),
            "line 4: the rights",
        ),
        (
            format!("{first}b read, {secret}x\n").into(),
            "line 4: the rights",
        ),
        (
            format!("{first}b/c read {secret}x\n").into(),
            "line 4: the name",
        ),
        (
            format!("{first}{} read {secret}x\n", "n".repeat(65)).into(),
            "line 4: the name",
        ),
        (
            format!("{first}b read {}\n", &secret[..31]).into(),
            "line 4: the token",
        ),
        (
            format!("{first}b read {long}\n").into(),
            "line 4: the token",
        ),
        (
            format!("{first}b read {secret}\u{e9}\n").into(),
            "line 4: the token",
        ),
        (
            format!("{first}b read {secret}\u{7f}\n").into(),
            "line 4: the token",
        ),
        (
            format!("{first}b read {secret}\n").into(),
            "line 4: the token is already",
        ),
        (many.into(), "line 1001: more than 1,000"),
        (b"".to_vec(), "no credential"),
        (b"# only\n  # comments\n\n \t\n".to_vec(), "no credential"),
        (
            [first.as_bytes(), b"b read \xff\n"].concat(),
            "line 4: not UTF-8",
        ),
        (big.into(), "larger than 1 MiB"),
        // One line of 1 MiB.
        (vec![b'x'; 1 << 20], "line 1: expected"),
    ];
    for (content, want) in cases {
        let path = file(dir.path(), &content);
        let e = failure(&with_file(&path));
        assert!(e.starts_with("credentials file "), "{e}");
        assert!(e.contains(path.to_str().unwrap()), "{e}");
        assert!(e.contains(want), "{want}: {e}");
        assert!(!e.contains(&secret[..8]), "{e}");
    }
}

#[test]
fn a_file_with_crlf_tabs_comments_and_the_longest_values_is_read() {
    let dir = tempfile::tempdir().unwrap();
    let longest = "t".repeat(512);
    let path = file(
        dir.path(),
        format!(
            "  # comment\r\n\r\n\tcollector\tingest\t{ONE}\r\n{}  read,ingest  {longest}\r\n",
            "n".repeat(64)
        ),
    );
    let access = open(&with_file(&path)).unwrap();
    assert_eq!(passes(&access, ONE), Err(Refused::NoRight));
    assert_eq!(passes(&access, &longest), Ok(()));
    // A link to a regular file is how secrets are mounted.
    let link = dir.path().join("link");
    std::os::unix::fs::symlink(&path, &link).unwrap();
    assert_eq!(passes(&open(&with_file(&link)).unwrap(), &longest), Ok(()));
}

#[test]
fn a_directory_a_fifo_and_a_missing_file_are_errors_at_once() {
    let dir = tempfile::tempdir().unwrap();
    let fifo = dir.path().join("fifo");
    let made = std::process::Command::new("mkfifo").arg(&fifo).status();
    assert!(made.unwrap().success());
    let start = Instant::now();
    for path in [dir.path(), &fifo] {
        let e = failure(&with_file(path));
        assert!(e.ends_with("not a regular file"), "{e}");
    }
    failure(&with_file(&dir.path().join("none")));
    assert!(start.elapsed() < Duration::from_secs(5));
}

#[test]
fn a_token_in_the_environment_has_both_rights() {
    let settings = |token: &str| Settings {
        token: Some(Secret::new(token.to_owned())),
        ..Settings::default()
    };
    let access = open(&settings(ONE)).unwrap();
    for right in [Right::Ingest, Right::Read] {
        assert!(
            access
                .check(Some(ONE.as_bytes()), right, Listener::Sql, peer())
                .is_ok()
        );
    }
    assert_eq!(
        access.describe(),
        "authentication on (1 credential: NWDB_TOKEN), TLS off"
    );
    for short in ["short-token", "has a space 0123456789abcdef0123456789"] {
        let e = failure(&settings(short));
        assert!(e.starts_with("NWDB_TOKEN: "), "{e}");
        assert!(!e.contains(short), "{e}");
    }
    let dir = tempfile::tempdir().unwrap();
    let mut both = settings(ONE);
    both.auth_file = Some(file(dir.path(), format!("a read {TWO}\n")));
    assert!(failure(&both).contains("not both"));
}

#[test]
fn debug_text_does_not_hold_the_token() {
    let settings = Settings {
        token: Some(Secret::new(ONE.to_owned())),
        ..Settings::default()
    };
    let text = format!("{settings:?} {settings:#?}");
    assert!(
        text.contains("Secret(..)") && !text.contains(&ONE[..8]),
        "{text}"
    );
}

#[test]
fn a_refusal_has_its_reason_and_counts_for_its_listener_only() {
    let dir = tempfile::tempdir().unwrap();
    let path = file(dir.path(), format!("in ingest {ONE}\nout read {TWO}\n"));
    let access = open(&with_file(&path)).unwrap();
    assert!(access.required() && !access.tls());
    assert_eq!(
        access.describe(),
        "authentication on (2 credentials: in, out), TLS off"
    );
    let check = |token: Option<&str>, right, listener| {
        access
            .check(token.map(str::as_bytes), right, listener, peer())
            .map(drop)
    };
    let counts = || LISTENERS.map(|l| access.refused(l));
    assert_eq!(check(Some(ONE), Right::Ingest, Listener::Otlp), Ok(()));
    assert_eq!(check(Some(TWO), Right::Read, Listener::Api), Ok(()));
    assert_eq!(counts(), [0, 0, 0]);
    let longer = format!("{ONE}x");
    let huge = "x".repeat(513);
    let wrong = "no-0123456789abcdef0123456789abcdefg";
    for token in [
        Some(wrong),
        None,
        Some(&ONE[..35]),
        Some(&longer),
        Some(&huge),
    ] {
        assert_eq!(
            check(token, Right::Ingest, Listener::Api),
            Err(Refused::Unknown)
        );
    }
    assert_eq!(counts(), [0, 5, 0]);
    assert_eq!(
        check(Some(TWO), Right::Ingest, Listener::Otlp),
        Err(Refused::NoRight)
    );
    assert_eq!(
        check(Some(ONE), Right::Read, Listener::Sql),
        Err(Refused::NoRight)
    );
    assert_eq!(counts(), [1, 5, 1]);
}

#[test]
fn without_credentials_everybody_passes() {
    for access in [Access::open_to_all(), open(&Settings::default()).unwrap()] {
        assert!(!access.required() && !access.tls());
        assert_eq!(access.describe(), "authentication off, TLS off");
        let pass = access
            .check(None, Right::Ingest, Listener::Otlp, peer())
            .ok()
            .unwrap();
        assert_eq!(access.check_again(&pass, Listener::Otlp, peer()), Ok(()));
        assert_eq!(access.refused(Listener::Otlp), 0);
    }
}

#[test]
fn above_ten_credentials_only_the_number_is_said() {
    let dir = tempfile::tempdir().unwrap();
    let content: String = (0..11).map(|i| format!("n{i} read {ONE}{i}\n")).collect();
    let access = open(&with_file(&file(dir.path(), content))).unwrap();
    assert_eq!(
        access.describe(),
        "authentication on (11 credentials), TLS off"
    );
}

#[test]
fn a_removed_token_stops_and_the_other_one_of_its_name_goes_on() {
    let dir = tempfile::tempdir().unwrap();
    let path = file(dir.path(), format!("c read {ONE}\nc read {TWO}\n"));
    let access = open(&with_file(&path)).unwrap();
    let pass = |token: &str| {
        access
            .check(Some(token.as_bytes()), Right::Read, Listener::Sql, peer())
            .ok()
            .unwrap()
    };
    let (old, new) = (pass(ONE), pass(TWO));
    file(dir.path(), format!("c read {TWO}\n"));
    access.reload();
    assert_eq!(passes(&access, ONE), Err(Refused::Unknown));
    assert_eq!(passes(&access, TWO), Ok(()));
    let again = |pass| access.check_again(pass, Listener::Sql, peer());
    assert_eq!(again(&old), Err(Refused::Unknown));
    assert_eq!(again(&new), Ok(()));
    assert_eq!(access.refused(Listener::Sql), 1);
    // A right that is taken away is seen by a pass too.
    file(dir.path(), format!("c ingest {TWO}\n"));
    access.reload();
    assert_eq!(again(&new), Err(Refused::NoRight));
}

#[test]
fn a_file_that_cannot_be_used_leaves_the_old_set() {
    let dir = tempfile::tempdir().unwrap();
    let path = file(dir.path(), format!("a read {ONE}\n"));
    let access = open(&with_file(&path)).unwrap();
    for content in ["a read short\n", "", "# nothing\n"] {
        file(dir.path(), content);
        access.reload();
        access.reload();
        assert_eq!(passes(&access, ONE), Ok(()), "{content:?}");
    }
    std::fs::remove_file(&path).unwrap();
    access.reload();
    assert_eq!(passes(&access, ONE), Ok(()));
    std::fs::create_dir(&path).unwrap();
    access.reload();
    assert_eq!(passes(&access, ONE), Ok(()));
    std::fs::remove_dir(&path).unwrap();
    file(dir.path(), format!("a read {TWO}\n"));
    access.reload();
    assert_eq!(passes(&access, TWO), Ok(()));
    assert_eq!(passes(&access, ONE), Err(Refused::Unknown));
}

#[test]
fn checks_go_on_during_a_reload() {
    let dir = tempfile::tempdir().unwrap();
    let path = file(dir.path(), format!("a read {ONE}\n"));
    let access = open(&with_file(&path)).unwrap();
    file(dir.path(), format!("a read {ONE}\nb read {TWO}\n"));
    let done = AtomicBool::new(false);
    std::thread::scope(|s| {
        for _ in 0..2 {
            s.spawn(|| {
                while !done.load(Ordering::Relaxed) {
                    assert_eq!(passes(&access, ONE), Ok(()));
                }
            });
        }
        access.reload();
        done.store(true, Ordering::Relaxed);
    });
    assert_eq!(passes(&access, TWO), Ok(()));
}

#[test]
fn an_access_can_be_dropped_while_its_thread_sleeps() {
    let dir = tempfile::tempdir().unwrap();
    let path = file(dir.path(), format!("a read {ONE}\n"));
    let access = open(&with_file(&path)).unwrap();
    let weak = Arc::downgrade(&access);
    drop(access);
    // The thread holds no strong reference while it sleeps.
    assert_eq!(weak.strong_count(), 0);
}

fn tls_settings(made: &Certificate) -> Settings {
    Settings {
        tls: Some(TlsFiles {
            cert: made.cert.clone(),
            key: made.key.clone(),
        }),
        ..Settings::default()
    }
}

/// Connects a client and runs `accept` for it: whether the server took it, and
/// whether the client could talk to it.
async fn talk(access: &Access, listener: Listener, cert: &Path, alpn: &[&[u8]]) -> (bool, bool) {
    let tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = tcp.local_addr().unwrap();
    let server = async {
        let (sock, _) = tcp.accept().await.unwrap();
        let Ok(mut io) = access.accept(sock, listener, std::future::pending()).await else {
            return false;
        };
        let mut byte = [0];
        io.read_exact(&mut byte).await.unwrap();
        io.write_all(&byte).await.unwrap();
        io.flush().await.unwrap();
        true
    };
    let client = async {
        let mut tls = connect(addr, cert, alpn).await?;
        tls.write_all(b"x").await?;
        tls.flush().await?;
        let mut byte = [0];
        tls.read_exact(&mut byte).await?;
        Ok::<_, std::io::Error>(byte == *b"x")
    };
    let (server, client) = tokio::join!(server, client);
    (server, client.unwrap_or(false))
}

#[tokio::test]
async fn each_listener_takes_its_own_protocol() {
    let dir = tempfile::tempdir().unwrap();
    let made = certificate(dir.path(), "server");
    let access = open(&tls_settings(&made)).unwrap();
    assert!(access.tls() && !access.required());
    assert_eq!(access.describe(), "authentication off, TLS on");
    const H2: &[&[u8]] = &[b"h2"];
    const H1: &[&[u8]] = &[b"http/1.1"];
    const OTHER: &[&[u8]] = &[b"smtp"];
    let cases = [
        (Listener::Otlp, H2, true),
        (Listener::Otlp, &[], false),
        (Listener::Otlp, OTHER, false),
        (Listener::Otlp, H1, false),
        (Listener::Api, H1, true),
        (Listener::Api, &[], true),
        (Listener::Api, OTHER, false),
        (Listener::Sql, &[], true),
        (Listener::Sql, OTHER, true),
    ];
    let mut failed = 0;
    for (listener, alpn, accepted) in cases {
        let (server, client) = talk(&access, listener, &made.cert, alpn).await;
        assert_eq!(server, accepted, "{listener:?} {alpn:?}");
        assert_eq!(client, accepted, "{listener:?} {alpn:?}");
        failed += u64::from(!accepted);
        assert_eq!(access.handshakes_failed(), failed);
    }
}

async fn pair() -> (TcpStream, TcpStream) {
    let tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = TcpStream::connect(tcp.local_addr().unwrap()).await.unwrap();
    (client, tcp.accept().await.unwrap().0)
}

#[tokio::test]
async fn plain_bytes_fail_and_a_silent_client_ends_with_the_stop() {
    let dir = tempfile::tempdir().unwrap();
    let access = open(&tls_settings(&certificate(dir.path(), "server"))).unwrap();
    for (i, listener) in (1..).zip(LISTENERS) {
        let (mut client, sock) = pair().await;
        client.write_all(b"GET / HTTP/1.1\r\n\r\n").await.unwrap();
        let done = access.accept(sock, listener, std::future::pending()).await;
        assert!(done.is_err());
        assert_eq!(access.handshakes_failed(), i);

        let (_client, sock) = pair().await;
        let stop = tokio::time::sleep(Duration::from_millis(100));
        let start = Instant::now();
        assert!(access.accept(sock, listener, stop).await.is_err());
        assert!(start.elapsed() < Duration::from_secs(1));
        // A stop is not a failed handshake.
        assert_eq!(access.handshakes_failed(), i);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_new_certificate_is_used_and_a_wrong_pair_is_not() {
    let dir = tempfile::tempdir().unwrap();
    let served = certificate(dir.path(), "served");
    let next = certificate(dir.path(), "next");
    let other = certificate(dir.path(), "other");
    let old_cert = dir.path().join("old.crt");
    std::fs::copy(&served.cert, &old_cert).unwrap();
    let access = open(&tls_settings(&served)).unwrap();
    let works = async |cert: &Path| talk(&access, Listener::Api, cert, &[]).await.1;
    assert!(works(&old_cert).await && !works(&next.cert).await);

    // The key of another certificate: refused at start, ignored at reload.
    let wrong = tls_settings(&Certificate {
        cert: served.cert.clone(),
        key: other.key.clone(),
    });
    let e = failure(&wrong);
    assert!(e.starts_with("key "), "{e}");
    std::fs::copy(&other.key, &served.key).unwrap();
    access.reload();
    assert!(works(&old_cert).await);

    std::fs::copy(&next.cert, &served.cert).unwrap();
    std::fs::copy(&next.key, &served.key).unwrap();
    access.reload();
    assert!(works(&next.cert).await && !works(&old_cert).await);
}

#[tokio::test]
async fn a_chain_is_served_and_a_file_without_a_certificate_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let made = certificate(dir.path(), "server");
    let more = certificate(dir.path(), "more");
    let chain = [&made.cert, &more.cert].map(|p| std::fs::read_to_string(p).unwrap());
    std::fs::write(&made.cert, chain.concat()).unwrap();
    let access = open(&tls_settings(&made)).unwrap();
    assert!(talk(&access, Listener::Api, &made.cert, &[]).await.1);

    let key = std::fs::read_to_string(&made.key).unwrap();
    let body = key.lines().nth(1).unwrap().to_owned();
    for content in [
        String::new(),
        key.clone(),
        "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n".into(),
        "-----BEGIN CERTIFICATE-----\nnot base64 !\n".into(),
    ] {
        std::fs::write(&more.cert, content).unwrap();
        let mut settings = tls_settings(&made);
        settings.tls.as_mut().unwrap().cert = more.cert.clone();
        let e = failure(&settings);
        assert!(e.starts_with("certificate "), "{e}");
        assert!(!e.contains(&body), "{e}");
    }
    let mut settings = tls_settings(&made);
    settings.tls.as_mut().unwrap().key = made.cert.clone();
    let e = failure(&settings);
    assert!(e.starts_with("key "), "{e}");
}

#[test]
fn the_token_of_a_header() {
    let get = |header: &str, basic| token_of(header.as_bytes(), basic);
    let some = |s: &str| Some(s.as_bytes().to_vec());
    for header in ["Bearer abc", "bearer abc", "BEARER   abc"] {
        assert_eq!(get(header, false), some("abc"), "{header}");
    }
    // ":a:b", "user:abc", ":abcd"
    assert_eq!(get("Basic OmE6Yg==", true), some("a:b"));
    assert_eq!(get("basic dXNlcjphYmM=", true), some("abc"));
    assert_eq!(get("Basic OmFiY2Q=", true), some("abcd"));
    assert_eq!(get("Basic OmE6Yg==", false), None);
    for header in [
        "",
        "Bearer",
        "Bearer ",
        "Bearerabc",
        "Bearer a b",
        "Token abc",
        "Basic",
        "Basic !!!!",
        "Basic OmE6Yg",
        "Basic O===",
        // "abc", without a colon, and ":" with an empty token.
        "Basic YWJj",
        "Basic Og==",
    ] {
        assert_eq!(get(header, true), None, "{header:?}");
    }
}
