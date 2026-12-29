//! Credentials, reading the files again, and the TLS handshake.

use nwdb_access::{Access, Io, Listener, Refused, Right, Secret, Settings, TlsFiles, token_of};
use nwdb_testkit::tls::{Certificate, certificate, connect};
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, ServerName};
use std::io::IoSlice;
use std::net::SocketAddr;
use std::panic::{RefUnwindSafe, UnwindSafe};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::TlsConnector;
use tokio_rustls::rustls::crypto::aws_lc_rs;
use tokio_rustls::rustls::{ClientConfig, ProtocolVersion, RootCertStore, version};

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

/// The compiler checks it.
#[test]
fn an_access_may_be_used_in_a_catch_unwind() {
    fn check<T: UnwindSafe + RefUnwindSafe>() {}
    check::<Access>();
}

#[test]
fn each_malformed_file_is_an_error_that_names_the_line_and_no_token() {
    let dir = tempfile::tempdir().unwrap();
    let secret = "s3cr3t-0123456789abcdef0123456789ab";
    // One character more than the longest token.
    let long = format!("{secret}{}", "x".repeat(513 - secret.len()));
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
            "line 4: the token must have",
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

/// [`failure`] on a thread of its own, so that an `open` that hangs fails the
/// test and does not hang it.
fn failure_at_once(settings: Settings) -> String {
    let (done, wait) = std::sync::mpsc::channel();
    std::thread::spawn(move || done.send(failure(&settings)));
    wait.recv_timeout(Duration::from_secs(5))
        .expect("the files are refused at once")
}

#[test]
fn a_directory_a_fifo_and_a_missing_file_are_errors_at_once() {
    let dir = tempfile::tempdir().unwrap();
    let fifo = dir.path().join("fifo");
    let made = std::process::Command::new("mkfifo").arg(&fifo).status();
    assert!(made.unwrap().success());
    for path in [dir.path(), &fifo] {
        let e = failure_at_once(with_file(path));
        assert!(e.ends_with("not a regular file"), "{e}");
    }
    failure_at_once(with_file(&dir.path().join("none")));
}

#[test]
fn a_value_that_is_not_a_regular_file_is_never_printed() {
    let dir = tempfile::tempdir().unwrap();
    let made = certificate(dir.path(), "server");
    let secret = "s3cr3t-0123456789abcdef0123456789ab";
    // A token given where a path belongs, and a directory named like one.
    let named = dir.path().join(secret);
    std::fs::create_dir(&named).unwrap();
    for value in [Path::new(secret), &named] {
        let mut cert = tls_settings(&made);
        cert.tls.as_mut().unwrap().cert = value.to_owned();
        let mut key = tls_settings(&made);
        key.tls.as_mut().unwrap().key = value.to_owned();
        let cases = [
            (
                with_file(value),
                "the credentials file given by --auth-file (NWDB_AUTH_FILE)",
            ),
            (cert, "the certificate given by --tls-cert (NWDB_TLS_CERT)"),
            (key, "the key given by --tls-key (NWDB_TLS_KEY)"),
        ];
        for (settings, origin) in cases {
            let e = failure(&settings);
            assert!(e.starts_with(&format!("{origin} cannot be read: ")), "{e}");
            assert!(!e.contains(&secret[..8]), "{e}");
        }
    }
}

#[test]
fn the_boundaries_of_the_file() {
    let dir = tempfile::tempdir().unwrap();
    let read = |content: String| open(&with_file(&file(dir.path(), content)));
    // Exactly 32 characters, a `#` inside, and no newline at the end.
    let shortest = "0123456789abcdef#123456789abcdef";
    assert_eq!(shortest.len(), 32);
    let access = read(format!("a read {shortest}")).unwrap();
    assert_eq!(passes(&access, shortest), Ok(()));
    let many = |n: usize| -> String { (0..n).map(|i| format!("n read {ONE}{i:04}\n")).collect() };
    let access = read(many(1000)).unwrap();
    assert_eq!(passes(&access, &format!("{ONE}0999")), Ok(()));
    let e = read(many(1001)).err().unwrap();
    assert!(e.ends_with("line 1001: more than 1,000 credentials"), "{e}");
    let e = read(format!("\u{feff}a read {ONE}\n")).err().unwrap();
    assert!(
        e.ends_with("line 1: begins with a byte order mark; save the file without one"),
        "{e}"
    );
}

#[test]
fn a_long_name_is_counted_and_not_shown() {
    let dir = tempfile::tempdir().unwrap();
    let describe = |content: String| {
        open(&with_file(&file(dir.path(), content)))
            .unwrap()
            .describe()
    };
    let (shown, hidden) = ("s".repeat(31), "h".repeat(32));
    assert_eq!(
        describe(format!(
            "collector read {ONE}0\n{hidden} read {ONE}1\n{shown} read {ONE}2\n"
        )),
        format!("authentication on (3 credentials: collector, {shown} and 1 more), TLS off")
    );
    // Two credentials that share a name are two.
    assert_eq!(
        describe(format!(
            "collector read {ONE}0\n{hidden} read {ONE}1\n{hidden} read {ONE}2\n"
        )),
        "authentication on (3 credentials: collector and 2 more), TLS off"
    );
    assert_eq!(
        describe(format!("{hidden} read {ONE}\n")),
        "authentication on (1 credential), TLS off"
    );
}

#[test]
fn a_removed_token_stops_although_the_key_cannot_be_read() {
    let dir = tempfile::tempdir().unwrap();
    let made = certificate(dir.path(), "server");
    let path = file(dir.path(), format!("a read {ONE}\nb read {TWO}\n"));
    let mut settings = tls_settings(&made);
    settings.auth_file = Some(path);
    let access = open(&settings).unwrap();
    std::fs::remove_file(&made.key).unwrap();
    std::fs::create_dir(&made.key).unwrap();
    file(dir.path(), format!("b read {TWO}\n"));
    access.reload();
    assert_eq!(passes(&access, ONE), Err(Refused::Unknown));
    assert_eq!(passes(&access, TWO), Ok(()));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_new_certificate_is_served_although_the_credentials_are_broken() {
    let dir = tempfile::tempdir().unwrap();
    let served = certificate(dir.path(), "served");
    let next = certificate(dir.path(), "next");
    let mut settings = tls_settings(&served);
    settings.auth_file = Some(file(dir.path(), format!("a read {ONE}\n")));
    let access = open(&settings).unwrap();
    file(dir.path(), "a read short\n");
    std::fs::copy(&next.cert, &served.cert).unwrap();
    std::fs::copy(&next.key, &served.key).unwrap();
    access.reload();
    assert!(talk(&access, Listener::Api, &next.cert, &[]).await.1);
    assert_eq!(passes(&access, ONE), Ok(()));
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
    let finished = AtomicU64::new(0);
    let checking = std::sync::Barrier::new(3);
    let (took, between) = std::thread::scope(|s| {
        for _ in 0..2 {
            s.spawn(|| {
                checking.wait();
                while !done.load(Ordering::Relaxed) {
                    assert_eq!(passes(&access, ONE), Ok(()));
                    finished.fetch_add(1, Ordering::Relaxed);
                }
            });
        }
        checking.wait();
        let start = Instant::now();
        let reload = s.spawn(|| access.reload());
        // Both looks fall into the second that the reload waits.
        let [before, after] = [300, 400].map(|ms| {
            std::thread::sleep(Duration::from_millis(ms));
            finished.load(Ordering::Relaxed)
        });
        reload.join().unwrap();
        done.store(true, Ordering::Relaxed);
        (start.elapsed(), after - before)
    });
    assert!(took >= Duration::from_secs(1));
    // If the reload held the credentials while it waits, no check would finish
    // between the two looks.
    assert!(between >= 100, "{between}");
    assert_eq!(passes(&access, TWO), Ok(()));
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
        // Well before the 10 s after which it would end without the stop.
        assert!(start.elapsed() < Duration::from_secs(5));
        // A stop is not a failed handshake.
        assert_eq!(access.handshakes_failed(), i);
    }
}

#[tokio::test]
async fn a_client_that_offers_only_tls_1_2_is_accepted() {
    let dir = tempfile::tempdir().unwrap();
    let made = certificate(dir.path(), "server");
    let access = open(&tls_settings(&made)).unwrap();
    let mut roots = RootCertStore::empty();
    let cert = CertificateDer::from_pem_file(&made.cert).unwrap();
    roots.add(cert).unwrap();
    let config = ClientConfig::builder_with_provider(Arc::new(aws_lc_rs::default_provider()))
        .with_protocol_versions(&[&version::TLS12])
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let (client, sock) = pair().await;
    let name = ServerName::try_from("localhost").unwrap();
    let (server, client) = tokio::join!(
        access.accept(sock, Listener::Api, std::future::pending()),
        TlsConnector::from(Arc::new(config)).connect(name, client),
    );
    assert!(server.is_ok());
    let spoken = client.unwrap().get_ref().1.protocol_version();
    assert_eq!(spoken, Some(ProtocolVersion::TLSv1_2));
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
    let tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = tcp.local_addr().unwrap();
    let server = async {
        let (sock, _) = tcp.accept().await.unwrap();
        access
            .accept(sock, Listener::Api, std::future::pending())
            .await
    };
    let (server, client) = tokio::join!(server, connect(addr, &made.cert, &[]));
    assert!(server.is_ok());
    let client = client.unwrap();
    assert_eq!(client.get_ref().1.peer_certificates().unwrap().len(), 2);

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

#[tokio::test]
async fn a_vectored_write_arrives_whole_with_and_without_tls() {
    let dir = tempfile::tempdir().unwrap();
    let made = certificate(dir.path(), "server");
    let (head, body) = (vec![b'h'; 100], vec![b'b'; 1 << 20]);
    let want = [&head[..], &body].concat();
    let send = async |mut io: Io| {
        assert!(io.is_write_vectored());
        let mut slices = [IoSlice::new(&head), IoSlice::new(&body)];
        let mut left = &mut slices[..];
        // The first call takes a part of the second slice too.
        let mut more_than = head.len();
        while !left.is_empty() {
            let n = io.write_vectored(left).await.unwrap();
            assert!(n > std::mem::take(&mut more_than), "{n}");
            IoSlice::advance_slices(&mut left, n);
        }
        io.shutdown().await.unwrap();
    };
    for settings in [Settings::default(), tls_settings(&made)] {
        let access = open(&settings).unwrap();
        let tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = tcp.local_addr().unwrap();
        let server = async {
            let (sock, _) = tcp.accept().await.unwrap();
            let io = access.accept(sock, Listener::Sql, std::future::pending());
            send(io.await.unwrap()).await;
        };
        let client = async {
            let mut got = Vec::new();
            if access.tls() {
                let mut tls = connect(addr, &made.cert, &[]).await.unwrap();
                tls.read_to_end(&mut got).await.unwrap();
            } else {
                let mut sock = TcpStream::connect(addr).await.unwrap();
                sock.read_to_end(&mut got).await.unwrap();
            }
            got
        };
        let ((), got) = tokio::join!(server, client);
        assert!(got == want, "{} bytes, tls {}", got.len(), access.tls());
    }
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
