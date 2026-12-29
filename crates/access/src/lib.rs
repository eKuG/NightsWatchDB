//! Who may talk to the server: bearer tokens with rights, TLS for the three
//! listeners, and reading their files again while the server runs.
//!
//! [`Access`] is the one object the listeners share. [`Access::accept`] gives a
//! listener its socket, encrypted or not, and [`Access::check`] says whether a
//! token may do something. Nothing here prints a token: only SHA-256 hashes of
//! them are kept, and no message quotes a line of the credentials file.

mod tls;
mod tokens;

pub use tls::Io;
pub use tokens::token_of;

use std::fmt;
use std::fs::File;
use std::future::Future;
use std::io::{self, Read};
use std::net::SocketAddr;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock, RwLockReadGuard};
use std::time::{Duration, Instant};
use tokio::net::TcpStream;

/// How often the thread reads the files again.
const RELOAD_EVERY: Duration = Duration::from_secs(30);
/// How long [`Access::reload`] waits before it reads a changed file again.
const SETTLE: Duration = Duration::from_secs(1);
/// The most bytes read of a credentials, certificate or key file.
const MAX_FILE: usize = 1 << 20;
/// At most one line about refused requests in this time.
const SAY_EVERY: Duration = Duration::from_secs(60);

/// Text that must never be printed. `Debug` writes `Secret(..)`. No `Display`.
#[derive(Clone, PartialEq, Eq)]
pub struct Secret(String);

impl Secret {
    /// Wraps `text`.
    pub fn new(text: String) -> Self {
        Self(text)
    }

    /// The text itself.
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Secret(..)")
    }
}

/// What protects the listeners. The default is nothing.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Settings {
    /// The credentials file.
    pub auth_file: Option<PathBuf>,
    /// One token with both rights, given without a file.
    pub token: Option<Secret>,
    /// The certificate and key; `None` is plain TCP.
    pub tls: Option<TlsFiles>,
}

/// The two files TLS needs, both PEM.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TlsFiles {
    /// The certificate, with its chain.
    pub cert: PathBuf,
    /// Its private key.
    pub key: PathBuf,
}

/// Which listener a connection came to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Listener {
    /// The OTLP gRPC door.
    Otlp,
    /// The HTTP API.
    Api,
    /// The SQL endpoint.
    Sql,
}

impl Listener {
    fn name(self) -> &'static str {
        match self {
            Listener::Otlp => "OTLP listener",
            Listener::Api => "API listener",
            Listener::Sql => "SQL listener",
        }
    }
}

/// What a token may do.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Right {
    /// Send data.
    Ingest,
    /// Read data.
    Read,
}

/// Why a check did not pass.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refused {
    /// No token, or not one of ours.
    Unknown,
    /// A valid token without the right.
    NoRight,
}

/// Proof of a passed check: the hash of the token and the right. No `Debug`.
#[derive(Clone)]
pub struct Pass {
    hash: tokens::Hash,
    right: Right,
}

/// The files of the settings, in this order: credentials, certificate, key.
/// `None` is a file that is not configured.
type Reading = [Option<Result<Vec<u8>, String>>; 3];

/// What a set of files says, ready to use.
struct Current {
    credentials: tokens::Credentials,
    tls: Option<tls::Configs>,
    /// SHA-256 of each file in use.
    hashes: [Option<tokens::Hash>; 3],
}

/// Refusals not yet written about.
#[derive(Default)]
struct Said {
    at: Option<Instant>,
    count: u64,
}

impl Said {
    /// Counts one refusal and returns the line to print, if one is due.
    fn refusal(&mut self, listener: Listener, peer: SocketAddr, now: Instant) -> Option<String> {
        self.count += 1;
        if self.at.is_some_and(|at| now.duration_since(at) < SAY_EVERY) {
            return None;
        }
        self.at = Some(now);
        Some(format!(
            "nightswatchdb: refused {} requests without a valid credential since the last such \
             line; the last was on the {} from {peer}",
            std::mem::take(&mut self.count),
            listener.name()
        ))
    }
}

/// The credentials and TLS of a running server.
pub struct Access {
    settings: Settings,
    current: RwLock<Current>,
    refused: [AtomicU64; 3],
    handshakes_failed: AtomicU64,
    said: Mutex<Said>,
    /// The problem of the last reload, so that it is printed once. Held for
    /// the whole of a reload, so that two do not run at once.
    problem: Mutex<Option<String>>,
}

impl Access {
    fn with(settings: Settings, current: Current) -> Self {
        Self {
            settings,
            current: RwLock::new(current),
            refused: Default::default(),
            handshakes_failed: AtomicU64::new(0),
            said: Mutex::default(),
            problem: Mutex::default(),
        }
    }

    /// No credentials and no TLS: everybody is served, as before.
    pub fn open_to_all() -> Arc<Access> {
        Arc::new(Self::with(
            Settings::default(),
            Current {
                credentials: Default::default(),
                tls: None,
                hashes: [None; 3],
            },
        ))
    }

    /// Reads the files, checks them and starts the thread that reads them again.
    pub fn open(settings: &Settings) -> Result<Arc<Access>, String> {
        if settings.auth_file.is_some() && settings.token.is_some() {
            return Err("give the credentials either as a file or as NWDB_TOKEN, not both".into());
        }
        let current = load(settings, &read_files(settings))?;
        let paths = [
            (
                "credentials file",
                settings.auth_file.as_deref(),
                "credentials",
            ),
            ("key", settings.tls.as_ref().map(|t| t.key.as_path()), "key"),
        ];
        for (what, path, noun) in paths {
            let Some(path) = path else { continue };
            if std::fs::metadata(path).is_ok_and(|m| m.permissions().mode() & 0o007 != 0) {
                eprintln!(
                    "nightswatchdb: {what} {} can be read by other users of this machine; \
                     remove their access to keep the {noun} private",
                    path.display()
                );
            }
        }
        let access = Arc::new(Self::with(settings.clone(), current));
        if settings.auth_file.is_some() || settings.tls.is_some() {
            let weak = Arc::downgrade(&access);
            std::thread::Builder::new()
                .name("nwdb-access".into())
                .spawn(move || {
                    loop {
                        std::thread::sleep(RELOAD_EVERY);
                        let Some(access) = weak.upgrade() else { break };
                        access.reload();
                    }
                })
                .map_err(|e| format!("cannot start the thread that reads the files again: {e}"))?;
        }
        Ok(access)
    }

    fn current(&self) -> RwLockReadGuard<'_, Current> {
        self.current.read().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether a token is needed.
    pub fn required(&self) -> bool {
        self.settings.auth_file.is_some() || self.settings.token.is_some()
    }

    /// Whether the listeners speak TLS.
    pub fn tls(&self) -> bool {
        self.settings.tls.is_some()
    }

    /// One line for the start-up output: how many credentials, their names if
    /// there are at most 10, and whether TLS is on.
    pub fn describe(&self) -> String {
        let tls = if self.tls() { "on" } else { "off" };
        if !self.required() {
            return format!("authentication off, TLS {tls}");
        }
        let current = self.current();
        let count = current.credentials.len();
        let mut list = format!("{count} credential{}", if count == 1 { "" } else { "s" });
        if count <= 10 {
            list = format!("{list}: {}", current.credentials.names().join(", "));
        }
        format!("authentication on ({list}), TLS {tls}")
    }

    /// Checks a token and counts a refusal. Always `Ok` when none is needed.
    pub fn check(
        &self,
        token: Option<&[u8]>,
        right: Right,
        listener: Listener,
        peer: SocketAddr,
    ) -> Result<Pass, Refused> {
        if !self.required() {
            let hash = Default::default();
            return Ok(Pass { hash, right });
        }
        let found = match token.filter(|t| t.len() <= tokens::MAX_TOKEN) {
            Some(token) => {
                let hash = tokens::hash(token);
                let found = self.current().credentials.find(&hash, right);
                found.map(|()| Pass { hash, right })
            }
            None => Err(Refused::Unknown),
        };
        found.inspect_err(|_| self.count(listener, peer))
    }

    /// Checks a pass against the credentials of now. Counts like `check`.
    pub fn check_again(
        &self,
        pass: &Pass,
        listener: Listener,
        peer: SocketAddr,
    ) -> Result<(), Refused> {
        if !self.required() {
            return Ok(());
        }
        let found = self.current().credentials.find(&pass.hash, pass.right);
        found.inspect_err(|_| self.count(listener, peer))
    }

    fn count(&self, listener: Listener, peer: SocketAddr) {
        self.refused[listener as usize].fetch_add(1, Ordering::Relaxed);
        let line = self
            .said
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .refusal(listener, peer, Instant::now());
        if let Some(line) = line {
            eprintln!("{line}");
        }
    }

    /// Refusals of a listener since the start.
    pub fn refused(&self, listener: Listener) -> u64 {
        self.refused[listener as usize].load(Ordering::Relaxed)
    }

    /// TLS handshakes that failed since the start, all listeners together.
    pub fn handshakes_failed(&self) -> u64 {
        self.handshakes_failed.load(Ordering::Relaxed)
    }

    /// The TLS handshake, or the socket as it is without TLS. A handshake ends
    /// after 10 s, or when `stop` completes.
    pub async fn accept(
        &self,
        sock: TcpStream,
        listener: Listener,
        stop: impl Future<Output = ()>,
    ) -> io::Result<Io> {
        let config = self.current().tls.as_ref().map(|t| t.of(listener));
        let Some(config) = config else {
            return Ok(Io::Plain(sock));
        };
        tokio::select! {
            done = tls::handshake(config, sock, listener) => done.inspect_err(|_| {
                self.handshakes_failed.fetch_add(1, Ordering::Relaxed);
            }),
            () = stop => Err(io::Error::new(
                io::ErrorKind::ConnectionAborted,
                "stopped during the TLS handshake",
            )),
        }
    }

    /// One pass of reading the files again. The thread calls it every 30 s;
    /// tests call it directly. Blocks: 1 s when a file has changed.
    ///
    /// New content takes the place of the old only if two readings, 1 s
    /// apart, agree and all of it is valid. Otherwise the old stays.
    pub fn reload(&self) {
        let mut problem = self.problem.lock().unwrap_or_else(PoisonError::into_inner);
        let first = read_files(&self.settings);
        if hashes(&first) == self.current().hashes {
            *problem = None;
            return;
        }
        std::thread::sleep(SETTLE);
        let Some(reading) = settled(first, read_files(&self.settings)) else {
            return;
        };
        match load(&self.settings, &reading) {
            Ok(new) => {
                *self.current.write().unwrap_or_else(PoisonError::into_inner) = new;
                *problem = None;
                eprintln!(
                    "nightswatchdb: read the credential and TLS files again: {}",
                    self.describe()
                );
            }
            Err(e) => {
                if problem.as_ref() != Some(&e) {
                    eprintln!("nightswatchdb: {e}; what was read before stays in use");
                    *problem = Some(e);
                }
            }
        }
    }
}

/// The second of two readings if it agrees with the first; `None` means wait,
/// because a file is being written.
fn settled(first: Reading, second: Reading) -> Option<Reading> {
    (first == second).then_some(second)
}

fn hashes(reading: &Reading) -> [Option<tokens::Hash>; 3] {
    // A file that could not be read has the hash of no content in use.
    reading.each_ref().map(|file| {
        file.as_ref().map(|bytes| {
            bytes
                .as_ref()
                .map_or_else(|_| Default::default(), |b| tokens::hash(b))
        })
    })
}

fn read_files(settings: &Settings) -> Reading {
    let tls = settings.tls.as_ref();
    [
        settings
            .auth_file
            .as_ref()
            .map(|p| read("credentials file", p)),
        tls.map(|t| read("certificate", &t.cert)),
        tls.map(|t| read("key", &t.key)),
    ]
}

/// The content of a regular file, or of a symbolic link to one. Anything else
/// is refused before it is opened: opening a FIFO would wait for a writer.
fn read(what: &str, path: &Path) -> Result<Vec<u8>, String> {
    let bad = |why: &dyn fmt::Display| format!("{what} {}: {why}", path.display());
    let meta = std::fs::metadata(path).map_err(|e| bad(&e))?;
    if !meta.is_file() {
        return Err(bad(&"not a regular file"));
    }
    let mut bytes = Vec::new();
    File::open(path)
        .and_then(|f| f.take(MAX_FILE as u64 + 1).read_to_end(&mut bytes))
        .map_err(|e| bad(&e))?;
    if bytes.len() > MAX_FILE {
        return Err(bad(&"larger than 1 MiB"));
    }
    Ok(bytes)
}

/// Checks a reading as a whole.
fn load(settings: &Settings, reading: &Reading) -> Result<Current, String> {
    let [auth, cert, key] = reading;
    let credentials = match (&settings.auth_file, auth, &settings.token) {
        (Some(path), Some(bytes), _) => {
            tokens::Credentials::parse(path, bytes.as_ref().map_err(String::clone)?)?
        }
        (_, _, Some(token)) => tokens::Credentials::single(token.expose())?,
        _ => Default::default(),
    };
    let tls = match (&settings.tls, cert, key) {
        (Some(files), Some(cert), Some(key)) => Some(tls::Configs::new(
            files,
            cert.as_ref().map_err(String::clone)?,
            key.as_ref().map_err(String::clone)?,
        )?),
        _ => None,
    };
    Ok(Current {
        credentials,
        tls,
        hashes: hashes(reading),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn two_readings_that_differ_mean_wait() {
        let of = |text: &str| -> Reading { [Some(Ok(text.into())), None, None] };
        assert!(settled(of("a"), of("b")).is_none());
        assert!(settled(of("a"), [Some(Err("gone".into())), None, None]).is_none());
        assert!(settled(of("a"), of("a")) == Some(of("a")));
    }

    #[test]
    fn a_line_about_refusals_comes_at_once_and_then_once_a_minute() {
        let peer: SocketAddr = "10.0.0.7:5123".parse().unwrap();
        let start = Instant::now();
        let at = |s| start + Duration::from_secs(s);
        let mut said = Said::default();
        let first = said.refusal(Listener::Api, peer, at(0)).unwrap();
        assert!(first.contains("refused 1 requests"), "{first}");
        for s in 1..17 {
            assert_eq!(said.refusal(Listener::Otlp, peer, at(s)), None);
        }
        assert_eq!(
            said.refusal(Listener::Sql, peer, at(60)).unwrap(),
            "nightswatchdb: refused 17 requests without a valid credential since the last such \
             line; the last was on the SQL listener from 10.0.0.7:5123"
        );
    }
}
