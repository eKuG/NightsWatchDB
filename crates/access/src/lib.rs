//! Who may talk to the server: bearer tokens with rights, TLS for the three
//! listeners, and reading their files again while the server runs.
//!
//! [`Access`] is the one object the listeners share. [`Access::accept`] gives a
//! listener its socket, encrypted or not, and [`Access::check`] says whether a
//! token may do something. Nothing here prints a token: only SHA-256 hashes of
//! them are kept, and no message quotes a line of the credentials file or a
//! configured path that could not be opened as a regular file.

#![cfg_attr(
    not(test),
    deny(clippy::print_stderr, clippy::print_stdout, clippy::dbg_macro)
)]

mod tls;
mod tokens;

pub use tls::Io;
pub use tokens::token_of;

use nwdb_core::{LineQueue, operator_lines};
use rustix::fs::OFlags;
use std::fmt;
use std::fs::OpenOptions;
use std::future::Future;
use std::io::{self, Read};
use std::net::SocketAddr;
use std::ops::Range;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::panic::{RefUnwindSafe, UnwindSafe};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock, RwLockReadGuard, Weak};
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
/// Names at least this long are counted and not shown: a token put in the name
/// column by mistake must not be printed.
const HIDDEN_NAME: usize = 32;
/// After this many passes in a row with two readings that differ, one line.
const UNSETTLED: u32 = 3;
/// Where each file of a [`Reading`] was configured. Said instead of the value
/// while it is not known to be a path: it may be a token given by mistake.
const ORIGINS: [&str; 3] = [
    "the credentials file given by --auth-file (NWDB_AUTH_FILE)",
    "the certificate given by --tls-cert (NWDB_TLS_CERT)",
    "the key given by --tls-key (NWDB_TLS_KEY)",
];
/// The files of a [`Reading`] that are taken or refused together: the
/// credentials, and the certificate with its key.
const PARTS: [Range<usize>; 2] = [0..1, 1..3];
/// What the [`PARTS`] are called when they are taken.
const PART_NAMES: [&str; 2] = ["the credentials file", "the certificate and key"];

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

/// The content of a file, or why there is none. `None` is a file that is not
/// configured.
type Content = Option<Result<Vec<u8>, String>>;

/// The files of the settings, in this order: credentials, certificate, key.
type Reading = [Content; 3];

/// What the files say, ready to use.
struct Current {
    credentials: tokens::Credentials,
    tls: Option<tls::Configs>,
    /// SHA-256 of each file in use.
    hashes: [Option<tokens::Hash>; 3],
}

/// What [`Access::reload`] remembers of one of the [`PARTS`].
#[derive(Default)]
struct Part {
    /// The problem of the last pass, so that it is printed once.
    problem: Option<String>,
    /// Passes in a row with two readings that differ.
    unsettled: u32,
}

/// What waits between the two readings. The bounds keep [`Access`] usable in a
/// `catch_unwind`.
type Pause = Box<dyn Fn() + Send + Sync + UnwindSafe + RefUnwindSafe>;

/// What the tests of this crate replace.
struct Hooks {
    /// The time between two passes of the thread.
    every: Duration,
    /// How long a client has for the TLS handshake.
    handshake: Duration,
    /// The wait between the two readings of a changed file.
    pause: Pause,
    /// Where the lines go.
    lines: &'static LineQueue,
}

impl Default for Hooks {
    fn default() -> Self {
        Self {
            every: RELOAD_EVERY,
            handshake: tls::HANDSHAKE,
            pause: Box::new(|| std::thread::sleep(SETTLE)),
            lines: operator_lines(),
        }
    }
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
        let since = match self.at.replace(now) {
            Some(_) => " since the last such line",
            None => "",
        };
        let count = std::mem::take(&mut self.count);
        let s = if count == 1 { "" } else { "s" };
        Some(format!(
            "refused {count} request{s} without a valid credential{since}; the last was on the \
             {} from {peer}",
            listener.name()
        ))
    }
}

/// The credentials and TLS of a running server.
pub struct Access {
    /// The settings without the token: only its hash is kept.
    settings: Settings,
    required: bool,
    current: RwLock<Current>,
    refused: [AtomicU64; 3],
    handshakes_failed: AtomicU64,
    said: Mutex<Said>,
    /// Held for the whole of a reload, so that two do not run at once.
    parts: Mutex<[Part; 2]>,
    handshake: Duration,
    pause: Pause,
    lines: &'static LineQueue,
    /// Alive as long as the thread that reads the files again.
    thread: Weak<()>,
}

impl Access {
    fn with(settings: &Settings, current: Current, hooks: Hooks) -> Self {
        Self {
            required: settings.auth_file.is_some() || settings.token.is_some(),
            settings: Settings {
                auth_file: settings.auth_file.clone(),
                token: None,
                tls: settings.tls.clone(),
            },
            current: RwLock::new(current),
            refused: Default::default(),
            handshakes_failed: AtomicU64::new(0),
            said: Mutex::default(),
            parts: Mutex::default(),
            handshake: hooks.handshake,
            pause: hooks.pause,
            lines: hooks.lines,
            thread: Weak::new(),
        }
    }

    /// Gives the operator one line. Neither the thread that reads the files
    /// again nor the task of a request waits until it is written.
    fn say(&self, line: &str) {
        self.lines.say(format_args!("nightswatchdb: {line}"));
    }

    /// No credentials and no TLS: everybody is served, as before.
    pub fn open_to_all() -> Arc<Access> {
        Arc::new(Self::with(
            &Settings::default(),
            Current {
                credentials: Default::default(),
                tls: None,
                hashes: [None; 3],
            },
            Hooks::default(),
        ))
    }

    /// Reads the files, checks them and starts the thread that reads them again.
    pub fn open(settings: &Settings) -> Result<Arc<Access>, String> {
        Self::open_with(settings, Hooks::default())
    }

    fn open_with(settings: &Settings, hooks: Hooks) -> Result<Arc<Access>, String> {
        if settings.auth_file.is_some() && settings.token.is_some() {
            return Err("give the credentials either as a file or as NWDB_TOKEN, not both".into());
        }
        let reading = read_files(settings);
        let credentials = match (&settings.auth_file, &settings.token) {
            (Some(path), _) => load_credentials(path, &reading)?,
            (None, Some(token)) => tokens::Credentials::single(token.expose())?,
            (None, None) => Default::default(),
        };
        let current = Current {
            credentials,
            tls: load_tls(settings, &reading)?,
            hashes: hashes(&reading),
        };
        let every = hooks.every;
        let mut access = Self::with(settings, current, hooks);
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
                access.say(&format!(
                    "{what} {} can be read by other users of this machine; remove their access \
                     to keep the {noun} private",
                    path.display()
                ));
            }
        }
        if settings.auth_file.is_none() && settings.tls.is_none() {
            return Ok(Arc::new(access));
        }
        let alive = Arc::new(());
        access.thread = Arc::downgrade(&alive);
        let access = Arc::new(access);
        let weak = Arc::downgrade(&access);
        std::thread::Builder::new()
            .name("nwdb-access".into())
            .spawn(move || {
                let _alive = alive;
                loop {
                    std::thread::sleep(every);
                    let Some(access) = weak.upgrade() else { break };
                    access.reload();
                }
            })
            .map_err(|e| format!("cannot start the thread that reads the files again: {e}"))?;
        Ok(access)
    }

    fn current(&self) -> RwLockReadGuard<'_, Current> {
        self.current.read().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether a token is needed.
    pub fn required(&self) -> bool {
        self.required
    }

    /// Whether the listeners speak TLS.
    pub fn tls(&self) -> bool {
        self.settings.tls.is_some()
    }

    /// One line for the start-up output: how many credentials, their names if
    /// there are at most 10, and whether TLS is on. A credential whose name has
    /// 32 characters or more is counted and its name not shown.
    pub fn describe(&self) -> String {
        let tls = if self.tls() { "on" } else { "off" };
        if !self.required() {
            return format!("authentication off, TLS {tls}");
        }
        let current = self.current();
        let count = current.credentials.len();
        let mut list = format!("{count} credential{}", if count == 1 { "" } else { "s" });
        if count <= 10 {
            let (mut shown, mut hidden) = (Vec::new(), 0);
            for name in current.credentials.names() {
                if name.len() >= HIDDEN_NAME {
                    hidden += 1;
                } else if !shown.contains(&name) {
                    shown.push(name);
                }
            }
            if !shown.is_empty() {
                list = format!("{list}: {}", shown.join(", "));
                if hidden > 0 {
                    list = format!("{list} and {hidden} more");
                }
            }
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
            self.say(&line);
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
            done = tls::handshake(config, sock, listener, self.handshake) => done.inspect_err(|_| {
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
    /// The credentials file is one part, the certificate with its key is the
    /// other, and each is taken or refused on its own. The new content of a
    /// part takes the place of the old only if two readings of it, 1 s apart,
    /// agree and it is valid. Otherwise the old stays.
    pub fn reload(&self) {
        let mut parts = self.parts.lock().unwrap_or_else(PoisonError::into_inner);
        let first = read_files(&self.settings);
        let changed = {
            let (used, new) = (self.current().hashes, hashes(&first));
            PARTS.map(|files| used[files.clone()] != new[files])
        };
        for (part, changed) in parts.iter_mut().zip(changed) {
            if !changed {
                *part = Part::default();
            }
        }
        if changed == [false; 2] {
            return;
        }
        (self.pause)();
        let second = read_files(&self.settings);
        let new = hashes(&second);
        let mut taken = Vec::new();
        for (i, part) in parts.iter_mut().enumerate() {
            if !changed[i] {
                continue;
            }
            let files = PARTS[i].clone();
            // Readings that differ mean wait: a file is being written.
            if first[files.clone()] != second[files.clone()] {
                part.unsettled = part.unsettled.saturating_add(1);
                if part.unsettled == UNSETTLED {
                    let what = ORIGINS[files].join(" or ");
                    self.say(&format!(
                        "{what} keeps changing; still using the old content"
                    ));
                }
                continue;
            }
            part.unsettled = 0;
            let done = match (i, &self.settings.auth_file) {
                (0, Some(path)) => load_credentials(path, &second).map(|credentials| {
                    let mut current = self.current.write().unwrap_or_else(PoisonError::into_inner);
                    current.credentials = credentials;
                    current.hashes[files].copy_from_slice(&new[PARTS[i].clone()]);
                }),
                _ => load_tls(&self.settings, &second).map(|tls| {
                    let mut current = self.current.write().unwrap_or_else(PoisonError::into_inner);
                    current.tls = tls;
                    current.hashes[files].copy_from_slice(&new[PARTS[i].clone()]);
                }),
            };
            match done {
                Ok(()) => {
                    part.problem = None;
                    taken.push(PART_NAMES[i]);
                }
                Err(e) => {
                    if part.problem.as_ref() != Some(&e) {
                        self.say(&format!("{e}; what was read before stays in use"));
                        part.problem = Some(e);
                    }
                }
            }
        }
        if !taken.is_empty() {
            self.say(&format!(
                "read {} again: {}",
                taken.join(" and "),
                self.describe()
            ));
        }
    }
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
    let paths = [
        (settings.auth_file.as_ref(), "credentials file"),
        (tls.map(|t| &t.cert), "certificate"),
        (tls.map(|t| &t.key), "key"),
    ];
    std::array::from_fn(|i| {
        let (path, what) = paths[i];
        path.map(|p| read(ORIGINS[i], what, p))
    })
}

/// The content of a regular file, or of a symbolic link to one. The file is
/// opened without blocking, because opening a FIFO would wait for a writer,
/// and what was opened is then looked at, so that nothing can be put in its
/// place between the two. A terminal that is opened does not become the
/// controlling terminal of the server.
fn read(origin: &str, what: &str, path: &Path) -> Result<Vec<u8>, String> {
    let unopened = |why: &dyn fmt::Display| format!("{origin} cannot be read: {why}");
    let file = OpenOptions::new()
        .read(true)
        .custom_flags((OFlags::NONBLOCK | OFlags::NOCTTY).bits() as i32)
        .open(path)
        .map_err(|e| unopened(&e))?;
    if !file.metadata().map_err(|e| unopened(&e))?.is_file() {
        return Err(unopened(&"not a regular file"));
    }
    let bad = |why: &dyn fmt::Display| format!("{what} {}: {why}", path.display());
    let mut bytes = Vec::new();
    file.take(MAX_FILE as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|e| bad(&e))?;
    if bytes.len() > MAX_FILE {
        return Err(bad(&"larger than 1 MiB"));
    }
    Ok(bytes)
}

/// The bytes of a file that is configured.
fn bytes(content: &Content) -> Result<&[u8], String> {
    match content {
        Some(Ok(bytes)) => Ok(bytes),
        Some(Err(e)) => Err(e.clone()),
        None => Err("a configured file was not read".into()),
    }
}

fn load_credentials(path: &Path, reading: &Reading) -> Result<tokens::Credentials, String> {
    tokens::Credentials::parse(path, bytes(&reading[0])?)
}

/// The certificate and its key, which are one unit; `None` without TLS.
fn load_tls(settings: &Settings, reading: &Reading) -> Result<Option<tls::Configs>, String> {
    let [_, cert, key] = reading;
    let load = |files| tls::Configs::new(files, bytes(cert)?, bytes(key)?);
    settings.tls.as_ref().map(load).transpose()
}

#[cfg(test)]
mod tests {
    use super::*;
    use nwdb_testkit::tls::certificate;
    use std::io::Write;
    use std::path::PathBuf;
    use tempfile::NamedTempFile;
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpListener;

    const ONE: &str = "one-0123456789abcdef0123456789abcdef";
    const TWO: &str = "two-0123456789abcdef0123456789abcdef";

    /// A writer that never finishes a write.
    struct Stuck;

    impl Write for Stuck {
        fn write(&mut self, _: &[u8]) -> io::Result<usize> {
            loop {
                std::thread::park();
            }
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    fn queue(out: impl Write + Send + 'static) -> &'static LineQueue {
        Box::leak(Box::new(LineQueue::new(Box::new(out))))
    }

    /// The lines of an [`Access`], kept in a file.
    struct Lines {
        file: NamedTempFile,
        queue: &'static LineQueue,
    }

    impl Lines {
        fn new() -> Self {
            let file = NamedTempFile::new().unwrap();
            let queue = queue(file.reopen().unwrap());
            Self { file, queue }
        }

        fn text(&self) -> String {
            assert!(self.queue.flush(Duration::from_secs(10)));
            std::fs::read_to_string(self.file.path()).unwrap()
        }

        fn count(&self, part: &str) -> usize {
            self.text().matches(part).count()
        }
    }

    /// Hooks that send the lines to `lines` and do not wait between two
    /// readings.
    fn hooks(lines: &'static LineQueue) -> Hooks {
        Hooks {
            pause: Box::new(|| ()),
            lines,
            ..Hooks::default()
        }
    }

    fn credentials(dir: &Path, content: &str) -> (PathBuf, Settings) {
        let path = dir.join("auth");
        std::fs::write(&path, content).unwrap();
        let settings = Settings {
            auth_file: Some(path.clone()),
            ..Settings::default()
        };
        (path, settings)
    }

    fn passes(access: &Access, token: &str) -> Result<(), Refused> {
        let peer = "10.0.0.7:5123".parse().unwrap();
        access
            .check(Some(token.as_bytes()), Right::Read, Listener::Api, peer)
            .map(drop)
    }

    #[test]
    fn the_defaults_are_30_s_between_two_passes_and_10_s_for_a_handshake() {
        let hooks = Hooks::default();
        let seconds = Duration::from_secs;
        assert_eq!((hooks.every, hooks.handshake), (seconds(30), seconds(10)));
    }

    #[test]
    fn a_line_that_cannot_be_written_does_not_stop_a_reload() {
        let dir = tempfile::tempdir().unwrap();
        // A file that is open for reading fails every write.
        let failing = queue(std::fs::File::open(dir.path()).unwrap());
        for lines in [failing, queue(Stuck)] {
            let (path, settings) = credentials(dir.path(), &format!("a read {ONE}\n"));
            let access = Access::open_with(&settings, hooks(lines)).unwrap();
            // A file that is refused, then one that is taken: both give a line.
            std::fs::write(&path, "a read short\n").unwrap();
            access.reload();
            std::fs::write(&path, format!("a read {TWO}\n")).unwrap();
            access.reload();
            assert_eq!(passes(&access, TWO), Ok(()));
            // So does this refusal.
            assert_eq!(passes(&access, ONE), Err(Refused::Unknown));
        }
    }

    #[test]
    fn the_first_refusal_gives_a_line() {
        let settings = Settings {
            token: Some(Secret::new(ONE.to_owned())),
            ..Settings::default()
        };
        let lines = Lines::new();
        let access = Access::open_with(&settings, hooks(lines.queue)).unwrap();
        for _ in 0..2 {
            assert_eq!(passes(&access, TWO), Err(Refused::Unknown));
        }
        let line = "nightswatchdb: refused 1 request without a valid credential;";
        assert_eq!(lines.count(line), 1, "{}", lines.text());
        assert_eq!(lines.count("refused"), 1, "{}", lines.text());
    }

    #[test]
    fn the_line_after_a_reload_names_what_was_taken() {
        let dir = tempfile::tempdir().unwrap();
        let (path, settings) = credentials(dir.path(), &format!("a read {ONE}\n"));
        let [served, next, other] =
            ["served", "next", "other"].map(|name| certificate(dir.path(), name));
        let settings = Settings {
            tls: Some(TlsFiles {
                cert: served.cert.clone(),
                key: served.key.clone(),
            }),
            ..settings
        };
        let lines = Lines::new();
        let access = Access::open_with(&settings, hooks(lines.queue)).unwrap();
        let name = |name: &str| std::fs::write(&path, format!("{name} read {ONE}\n")).unwrap();
        let serve = |cert: &Path, key: &Path| {
            std::fs::copy(cert, &served.cert).unwrap();
            std::fs::copy(key, &served.key).unwrap();
        };
        let mut said = 0;
        let mut taken = |what: &str, name: &str| {
            access.reload();
            said += 1;
            let line = format!(
                "nightswatchdb: read {what} again: authentication on (1 credential: {name}), \
                 TLS on\n"
            );
            assert_eq!(lines.count(&line), 1, "{}", lines.text());
            assert_eq!(
                lines.count("nightswatchdb: read "),
                said,
                "{}",
                lines.text()
            );
        };
        name("b");
        taken("the credentials file", "b");
        serve(&next.cert, &next.key);
        taken("the certificate and key", "b");
        name("c");
        serve(&other.cert, &other.key);
        taken("the credentials file and the certificate and key", "c");
        // A pair that does not fit is not taken.
        name("d");
        serve(&next.cert, &other.key);
        taken("the credentials file", "d");
    }

    #[test]
    fn the_same_problem_is_printed_once() {
        let dir = tempfile::tempdir().unwrap();
        let (path, settings) = credentials(dir.path(), &format!("a read {ONE}\n"));
        let lines = Lines::new();
        let access = Access::open_with(&settings, hooks(lines.queue)).unwrap();
        std::fs::write(&path, "a read short\n").unwrap();
        for _ in 0..3 {
            access.reload();
        }
        assert_eq!(lines.count("line 1: the token"), 1, "{}", lines.text());
        // Good again, then the same problem: it is said again.
        std::fs::write(&path, format!("a read {ONE}\n")).unwrap();
        access.reload();
        std::fs::write(&path, "a read short\n").unwrap();
        access.reload();
        assert_eq!(lines.count("line 1: the token"), 2, "{}", lines.text());
    }

    #[test]
    fn a_file_that_differs_between_two_readings_is_left_and_said_once() {
        let dir = tempfile::tempdir().unwrap();
        let (path, settings) = credentials(dir.path(), &format!("a read {ONE}\n"));
        let lines = Lines::new();
        let writes = AtomicU64::new(0);
        let file = path.clone();
        let mut hooks = hooks(lines.queue);
        hooks.pause = Box::new(move || {
            let n = writes.fetch_add(1, Ordering::Relaxed);
            std::fs::write(&file, format!("a read {TWO}\n# {n}\n")).unwrap();
        });
        let access = Access::open_with(&settings, hooks).unwrap();
        std::fs::write(&path, format!("a read {TWO}\n")).unwrap();
        for pass in 1..=5 {
            access.reload();
            assert_eq!(passes(&access, ONE), Ok(()), "pass {pass}");
            let said = usize::from(pass >= 3);
            assert_eq!(lines.count("keeps changing"), said, "{}", lines.text());
        }
        assert!(
            lines.text().contains(
                "the credentials file given by --auth-file (NWDB_AUTH_FILE) keeps changing; \
                 still using the old content"
            ),
            "{}",
            lines.text()
        );
    }

    #[test]
    fn a_thread_reads_the_files_again_and_ends_with_the_access() {
        let dir = tempfile::tempdir().unwrap();
        let (path, settings) = credentials(dir.path(), &format!("a read {ONE}\n"));
        // Nobody reads its lines, which it does not wait for.
        let mut hooks = hooks(queue(Stuck));
        hooks.every = Duration::from_millis(10);
        let access = Access::open_with(&settings, hooks).unwrap();
        let alive = access.thread.clone();
        assert_eq!(alive.strong_count(), 1);
        let wait = |done: &dyn Fn() -> bool| {
            let start = Instant::now();
            while !done() {
                assert!(start.elapsed() < Duration::from_secs(10));
                std::thread::sleep(Duration::from_millis(10));
            }
        };
        for token in [TWO, ONE, TWO] {
            std::fs::write(&path, format!("a read {token}\n")).unwrap();
            wait(&|| passes(&access, token).is_ok());
        }
        drop(access);
        wait(&|| alive.strong_count() == 0);
    }

    #[test]
    fn there_is_no_thread_without_a_file() {
        let settings = Settings {
            token: Some(Secret::new(ONE.to_owned())),
            ..Settings::default()
        };
        for settings in [Settings::default(), settings] {
            let access = Access::open(&settings).unwrap();
            assert_eq!(access.thread.strong_count(), 0);
        }
    }

    #[test]
    fn the_token_of_the_settings_is_not_kept() {
        let dir = tempfile::tempdir().unwrap();
        let made = certificate(dir.path(), "server");
        let next = certificate(dir.path(), "next");
        let settings = Settings {
            token: Some(Secret::new(ONE.to_owned())),
            tls: Some(TlsFiles {
                cert: made.cert.clone(),
                key: made.key.clone(),
            }),
            ..Settings::default()
        };
        let lines = Lines::new();
        let access = Access::open_with(&settings, hooks(lines.queue)).unwrap();
        assert!(access.settings.token.is_none() && access.required());
        // A new certificate is taken, and the token still passes.
        std::fs::copy(&next.cert, &made.cert).unwrap();
        std::fs::copy(&next.key, &made.key).unwrap();
        access.reload();
        assert_eq!(lines.count("read the certificate and key again"), 1);
        assert_eq!(passes(&access, ONE), Ok(()));
    }

    #[test]
    fn a_token_over_512_bytes_is_refused_without_looking_it_up() {
        let dir = tempfile::tempdir().unwrap();
        let (_, settings) = credentials(dir.path(), &format!("a read {ONE}\n"));
        let access = Access::open_with(&settings, hooks(Lines::new().queue)).unwrap();
        for (length, want) in [(512, Ok(())), (513, Err(Refused::Unknown))] {
            let token = "t".repeat(length);
            // Put there directly: no file can hold the longer one.
            access.current.write().unwrap().credentials =
                tokens::Credentials::of_any(token.as_bytes());
            assert_eq!(passes(&access, &token), want, "{length}");
        }
    }

    #[test]
    fn a_file_that_others_can_read_is_warned_about() {
        let dir = tempfile::tempdir().unwrap();
        let (path, settings) = credentials(dir.path(), &format!("a read {ONE}\n"));
        let made = certificate(dir.path(), "server");
        let settings = Settings {
            tls: Some(TlsFiles {
                cert: made.cert.clone(),
                key: made.key.clone(),
            }),
            ..settings
        };
        // Whatever others may do with it: read, write or run.
        for (mode, warned) in [(0o640, 0), (0o644, 1), (0o642, 1), (0o641, 1)] {
            for file in [&path, &made.key] {
                std::fs::set_permissions(file, PermissionsExt::from_mode(mode)).unwrap();
            }
            let lines = Lines::new();
            Access::open_with(&settings, hooks(lines.queue)).unwrap();
            for (what, file) in [("credentials file", &path), ("key", &made.key)] {
                let line = format!(
                    "nightswatchdb: {what} {} can be read by other users",
                    file.display()
                );
                assert_eq!(lines.count(&line), warned, "{mode:o}: {}", lines.text());
            }
        }
    }

    #[tokio::test]
    async fn a_client_that_says_nothing_is_dropped_after_the_limit() {
        let dir = tempfile::tempdir().unwrap();
        let made = certificate(dir.path(), "server");
        let settings = Settings {
            tls: Some(TlsFiles {
                cert: made.cert,
                key: made.key,
            }),
            ..Settings::default()
        };
        let mut hooks = hooks(Lines::new().queue);
        hooks.handshake = Duration::from_millis(100);
        let access = Access::open_with(&settings, hooks).unwrap();
        let tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut client = TcpStream::connect(tcp.local_addr().unwrap()).await.unwrap();
        client.flush().await.unwrap();
        let (sock, _) = tcp.accept().await.unwrap();
        let accept = access.accept(sock, Listener::Api, std::future::pending());
        let done = tokio::time::timeout(Duration::from_secs(5), accept).await;
        let error = done.expect("the limit").err().unwrap();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        assert_eq!(access.handshakes_failed(), 1);
    }

    #[test]
    fn a_line_about_refusals_comes_at_once_and_then_once_a_minute() {
        let peer: SocketAddr = "10.0.0.7:5123".parse().unwrap();
        let start = Instant::now();
        let at = |s| start + Duration::from_secs(s);
        let mut said = Said::default();
        assert_eq!(
            said.refusal(Listener::Api, peer, at(0)).unwrap(),
            "refused 1 request without a valid credential; the last was on the API listener \
             from 10.0.0.7:5123"
        );
        for s in 1..17 {
            assert_eq!(said.refusal(Listener::Otlp, peer, at(s)), None);
        }
        assert_eq!(
            said.refusal(Listener::Sql, peer, at(60)).unwrap(),
            "refused 17 requests without a valid credential since the last such line; the last \
             was on the SQL listener from 10.0.0.7:5123"
        );
        assert!(
            said.refusal(Listener::Api, peer, at(120))
                .unwrap()
                .starts_with("refused 1 request without a valid credential since")
        );
    }
}
