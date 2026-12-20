//! Command-line and environment settings, parsed by hand: three options do
//! not justify a parser crate.

use std::ffi::OsString;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

/// What the process was asked to do.
// One value of this type exists, at start-up; boxing the config would only
// change every place that matches on it.
#[allow(clippy::large_enum_variant)]
#[derive(Debug, PartialEq, Eq)]
pub enum Command {
    /// Run the server.
    Run(Config),
    /// Print the help text and exit.
    Help,
    /// Print the version and exit.
    Version,
}

/// Settings of a running server.
#[derive(Debug, PartialEq, Eq)]
pub struct Config {
    /// Where the database lives.
    pub data_dir: PathBuf,
    /// Listen address of the OTLP gRPC door.
    pub otlp_grpc_addr: SocketAddr,
    /// Listen address of the HTTP query API.
    pub api_addr: SocketAddr,
    /// Listen address of the PostgreSQL wire endpoint; `None` turns it off
    /// (see the README).
    pub pg_addr: Option<SocketAddr>,
    /// Extra host names the API answers to (see the README).
    pub api_allowed_hosts: Vec<String>,
    /// Start even if log files were lost (see the README).
    pub accept_lost_log: bool,
    /// How long data is kept; `None` keeps everything (see the README).
    pub retention: Option<Duration>,
    /// Do not merge parts (see the README).
    pub no_compaction: bool,
    /// How long a window must go without a new part before its parts are
    /// merged into one; `None` is the engine's default (see the README).
    pub compaction_quiet: Option<Duration>,
    /// The object store URL; `None` is local mode (see the README).
    pub object_store: Option<String>,
    /// Most bytes of parts kept on the local disk in bucket mode; `None` is
    /// the engine's default.
    pub local_bytes: Option<u64>,
    /// Bytes of memory for blocks read from the bucket; `None` is the
    /// engine's default.
    pub store_cache_bytes: Option<u64>,
    /// Most spans one graph query may walk; `None` is 20,000,000 (see the
    /// README).
    pub graph_max_spans: Option<u64>,
    /// Let a node with an empty disk take a bucket another writer owns.
    pub take_over: bool,
    /// Delete the local log and parts of a node that was replaced. Only ever
    /// set by the command line.
    pub discard_local_log: bool,
}

/// The text printed by `--help`.
pub const HELP: &str = "\
nightswatchdb: a database for OpenTelemetry traces

Usage: nightswatchdb [options]

Options (each also reads an environment variable; a flag wins):
  --data-dir DIR           NWDB_DATA_DIR         [./data]
  --otlp-grpc-addr IP:PORT NWDB_OTLP_GRPC_ADDR   [127.0.0.1:4317]
  --api-addr IP:PORT       NWDB_API_ADDR         [127.0.0.1:4320]
  --pg-addr IP:PORT        NWDB_PG_ADDR          [127.0.0.1:4322]
                           read-only SQL over the PostgreSQL wire protocol;
                           an empty value turns it off. Anyone who can reach
                           this address can read all stored data. Needs the
                           `sql` feature, which is on by default
  --api-allowed-hosts LIST NWDB_API_ALLOWED_HOSTS [none]
                           comma-separated host names the API answers to
                           besides localhost and the loopback addresses
  --accept-lost-log        NWDB_ACCEPT_LOST_LOG  [off]
                           start although log files were lost, giving up the
                           records acknowledged since the last flush
  --retention DURATION     NWDB_RETENTION        [keep everything]
                           a positive whole number and a unit s, m, h or d,
                           for example 7d; older data is removed
  --no-compaction          NWDB_NO_COMPACTION    [off]
                           do not merge the parts of a time window
  --compaction-quiet DURATION NWDB_COMPACTION_QUIET [60s]
                           same syntax as --retention; a time window that has
                           received no new part for this long is merged into
                           one part
  --object-store URL       NWDB_OBJECT_STORE     [off: local disk only]
                           keep the manifest and the parts in a bucket:
                           az://container/prefix, s3://bucket/prefix,
                           gs://bucket/prefix, file:///dir or memory://.
                           Credentials come from the AZURE_*, AWS_* and
                           GOOGLE_* environment variables. The data directory
                           then keeps only the write-ahead log, a node id and
                           the most recent parts
  --local-bytes N          NWDB_LOCAL_BYTES      [21474836480]
                           bucket mode: the most bytes of parts kept on the
                           local disk; older parts are read from the bucket
  --store-cache-bytes N    NWDB_STORE_CACHE_BYTES [268435456]
                           bucket mode: bytes of memory for blocks read from
                           the bucket
  --graph-max-spans N      NWDB_GRAPH_MAX_SPANS  [20000000]
                           the most spans one /api/v1/graph or /api/v1/entities
                           query walks; a larger range is shortened from its
                           start, and the answer says so
  --take-over              NWDB_TAKE_OVER        [off]
                           bucket mode: set it for a deployment whose disk is
                           disposable. A node with an empty disk may then take
                           a bucket whose manifest names another writer; that
                           writer stops at its next commit, and what it
                           acknowledged after its last flush is lost
  --discard-local-log                            [off]
                           bucket mode, command line only (no environment
                           variable): a node that another writer replaced
                           deletes its local write-ahead log and local parts,
                           giving up the records it acknowledged after its
                           last flush, and takes the bucket back
  --help                   print this text
  --version                print the version

There is no authentication and no TLS. The defaults listen on the loopback
interface only; listen on other addresses only on a network you trust.
";

/// Parses the arguments (without the program name). `env` looks up an
/// environment variable. Arguments and variables that are not valid UTF-8 are
/// errors, not silently replaced.
pub fn parse(
    args: impl IntoIterator<Item = OsString>,
    env: impl Fn(&str) -> Option<OsString>,
) -> Result<Command, String> {
    let mut data_dir = None;
    let mut otlp = None;
    let mut api = None;
    let mut pg = None;
    let mut hosts = None;
    let mut retention = None;
    let mut quiet = None;
    let mut accept_lost_log = false;
    let mut no_compaction = false;
    let mut discard_local_log = false;
    let mut take_over_flag = false;
    let mut object_store = None;
    let mut local_bytes = None;
    let mut cache_bytes = None;
    let mut graph_spans = None;
    let mut args = args.into_iter().map(|a| {
        a.into_string()
            .map_err(|a| format!("argument {a:?} is not valid UTF-8"))
    });
    while let Some(arg) = args.next() {
        let arg = arg?;
        let (name, inline) = match arg.split_once('=') {
            Some((n, v)) if n.starts_with("--") => (n.to_owned(), Some(v.to_owned())),
            _ => (arg, None),
        };
        if matches!(
            name.as_str(),
            "--accept-lost-log" | "--no-compaction" | "--take-over" | "--discard-local-log"
        ) {
            if inline.is_some() {
                return Err(format!("`{name}` takes no value"));
            }
            match name.as_str() {
                "--accept-lost-log" => accept_lost_log = true,
                "--no-compaction" => no_compaction = true,
                "--take-over" => take_over_flag = true,
                _ => discard_local_log = true,
            }
            continue;
        }
        let slot = match name.as_str() {
            "--help" | "-h" => return Ok(Command::Help),
            "--version" | "-V" => return Ok(Command::Version),
            "--data-dir" => &mut data_dir,
            "--otlp-grpc-addr" => &mut otlp,
            "--api-addr" => &mut api,
            "--pg-addr" => &mut pg,
            "--api-allowed-hosts" => &mut hosts,
            "--retention" => &mut retention,
            "--compaction-quiet" => &mut quiet,
            "--object-store" => &mut object_store,
            "--local-bytes" => &mut local_bytes,
            "--store-cache-bytes" => &mut cache_bytes,
            "--graph-max-spans" => &mut graph_spans,
            _ => return Err(format!("unknown argument `{name}`")),
        };
        let value = match inline {
            Some(v) => v,
            None => args
                .next()
                .ok_or_else(|| format!("`{name}` needs a value"))??,
        };
        *slot = Some(value);
    }
    let pick = |flag: Option<String>, var: &str, default: &str| -> Result<String, String> {
        if let Some(v) = flag {
            return Ok(v);
        }
        match env(var) {
            None => Ok(default.to_owned()),
            Some(v) => match v.into_string() {
                Ok(v) if v.is_empty() => Ok(default.to_owned()),
                Ok(v) => Ok(v),
                Err(_) => Err(format!("environment variable {var} is not valid UTF-8")),
            },
        }
    };
    let addr = |s: String, what: &str| {
        s.parse::<SocketAddr>()
            .map_err(|e| format!("{what} `{s}` is not an IP:PORT address: {e}"))
    };
    // Unlike the other addresses, an empty flag or variable turns this one off.
    // A build without the `sql` feature has it off unless it is given.
    let pg_text =
        match pg {
            Some(v) => Some(v),
            None => match env("NWDB_PG_ADDR") {
                None => None,
                Some(v) => Some(v.into_string().map_err(|_| {
                    "environment variable NWDB_PG_ADDR is not valid UTF-8".to_owned()
                })?),
            },
        };
    let pg_addr = match pg_text {
        None if cfg!(feature = "sql") => Some(addr("127.0.0.1:4322".into(), "PostgreSQL address")?),
        None => None,
        Some(t) if t.is_empty() => None,
        Some(t) => Some(addr(t, "PostgreSQL address")?),
    };
    // A flag is parsed as given, so `--retention ""` is an error; an empty
    // variable counts as unset, like the others.
    let duration =
        |flag: Option<String>, var: &str, what: &str| -> Result<Option<Duration>, String> {
            match flag {
                Some(v) => Ok(Some(parse_duration(&v, what)?)),
                None => match pick(None, var, "")?.as_str() {
                    "" => Ok(None),
                    v => Ok(Some(parse_duration(v, what)?)),
                },
            }
        };
    let retention = duration(retention, "NWDB_RETENTION", "retention")?;
    let compaction_quiet = duration(quiet, "NWDB_COMPACTION_QUIET", "compaction quiet period")?;
    let switch = |flag: bool, var: &str| -> Result<bool, String> {
        if flag {
            return Ok(true);
        }
        match pick(None, var, "false")?.as_str() {
            "1" | "true" => Ok(true),
            "0" | "false" => Ok(false),
            other => Err(format!("{var} `{other}` is not one of 1, true, 0, false")),
        }
    };
    // A flag is parsed as given; an empty variable counts as unset.
    let bytes = |flag: Option<String>, var: &str, what: &str| -> Result<Option<u64>, String> {
        let text = match flag {
            Some(v) => v,
            None => match pick(None, var, "")?.as_str() {
                "" => return Ok(None),
                v => v.to_owned(),
            },
        };
        if text.is_empty() || !text.bytes().all(|b| b.is_ascii_digit()) {
            return Err(format!("{what} `{text}` is not a whole number"));
        }
        text.parse()
            .map(Some)
            .map_err(|_| format!("{what} `{text}` is too large"))
    };
    let local_bytes = bytes(local_bytes, "NWDB_LOCAL_BYTES", "local bytes")?;
    let store_cache_bytes = bytes(cache_bytes, "NWDB_STORE_CACHE_BYTES", "store cache bytes")?;
    let graph_max_spans = bytes(graph_spans, "NWDB_GRAPH_MAX_SPANS", "graph max spans")?;
    if graph_max_spans == Some(0) {
        return Err("graph max spans must be at least 1".to_owned());
    }
    let take_over = switch(take_over_flag, "NWDB_TAKE_OVER")?;
    let object_store = match object_store {
        Some(v) if v.is_empty() => return Err("`--object-store` needs a URL".to_owned()),
        Some(v) => Some(v),
        None => match pick(None, "NWDB_OBJECT_STORE", "")?.as_str() {
            "" => None,
            v => Some(v.to_owned()),
        },
    };
    if object_store.is_none() {
        for (given, what) in [
            (local_bytes.is_some(), "--local-bytes"),
            (store_cache_bytes.is_some(), "--store-cache-bytes"),
            (take_over, "--take-over"),
            (discard_local_log, "--discard-local-log"),
        ] {
            if given {
                return Err(format!("{what} needs --object-store"));
            }
        }
    }
    Ok(Command::Run(Config {
        object_store,
        local_bytes,
        store_cache_bytes,
        graph_max_spans,
        take_over,
        discard_local_log,
        data_dir: pick(data_dir, "NWDB_DATA_DIR", "./data")?.into(),
        otlp_grpc_addr: addr(
            pick(otlp, "NWDB_OTLP_GRPC_ADDR", "127.0.0.1:4317")?,
            "OTLP gRPC address",
        )?,
        api_addr: addr(pick(api, "NWDB_API_ADDR", "127.0.0.1:4320")?, "API address")?,
        pg_addr,
        accept_lost_log: switch(accept_lost_log, "NWDB_ACCEPT_LOST_LOG")?,
        retention,
        no_compaction: switch(no_compaction, "NWDB_NO_COMPACTION")?,
        compaction_quiet,
        api_allowed_hosts: pick(hosts, "NWDB_API_ALLOWED_HOSTS", "")?
            .split(',')
            .map(str::trim)
            .filter(|h| !h.is_empty())
            .map(str::to_owned)
            .collect(),
    }))
}

/// A positive whole number followed by `s`, `m`, `h` or `d`, such as `7d`.
/// Nothing else is accepted: no sign, no space, no fraction, no zero.
fn parse_duration(text: &str, what: &str) -> Result<Duration, String> {
    let bad = || {
        format!(
            "{what} `{text}` is not a positive whole number followed by s, m, h or d \
             (for example 7d)"
        )
    };
    let unit = match text.chars().last() {
        Some('s') => 1,
        Some('m') => 60,
        Some('h') => 3600,
        Some('d') => 86_400,
        _ => return Err(bad()),
    };
    let digits = &text[..text.len() - 1];
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(bad());
    }
    let n: u64 = digits.parse().map_err(|_| bad())?;
    if n == 0 {
        return Err(bad());
    }
    n.checked_mul(unit)
        .map(Duration::from_secs)
        .ok_or_else(|| format!("{what} `{text}` is too large"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(args: &[&str], env: &[(&str, &str)]) -> Result<Command, String> {
        parse(args.iter().map(OsString::from), |k| {
            env.iter().find(|(n, _)| *n == k).map(|(_, v)| (*v).into())
        })
    }

    #[test]
    fn defaults_flags_and_environment() {
        let Ok(Command::Run(c)) = run(&[], &[]) else {
            panic!()
        };
        assert_eq!(c.data_dir, PathBuf::from("./data"));
        assert_eq!(c.otlp_grpc_addr.to_string(), "127.0.0.1:4317");
        assert_eq!(c.api_addr.to_string(), "127.0.0.1:4320");

        let env = [("NWDB_DATA_DIR", "/env"), ("NWDB_API_ADDR", "0.0.0.0:1")];
        let Ok(Command::Run(c)) = run(&["--data-dir", "/flag", "--otlp-grpc-addr=[::1]:9"], &env)
        else {
            panic!()
        };
        assert_eq!(c.data_dir, PathBuf::from("/flag"));
        assert_eq!(c.otlp_grpc_addr.to_string(), "[::1]:9");
        assert_eq!(c.api_addr.to_string(), "0.0.0.0:1");
    }

    #[test]
    fn pg_addr_default_flag_environment_and_off() {
        let get = |args: &[&str], env: &[(&str, &str)]| match run(args, env) {
            Ok(Command::Run(c)) => Ok(c.pg_addr.map(|a| a.to_string())),
            Ok(_) => panic!(),
            Err(e) => Err(e),
        };
        let some = |s: &str| Ok(Some(s.to_owned()));
        if cfg!(feature = "sql") {
            assert_eq!(get(&[], &[]), some("127.0.0.1:4322"));
        } else {
            assert_eq!(get(&[], &[]), Ok(None));
        }
        assert_eq!(get(&["--pg-addr", "127.0.0.1:0"], &[]), some("127.0.0.1:0"));
        assert_eq!(
            get(&[], &[("NWDB_PG_ADDR", "0.0.0.0:1")]),
            some("0.0.0.0:1")
        );
        assert_eq!(
            get(&["--pg-addr=[::1]:2"], &[("NWDB_PG_ADDR", "x")]),
            some("[::1]:2")
        );
        // An empty value turns it off, in the flag and in the variable.
        assert_eq!(get(&["--pg-addr="], &[]), Ok(None));
        assert_eq!(get(&["--pg-addr", ""], &[]), Ok(None));
        assert_eq!(get(&[], &[("NWDB_PG_ADDR", "")]), Ok(None));
        assert!(get(&["--pg-addr", "localhost:1"], &[]).is_err());
        assert!(get(&[], &[("NWDB_PG_ADDR", "x")]).is_err());
    }

    #[test]
    fn help_version_and_errors() {
        assert_eq!(run(&["--help"], &[]), Ok(Command::Help));
        assert_eq!(run(&["--version"], &[]), Ok(Command::Version));
        assert!(run(&["--nope"], &[]).is_err());
        assert!(run(&["--data-dir"], &[]).is_err());
        assert!(run(&["--api-addr", "localhost:1"], &[]).is_err());
        assert!(run(&[], &[("NWDB_API_ADDR", "x")]).is_err());
    }

    #[test]
    fn allowed_hosts_are_a_comma_separated_list() {
        let Ok(Command::Run(c)) = run(&[], &[("NWDB_API_ALLOWED_HOSTS", "a.example, b.example,,")])
        else {
            panic!()
        };
        assert_eq!(c.api_allowed_hosts, ["a.example", "b.example"]);
        let Ok(Command::Run(c)) = run(&["--api-allowed-hosts=c.example"], &[]) else {
            panic!()
        };
        assert_eq!(c.api_allowed_hosts, ["c.example"]);
        let Ok(Command::Run(c)) = run(&[], &[]) else {
            panic!()
        };
        assert!(c.api_allowed_hosts.is_empty());
    }

    #[test]
    fn accept_lost_log_is_a_switch() {
        let get = |args: &[&str], env: &[(&str, &str)]| match run(args, env) {
            Ok(Command::Run(c)) => Ok(c.accept_lost_log),
            Ok(_) => panic!(),
            Err(e) => Err(e),
        };
        assert_eq!(get(&[], &[]), Ok(false));
        assert_eq!(get(&["--accept-lost-log"], &[]), Ok(true));
        assert!(get(&["--accept-lost-log=1"], &[]).is_err());
        for (v, want) in [("1", true), ("true", true), ("0", false), ("false", false)] {
            assert_eq!(get(&[], &[("NWDB_ACCEPT_LOST_LOG", v)]), Ok(want), "{v}");
        }
        assert!(get(&[], &[("NWDB_ACCEPT_LOST_LOG", "yes")]).is_err());
        // The flag wins over a variable that says no.
        assert_eq!(
            get(&["--accept-lost-log"], &[("NWDB_ACCEPT_LOST_LOG", "0")]),
            Ok(true)
        );
    }

    #[test]
    fn retention_is_a_number_with_a_unit() {
        let get = |args: &[&str], env: &[(&str, &str)]| match run(args, env) {
            Ok(Command::Run(c)) => Ok(c.retention),
            Ok(_) => panic!(),
            Err(e) => Err(e),
        };
        let secs = |n| Ok(Some(Duration::from_secs(n)));
        assert_eq!(get(&[], &[]), Ok(None));
        assert_eq!(get(&["--retention", "90s"], &[]), secs(90));
        assert_eq!(get(&["--retention=15m"], &[]), secs(900));
        assert_eq!(get(&[], &[("NWDB_RETENTION", "36h")]), secs(36 * 3600));
        assert_eq!(get(&[], &[("NWDB_RETENTION", "7d")]), secs(7 * 86_400));
        // The flag wins; an empty variable is unset.
        assert_eq!(
            get(&["--retention=1d"], &[("NWDB_RETENTION", "x")]),
            secs(86_400)
        );
        assert_eq!(get(&[], &[("NWDB_RETENTION", "")]), Ok(None));
        for bad in [
            "",
            "0",
            "0d",
            "00s",
            "7",
            "d",
            "7w",
            "7D",
            "-7d",
            "+7d",
            " 7d",
            "7d ",
            "7 d",
            "1.5h",
            "1e3s",
            "7dd",
            "0x10s",
            "99999999999999999999d",
            "307445734561825861d",
        ] {
            assert!(get(&["--retention", bad], &[]).is_err(), "flag `{bad}`");
            if !bad.is_empty() {
                assert!(get(&[], &[("NWDB_RETENTION", bad)]).is_err(), "env `{bad}`");
            }
        }
    }

    #[test]
    fn compaction_flags() {
        let get = |args: &[&str], env: &[(&str, &str)]| match run(args, env) {
            Ok(Command::Run(c)) => Ok((c.no_compaction, c.compaction_quiet)),
            Ok(_) => panic!(),
            Err(e) => Err(e),
        };
        let secs = |n| Some(Duration::from_secs(n));
        assert_eq!(get(&[], &[]), Ok((false, None)));
        assert_eq!(get(&["--no-compaction"], &[]), Ok((true, None)));
        assert!(get(&["--no-compaction=1"], &[]).is_err());
        assert_eq!(get(&[], &[("NWDB_NO_COMPACTION", "1")]), Ok((true, None)));
        assert_eq!(get(&[], &[("NWDB_NO_COMPACTION", "0")]), Ok((false, None)));
        assert!(get(&[], &[("NWDB_NO_COMPACTION", "yes")]).is_err());
        assert_eq!(
            get(&["--no-compaction"], &[("NWDB_NO_COMPACTION", "0")]),
            Ok((true, None))
        );
        assert_eq!(
            get(&["--compaction-quiet", "2s"], &[]),
            Ok((false, secs(2)))
        );
        assert_eq!(get(&["--compaction-quiet=5m"], &[]), Ok((false, secs(300))));
        assert_eq!(
            get(&[], &[("NWDB_COMPACTION_QUIET", "1h")]),
            Ok((false, secs(3600)))
        );
        assert_eq!(
            get(
                &["--compaction-quiet=2s"],
                &[("NWDB_COMPACTION_QUIET", "x")]
            ),
            Ok((false, secs(2)))
        );
        assert_eq!(
            get(&[], &[("NWDB_COMPACTION_QUIET", "")]),
            Ok((false, None))
        );
        for bad in ["", "0", "0s", "5", "s", "1.5s", "-1s", "5w"] {
            assert!(
                get(&["--compaction-quiet", bad], &[]).is_err(),
                "flag `{bad}`"
            );
        }
        assert!(get(&[], &[("NWDB_COMPACTION_QUIET", "0s")]).is_err());
    }

    #[test]
    fn input_that_is_not_utf8_is_an_error() {
        use std::os::unix::ffi::OsStringExt;
        let bad = OsString::from_vec(vec![0x66, 0xff]);
        assert!(parse([bad.clone()], |_| None).is_err());
        assert!(parse([OsString::from("--data-dir"), bad.clone()], |_| None).is_err());
        let var = bad.clone();
        let r = parse([], move |k| (k == "NWDB_DATA_DIR").then(|| var.clone()));
        assert!(r.unwrap_err().contains("NWDB_DATA_DIR"));
        let var = bad;
        assert!(parse([], move |k| (k == "NWDB_API_ADDR").then(|| var.clone())).is_err());
    }

    #[test]
    fn bucket_flags_and_their_variables() {
        let get = |args: &[&str], env: &[(&str, &str)]| match run(args, env) {
            Ok(Command::Run(c)) => Ok(c),
            Ok(_) => panic!(),
            Err(e) => Err(e),
        };
        let c = get(&[], &[]).unwrap();
        assert_eq!(c.object_store, None);
        assert_eq!((c.local_bytes, c.store_cache_bytes), (None, None));
        assert!(!c.take_over && !c.discard_local_log);

        let c = get(
            &["--object-store=az://box/p", "--local-bytes", "1000"],
            &[
                ("NWDB_STORE_CACHE_BYTES", "77"),
                ("NWDB_TAKE_OVER", "1"),
                ("NWDB_LOCAL_BYTES", "5"),
            ],
        )
        .unwrap();
        assert_eq!(c.object_store.as_deref(), Some("az://box/p"));
        assert_eq!(c.local_bytes, Some(1000), "the flag wins");
        assert_eq!(c.store_cache_bytes, Some(77));
        assert!(c.take_over && !c.discard_local_log);

        let c = get(&[], &[("NWDB_OBJECT_STORE", "memory://")]).unwrap();
        assert_eq!(c.object_store.as_deref(), Some("memory://"));
        // An empty variable is unset.
        assert_eq!(
            get(&[], &[("NWDB_OBJECT_STORE", "")]).unwrap().object_store,
            None
        );

        for bad in ["", "-1", "1k", "1.5", " 1", "99999999999999999999999"] {
            assert!(
                get(&["--object-store=memory://", "--local-bytes", bad], &[]).is_err(),
                "`{bad}`"
            );
        }
        assert!(get(&["--object-store"], &[]).is_err());
        assert!(get(&["--object-store="], &[]).is_err());
        assert!(get(&["--take-over=1", "--object-store=memory://"], &[]).is_err());
    }

    #[test]
    fn graph_max_spans_flag_and_variable() {
        let get = |args: &[&str], env: &[(&str, &str)]| match run(args, env) {
            Ok(Command::Run(c)) => Ok(c.graph_max_spans),
            Ok(_) => panic!(),
            Err(e) => Err(e),
        };
        assert_eq!(get(&[], &[]), Ok(None));
        assert_eq!(get(&[], &[("NWDB_GRAPH_MAX_SPANS", "7")]), Ok(Some(7)));
        assert_eq!(
            get(&["--graph-max-spans=9"], &[("NWDB_GRAPH_MAX_SPANS", "7")]),
            Ok(Some(9))
        );
        assert!(get(&["--graph-max-spans", "-1"], &[]).is_err());
        assert!(get(&[], &[("NWDB_GRAPH_MAX_SPANS", "1k")]).is_err());
        assert!(get(&["--graph-max-spans=0"], &[]).is_err());
        assert!(get(&[], &[("NWDB_GRAPH_MAX_SPANS", "0")]).is_err());
    }

    #[test]
    fn bucket_options_without_a_bucket_are_errors() {
        for args in [
            &["--local-bytes", "1"][..],
            &["--store-cache-bytes", "1"],
            &["--take-over"],
            &["--discard-local-log"],
        ] {
            let e = run(args, &[]).unwrap_err();
            assert!(e.contains("needs --object-store"), "{args:?}: {e}");
        }
        for (var, v) in [
            ("NWDB_LOCAL_BYTES", "1"),
            ("NWDB_STORE_CACHE_BYTES", "1"),
            ("NWDB_TAKE_OVER", "1"),
        ] {
            assert!(run(&[], &[(var, v)]).is_err(), "{var}");
        }
        // A variable that says no is not "given".
        assert!(run(&[], &[("NWDB_TAKE_OVER", "0")]).is_ok());
    }

    #[test]
    fn discard_local_log_is_never_read_from_the_environment() {
        let env = [
            ("NWDB_DISCARD_LOCAL_LOG", "1"),
            ("DISCARD_LOCAL_LOG", "1"),
            ("NWDB_OBJECT_STORE", "memory://"),
        ];
        let Ok(Command::Run(c)) = run(&[], &env) else {
            panic!()
        };
        assert!(!c.discard_local_log);
        let Ok(Command::Run(c)) = run(&["--discard-local-log"], &env) else {
            panic!()
        };
        assert!(c.discard_local_log);
        // The variable alone, without a bucket, is not an error either.
        assert!(run(&[], &[("NWDB_DISCARD_LOCAL_LOG", "1")]).is_ok());
    }
}
