//! Opens the object store named by `--object-store` and describes it for the
//! log without printing anything secret.

use crate::config::Config;
use nwdb_engine::StoreOptions;
use nwdb_store::ObjectRemote;
use std::sync::Arc;

/// The URL with its scheme, container and prefix only: no user info, no query
/// string and no fragment, which is where credentials sit.
pub fn redact_url(url: &str) -> String {
    let Some((scheme, rest)) = url.split_once("://") else {
        return "(not a URL)".to_owned();
    };
    let rest = rest.split(['?', '#']).next().unwrap_or("");
    let (authority, path) = match rest.find('/') {
        Some(i) => rest.split_at(i),
        None => (rest, ""),
    };
    let host = authority.rsplit_once('@').map_or(authority, |(_, h)| h);
    format!("{scheme}://{host}{path}")
}

/// The engine's bucket settings for `config`, or `None` in local mode. The
/// schemes that need the cloud clients are refused, naming the cargo feature,
/// in a build that does not have them.
pub fn store_options(config: &Config) -> Result<Option<StoreOptions>, String> {
    let Some(url) = &config.object_store else {
        return Ok(None);
    };
    let scheme = url.split_once("://").map_or("", |(s, _)| s);
    if !cfg!(feature = "object-store") && !matches!(scheme, "file" | "memory") {
        return Err(format!(
            "this build cannot use `{scheme}://` object stores: only file:// and memory:// \
             work without the `object-store` cargo feature"
        ));
    }
    let remote = ObjectRemote::from_env(url)
        .map_err(|e| format!("cannot open the object store {}: {e}", redact_url(url)))?;
    let mut options = StoreOptions::new(Arc::new(remote));
    options.take_over = config.take_over;
    options.discard_local_log = config.discard_local_log;
    if let Some(n) = config.local_bytes {
        options.local_bytes = n;
    }
    if let Some(n) = config.store_cache_bytes {
        options.cache_bytes = n;
    }
    Ok(Some(options))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn urls_are_printed_without_secrets() {
        for (url, want) in [
            ("az://box/prefix/a", "az://box/prefix/a"),
            ("az://box", "az://box"),
            ("az://box/p?sig=SECRET&se=1", "az://box/p"),
            ("s3://bucket/p#frag", "s3://bucket/p"),
            (
                "https://user:SECRET@acct.blob.core.windows.net/box/p?sv=1",
                "https://acct.blob.core.windows.net/box/p",
            ),
            ("https://SECRET@host", "https://host"),
            ("file:///var/tmp/x", "file:///var/tmp/x"),
            ("memory://", "memory://"),
            ("SECRET-without-scheme", "(not a URL)"),
        ] {
            assert_eq!(redact_url(url), want, "{url}");
            assert!(!redact_url(url).contains("SECRET"));
        }
    }

    fn config(url: &str) -> Config {
        let args = ["--object-store", url].map(std::ffi::OsString::from);
        match crate::config::parse(args, |_| None) {
            Ok(crate::config::Command::Run(c)) => c,
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn local_mode_has_no_store_and_sizes_reach_the_engine() {
        let mut c = config("memory://");
        c.local_bytes = Some(123);
        c.store_cache_bytes = Some(456);
        c.take_over = true;
        let o = store_options(&c).unwrap().unwrap();
        assert_eq!((o.local_bytes, o.cache_bytes), (123, 456));
        assert!(o.take_over && !o.discard_local_log);
        c.object_store = None;
        assert!(store_options(&c).unwrap().is_none());
    }

    #[cfg(not(feature = "object-store"))]
    #[test]
    fn cloud_schemes_name_the_feature_when_it_is_missing() {
        for url in ["az://b/p", "s3://b/p", "gs://b/p"] {
            let e = store_options(&config(url)).err().unwrap();
            assert!(e.contains("object-store"), "{e}");
        }
        assert!(store_options(&config("file:///tmp")).is_ok());
    }

    #[cfg(feature = "object-store")]
    #[test]
    fn a_cloud_url_that_cannot_be_opened_does_not_print_its_query() {
        let e = store_options(&config("az://box/p?sig=SECRET")).err();
        if let Some(e) = e {
            assert!(!e.contains("SECRET"), "{e}");
        }
    }
}
