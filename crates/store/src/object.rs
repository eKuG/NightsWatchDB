//! [`Remote`] over the `object_store` crate.

use std::io;
use std::ops::Range;
use std::path::Path as FsPath;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::StreamExt;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, PutPayload, WriteMultipart};
use url::Url;

use crate::runtime::call;
use crate::{Created, Listed, Remote};

/// Largest file sent in one request.
const SINGLE_PUT_MAX: u64 = 16 << 20;
/// Size of one part of a multipart upload.
const PART_SIZE: usize = 8 << 20;
/// Parts in flight at once.
const PART_CONCURRENCY: usize = 4;

/// Request timeout of the client for everything except uploads.
const REQUEST_TIMEOUT: &str = "30s";
/// Request timeout of the upload client: a part of a big file on a slow link.
const UPLOAD_REQUEST_TIMEOUT: &str = "300s";
/// How long the crate keeps retrying one request. Its own default is three
/// minutes, which would hold a flush (and the locks around it) for that long.
#[cfg(feature = "cloud")]
const RETRY_BUDGET: Duration = Duration::from_secs(20);

/// Overall deadline of a call that moves little data: the longest request
/// (30 s) plus the retry budget plus slack.
const DEADLINE: Duration = Duration::from_secs(90);
/// Overall deadline of an upload.
const UPLOAD_DEADLINE: Duration = Duration::from_secs(1800);

/// A store opened from a URL.
///
/// Uploads go through a client with a long request timeout, everything else
/// through one with a short timeout and retry budget. For stores that have no
/// server behind them (`memory://`, `file://`) both are the same object, so a
/// write through one is visible through the other.
pub struct ObjectRemote {
    reads: Arc<dyn ObjectStore>,
    uploads: Arc<dyn ObjectStore>,
    /// Where the URL points inside the store; every key is under it.
    base: Path,
    deadline: Duration,
    upload_deadline: Duration,
}

impl ObjectRemote {
    /// Opens `url` (`az://container/prefix`, `s3://bucket/prefix`,
    /// `gs://bucket/prefix`, `file:///dir`, `memory://`) with `options`.
    ///
    /// Option keys are those of the `object_store` crate, matched without
    /// regard to case; a key it does not know is ignored. Credentials come
    /// from the options only: this function does not read the environment
    /// (see [`from_env`](Self::from_env)). The options of the two clients that
    /// this type sets itself (`timeout`) override the ones given.
    pub fn new<I, K, V>(url: &str, options: I) -> io::Result<Self>
    where
        I: IntoIterator<Item = (K, V)>,
        K: AsRef<str>,
        V: Into<String>,
    {
        let options: Vec<(String, String)> = options
            .into_iter()
            .map(|(k, v)| (k.as_ref().to_string(), v.into()))
            .collect();
        let url = Url::parse(url).map_err(|e| invalid(format!("bad object store URL: {e}")))?;
        let (reads, base) = open(&url, &options, REQUEST_TIMEOUT)?;
        let uploads = if shares_state(&url) {
            Arc::clone(&reads)
        } else {
            open(&url, &options, UPLOAD_REQUEST_TIMEOUT)?.0
        };
        Ok(Self {
            reads,
            uploads,
            base,
            deadline: DEADLINE,
            upload_deadline: UPLOAD_DEADLINE,
        })
    }

    /// Opens `url` with the provider variables of the environment (names that
    /// start with `AZURE_`, `AWS_` or `GOOGLE_`, the prefixes the crate's own
    /// environment readers use) as options. The crate does not read the
    /// environment when it opens a store from a URL, and it matches option
    /// keys without regard to case and with short aliases, so passing every
    /// variable would let an unrelated `TIMEOUT` or `ENDPOINT` change the client.
    pub fn from_env(url: &str) -> io::Result<Self> {
        Self::new(url, provider_options(std::env::vars()))
    }

    /// Changes the overall deadlines: for calls that move little data, and for
    /// uploads.
    pub fn set_deadlines(&mut self, deadline: Duration, upload_deadline: Duration) {
        self.deadline = deadline;
        self.upload_deadline = upload_deadline;
    }

    /// The path of `key` under the URL's prefix.
    fn path(&self, key: &str) -> io::Result<Path> {
        let key = Path::parse(key).map_err(|e| invalid(format!("bad key {key:?}: {e}")))?;
        Ok(self.base.parts().chain(key.parts()).collect())
    }
}

/// The variables of `vars` that belong to a storage provider.
fn provider_options(vars: impl IntoIterator<Item = (String, String)>) -> Vec<(String, String)> {
    vars.into_iter()
        .filter(|(k, _)| {
            ["AZURE_", "AWS_", "GOOGLE_"]
                .iter()
                .any(|p| k.starts_with(p))
        })
        .collect()
}

fn invalid(msg: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, msg)
}

/// Stores where a second client would be a second, separate store (or, for a
/// directory, pointless).
fn shares_state(url: &Url) -> bool {
    matches!(url.scheme(), "memory" | "file")
}

fn open(
    url: &Url,
    options: &[(String, String)],
    timeout: &str,
) -> io::Result<(Arc<dyn ObjectStore>, Path)> {
    let options = options
        .iter()
        .cloned()
        .chain([("timeout".to_string(), timeout.to_string())]);
    #[cfg(feature = "cloud")]
    {
        use object_store::ObjectStoreScheme::{AmazonS3, GoogleCloudStorage, MicrosoftAzure};
        let (scheme, rest) =
            object_store::ObjectStoreScheme::parse(url).map_err(|e| to_io(e.into()))?;
        let retry = object_store::RetryConfig {
            max_retries: 10,
            retry_timeout: RETRY_BUDGET,
            ..Default::default()
        };
        macro_rules! cloud {
            ($builder:ty) => {{
                let builder = options.fold(
                    <$builder>::new()
                        .with_url(url.to_string())
                        .with_retry(retry),
                    |b, (k, v)| match k.to_ascii_lowercase().parse() {
                        Ok(k) => b.with_config(k, v),
                        Err(_) => b,
                    },
                );
                Arc::new(builder.build().map_err(to_io)?) as Arc<dyn ObjectStore>
            }};
        }
        let store = match scheme {
            MicrosoftAzure => cloud!(object_store::azure::MicrosoftAzureBuilder),
            AmazonS3 => cloud!(object_store::aws::AmazonS3Builder),
            GoogleCloudStorage => cloud!(object_store::gcp::GoogleCloudStorageBuilder),
            _ => {
                let (store, path) = object_store::parse_url_opts(url, options).map_err(to_io)?;
                return Ok((Arc::from(store), path));
            }
        };
        Ok((store, rest))
    }
    #[cfg(not(feature = "cloud"))]
    {
        let (store, path) = object_store::parse_url_opts(url, options).map_err(to_io)?;
        Ok((Arc::from(store), path))
    }
}

/// An `io::Error` of the kind the failure deserves. Only the store's own "not
/// found" answer is `NotFound`. An I/O error somewhere in the chain of causes
/// keeps its kind (a timeout stays a timeout), except the two kinds that
/// readers take to mean damage: a connection cut off in the middle of a body is
/// a failure to reach the store, not a part that ends early.
fn to_io(e: object_store::Error) -> io::Error {
    use std::error::Error;
    let kind = match &e {
        object_store::Error::NotFound { .. } => io::ErrorKind::NotFound,
        object_store::Error::AlreadyExists { .. } => io::ErrorKind::AlreadyExists,
        _ => {
            let mut cause = e.source();
            let mut kind = io::ErrorKind::Other;
            while let Some(c) = cause {
                if let Some(io) = c.downcast_ref::<io::Error>() {
                    kind = match io.kind() {
                        io::ErrorKind::UnexpectedEof | io::ErrorKind::NotFound => {
                            io::ErrorKind::Other
                        }
                        k => k,
                    };
                    break;
                }
                cause = c.source();
            }
            kind
        }
    };
    io::Error::new(kind, e)
}

fn short(what: &str, key: &str, got: usize, want: u64) -> io::Error {
    io::Error::new(
        io::ErrorKind::UnexpectedEof,
        format!("{what} of {key}: the store returned {got} bytes, expected {want}"),
    )
}

impl Remote for ObjectRemote {
    fn put_file(&self, key: &str, file: &FsPath) -> io::Result<()> {
        let path = self.path(key)?;
        let store = Arc::clone(&self.uploads);
        let file = file.to_path_buf();
        call(self.upload_deadline, async move {
            let size = std::fs::metadata(&file)?.len();
            if size <= SINGLE_PUT_MAX {
                let bytes = tokio::task::spawn_blocking(move || std::fs::read(file))
                    .await
                    .map_err(io::Error::other)??;
                store
                    .put(&path, PutPayload::from(bytes))
                    .await
                    .map_err(to_io)?;
                return Ok(());
            }
            upload_multipart(store, &path, file).await
        })
    }

    fn put_if_absent(&self, key: &str, bytes: &[u8]) -> io::Result<Created> {
        let path = self.path(key)?;
        let store = Arc::clone(&self.reads);
        let payload = PutPayload::from(bytes.to_vec());
        call(self.deadline, async move {
            match store.put_opts(&path, payload, PutMode::Create.into()).await {
                Ok(_) => Ok(Created::Created),
                // Azure answers 409 or 412 depending on the service and the
                // emulator; the crate reports both as one of these two.
                Err(
                    object_store::Error::AlreadyExists { .. }
                    | object_store::Error::Precondition { .. },
                ) => Ok(Created::Exists),
                Err(e) => Err(to_io(e)),
            }
        })
    }

    fn get(&self, key: &str) -> io::Result<Option<Vec<u8>>> {
        let path = self.path(key)?;
        let store = Arc::clone(&self.reads);
        call(self.deadline, async move {
            match store.get(&path).await {
                Ok(r) => Ok(Some(r.bytes().await.map_err(to_io)?.to_vec())),
                Err(object_store::Error::NotFound { .. }) => Ok(None),
                Err(e) => Err(to_io(e)),
            }
        })
    }

    fn get_range(&self, key: &str, range: Range<u64>) -> io::Result<Bytes> {
        let path = self.path(key)?;
        let store = Arc::clone(&self.reads);
        let want = range.end - range.start;
        let name = key.to_string();
        call(self.deadline, async move {
            let bytes = store.get_range(&path, range).await.map_err(to_io)?;
            if bytes.len() as u64 != want {
                return Err(short("range", &name, bytes.len(), want));
            }
            Ok(bytes)
        })
    }

    fn get_ranges(&self, key: &str, ranges: &[Range<u64>]) -> io::Result<Vec<Bytes>> {
        let path = self.path(key)?;
        let store = Arc::clone(&self.reads);
        let ranges = ranges.to_vec();
        let name = key.to_string();
        call(self.deadline, async move {
            let got = store.get_ranges(&path, &ranges).await.map_err(to_io)?;
            if got.len() != ranges.len() {
                return Err(short("ranges", &name, got.len(), ranges.len() as u64));
            }
            for (bytes, range) in got.iter().zip(&ranges) {
                let want = range.end - range.start;
                if bytes.len() as u64 != want {
                    return Err(short("range", &name, bytes.len(), want));
                }
            }
            Ok(got)
        })
    }

    fn list(&self, prefix: &str) -> io::Result<Vec<Listed>> {
        let under = self.path(prefix)?;
        let base = self.base.clone();
        let store = Arc::clone(&self.reads);
        call(self.deadline, async move {
            let prefix = (!under.as_ref().is_empty()).then_some(&under);
            let mut stream = store.list(prefix);
            let mut out = Vec::new();
            while let Some(meta) = stream.next().await {
                let meta = meta.map_err(to_io)?;
                let Some(rest) = meta.location.prefix_match(&base) else {
                    continue;
                };
                let key = rest.map(|p| p.as_ref().to_string()).collect::<Vec<_>>();
                out.push(Listed {
                    key: key.join("/"),
                    size: meta.size,
                });
            }
            // The crate does not promise an order.
            out.sort_by(|a, b| a.key.cmp(&b.key));
            Ok(out)
        })
    }

    fn delete(&self, keys: &[String]) -> io::Result<()> {
        let paths = keys
            .iter()
            .map(|k| self.path(k))
            .collect::<io::Result<Vec<_>>>()?;
        let store = Arc::clone(&self.reads);
        call(self.deadline, async move {
            let input = futures::stream::iter(paths.into_iter().map(Ok)).boxed();
            let mut results = store.delete_stream(input);
            let mut first = None;
            // Drain the whole stream: the deletes after a failed one still run.
            while let Some(r) = results.next().await {
                match r {
                    Ok(_) | Err(object_store::Error::NotFound { .. }) => {}
                    Err(e) => {
                        first.get_or_insert(e);
                    }
                }
            }
            first.map_or(Ok(()), |e| Err(to_io(e)))
        })
    }
}

/// Sends `file` as a multipart upload, reading it a part at a time. A failure
/// aborts the upload so the provider does not keep the parts.
async fn upload_multipart(
    store: Arc<dyn ObjectStore>,
    path: &Path,
    file: std::path::PathBuf,
) -> io::Result<()> {
    use std::io::Read;
    let upload = store.put_multipart(path).await.map_err(to_io)?;
    let mut write = WriteMultipart::new_with_chunk_size(upload, PART_SIZE);
    let mut file = std::fs::File::open(file)?;
    let result: io::Result<()> = async {
        loop {
            let (back, chunk) = tokio::task::spawn_blocking(move || {
                let mut buf = vec![0u8; PART_SIZE];
                let mut filled = 0;
                while filled < buf.len() {
                    match file.read(&mut buf[filled..]) {
                        Ok(0) => break,
                        Ok(n) => filled += n,
                        Err(e) => return (file, Err(e)),
                    }
                }
                buf.truncate(filled);
                (file, Ok(buf))
            })
            .await
            .map_err(io::Error::other)?;
            file = back;
            let chunk = chunk?;
            if chunk.is_empty() {
                return Ok(());
            }
            write
                .wait_for_capacity(PART_CONCURRENCY)
                .await
                .map_err(to_io)?;
            write.put(Bytes::from(chunk));
        }
    }
    .await;
    match result {
        Ok(()) => write.finish().await.map(|_| ()).map_err(to_io),
        Err(e) => {
            let _ = write.abort().await;
            Err(e)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::provider_options;

    #[test]
    fn only_provider_variables_become_options() {
        let env = [
            ("TIMEOUT", "1ms"),
            ("ENDPOINT", "http://wrong"),
            ("TOKEN", "x"),
            ("PROXY_URL", "http://p"),
            ("REGION", "nowhere"),
            ("AZURE_STORAGE_ACCOUNT_NAME", "acct"),
            ("AWS_ACCESS_KEY_ID", "id"),
            ("GOOGLE_SERVICE_ACCOUNT", "sa"),
            ("AZURITE_BLOB_STORAGE_URL", "http://e"),
        ]
        .map(|(k, v)| (k.to_string(), v.to_string()));
        let keys: Vec<String> = provider_options(env).into_iter().map(|(k, _)| k).collect();
        assert_eq!(
            keys,
            [
                "AZURE_STORAGE_ACCOUNT_NAME",
                "AWS_ACCESS_KEY_ID",
                "GOOGLE_SERVICE_ACCOUNT"
            ]
        );
    }
}
