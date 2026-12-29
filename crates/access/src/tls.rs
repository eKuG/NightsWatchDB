//! The server side of TLS: one configuration for each listener, the handshake
//! and the socket the listeners read and write.

use crate::{Listener, TlsFiles};
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, PrivateKeyDer};
use std::io::{self, IoSlice};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio_rustls::rustls::crypto::aws_lc_rs;
use tokio_rustls::rustls::{self, ServerConfig, version};

/// How long a client has for the handshake.
const HANDSHAKE: Duration = Duration::from_secs(10);

/// The configurations of the listeners. They differ in ALPN only.
pub(crate) struct Configs([Arc<ServerConfig>; 3]);

impl Configs {
    /// From the content of the two files. An error names the file and never
    /// quotes it.
    pub(crate) fn new(files: &TlsFiles, cert: &[u8], key: &[u8]) -> Result<Self, String> {
        let cert_file = format!("certificate {}", files.cert.display());
        let key_file = format!("key {}", files.key.display());
        // The errors of the PEM reader quote lines of the file, so they are
        // not passed on.
        let chain = CertificateDer::pem_slice_iter(cert)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| format!("{cert_file}: not valid PEM"))?;
        if chain.is_empty() {
            return Err(format!("{cert_file}: no certificate in it"));
        }
        let key = PrivateKeyDer::from_pem_slice(key)
            .map_err(|_| format!("{key_file}: no PEM private key in it"))?;
        let config = |alpn: Option<&[u8]>| -> Result<Arc<ServerConfig>, rustls::Error> {
            let mut config =
                ServerConfig::builder_with_provider(Arc::new(aws_lc_rs::default_provider()))
                    .with_protocol_versions(&[&version::TLS13, &version::TLS12])?
                    .with_no_client_auth()
                    .with_single_cert(chain.clone(), key.clone_key())?;
            config.alpn_protocols = alpn.into_iter().map(<[u8]>::to_vec).collect();
            Ok(Arc::new(config))
        };
        let all = || -> Result<[Arc<ServerConfig>; 3], rustls::Error> {
            Ok([
                config(Some(b"h2"))?,
                config(Some(b"http/1.1"))?,
                config(None)?,
            ])
        };
        all().map(Self).map_err(|e| match e {
            rustls::Error::InvalidCertificate(_) => format!("{cert_file}: {e}"),
            _ => format!("{key_file}: {e}"),
        })
    }

    pub(crate) fn of(&self, listener: Listener) -> Arc<ServerConfig> {
        self.0[listener as usize].clone()
    }
}

/// The handshake of one connection, at most [`HANDSHAKE`] long.
pub(crate) async fn handshake(
    config: Arc<ServerConfig>,
    sock: TcpStream,
    listener: Listener,
) -> io::Result<Io> {
    let accept = tokio_rustls::TlsAcceptor::from(config).accept(sock);
    let stream = tokio::time::timeout(HANDSHAKE, accept)
        .await
        .map_err(|_| {
            io::Error::new(io::ErrorKind::TimedOut, "the TLS handshake took too long")
        })??;
    // A client that offers no ALPN at all gets through the handshake, and
    // gRPC needs HTTP/2.
    if listener == Listener::Otlp && stream.get_ref().1.alpn_protocol() != Some(b"h2") {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "the client did not ask for HTTP/2",
        ));
    }
    Ok(Io::Tls(Box::new(stream)))
}

/// The socket of a connection, with TLS or without. It forwards every method
/// of `AsyncRead` and `AsyncWrite`.
pub enum Io {
    /// Plain TCP.
    Plain(TcpStream),
    /// TLS over TCP.
    Tls(Box<tokio_rustls::server::TlsStream<TcpStream>>),
}

/// Calls a method on whichever stream it is.
macro_rules! forward {
    ($self:ident, $method:ident $(, $arg:expr)*) => {
        match $self.get_mut() {
            Io::Plain(s) => Pin::new(s).$method($($arg),*),
            Io::Tls(s) => Pin::new(s).$method($($arg),*),
        }
    };
}

impl AsyncRead for Io {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        forward!(self, poll_read, cx, buf)
    }
}

impl AsyncWrite for Io {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        forward!(self, poll_write, cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        forward!(self, poll_flush, cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        forward!(self, poll_shutdown, cx)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        forward!(self, poll_write_vectored, cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        match self {
            Io::Plain(s) => s.is_write_vectored(),
            Io::Tls(s) => s.is_write_vectored(),
        }
    }
}
