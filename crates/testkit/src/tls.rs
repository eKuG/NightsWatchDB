//! A self-signed certificate and a client that trusts it, for tests of the
//! listeners. The certificate is made with the `openssl` command.

use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, ServerName};
use std::io;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;
use tokio_rustls::rustls::crypto::aws_lc_rs;
use tokio_rustls::rustls::{ClientConfig, RootCertStore};

/// The two files of a certificate.
pub struct Certificate {
    /// The certificate, PEM.
    pub cert: PathBuf,
    /// Its private key, PEM.
    pub key: PathBuf,
}

/// A self-signed certificate for localhost and 127.0.0.1, made with the
/// `openssl` command. `stem` names the two files in `dir`.
pub fn certificate(dir: &Path, stem: &str) -> Certificate {
    let config = dir.join(format!("{stem}.cnf"));
    let made = Certificate {
        cert: dir.join(format!("{stem}.crt")),
        key: dir.join(format!("{stem}.key")),
    };
    // `CA:FALSE` matters: a certificate authority's certificate is refused
    // as a server's.
    std::fs::write(
        &config,
        "[req]\ndistinguished_name = dn\nx509_extensions = ext\nprompt = no\n\
         [dn]\nCN = localhost\n\
         [ext]\nbasicConstraints = critical,CA:FALSE\n\
         subjectAltName = DNS:localhost,IP:127.0.0.1\n",
    )
    .expect("write the openssl configuration");
    let out = Command::new("openssl")
        .args(["req", "-x509", "-newkey", "ec", "-pkeyopt"])
        .args(["ec_paramgen_curve:prime256v1", "-nodes", "-days", "2"])
        .arg("-config")
        .arg(&config)
        .arg("-keyout")
        .arg(&made.key)
        .arg("-out")
        .arg(&made.cert)
        .output()
        .expect("run openssl");
    assert!(
        out.status.success(),
        "openssl: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    made
}

/// A client that trusts only `cert`.
pub fn connector(cert: &Path, alpn: &[&[u8]]) -> TlsConnector {
    let pem = std::fs::read(cert).expect("read the certificate");
    let mut roots = RootCertStore::empty();
    for der in CertificateDer::pem_slice_iter(&pem) {
        roots
            .add(der.expect("a PEM certificate"))
            .expect("a usable certificate");
    }
    let mut config = ClientConfig::builder_with_provider(Arc::new(aws_lc_rs::default_provider()))
        .with_safe_default_protocol_versions()
        .expect("the default versions")
        .with_root_certificates(roots)
        .with_no_client_auth();
    config.alpn_protocols = alpn.iter().map(|a| a.to_vec()).collect();
    TlsConnector::from(Arc::new(config))
}

/// Connects as `localhost`.
pub async fn connect(
    addr: SocketAddr,
    cert: &Path,
    alpn: &[&[u8]],
) -> io::Result<tokio_rustls::client::TlsStream<TcpStream>> {
    let sock = TcpStream::connect(addr).await?;
    let name = ServerName::try_from("localhost").expect("a valid name");
    connector(cert, alpn).connect(name, sock).await
}
