//! A raw protocol client for the tests: it writes and reads the messages itself.

use std::net::SocketAddr;
use std::path::Path;
use std::time::Duration;

use nwdb_testkit::tls::connector;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio_rustls::client::TlsStream;
use tokio_rustls::rustls::pki_types::ServerName;

/// How long a single read may wait before the test fails instead of hanging.
const READ_LIMIT: Duration = Duration::from_secs(30);

#[derive(Debug, Clone)]
pub struct Msg {
    pub tag: u8,
    pub body: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Field {
    pub name: String,
    pub oid: u32,
    pub size: i16,
    pub format: i16,
}

pub type Row = Vec<Option<Vec<u8>>>;

/// The messages up to and including a ReadyForQuery.
#[derive(Debug, Clone, Default)]
pub struct Reply {
    pub msgs: Vec<Msg>,
}

/// One result set of a reply.
#[derive(Debug, Clone)]
pub struct Set {
    pub fields: Vec<Field>,
    pub rows: Vec<Row>,
    pub tag: String,
}

fn cstr(b: &[u8]) -> (String, &[u8]) {
    let n = b.iter().position(|c| *c == 0).unwrap_or(b.len());
    (
        String::from_utf8_lossy(&b[..n]).into_owned(),
        &b[(n + 1).min(b.len())..],
    )
}

pub fn fields_of(body: &[u8]) -> Vec<Field> {
    let n = i16::from_be_bytes([body[0], body[1]]) as usize;
    let mut rest = &body[2..];
    let mut out = vec![];
    for _ in 0..n {
        let (name, r) = cstr(rest);
        out.push(Field {
            name,
            oid: u32::from_be_bytes(r[6..10].try_into().unwrap()),
            size: i16::from_be_bytes(r[10..12].try_into().unwrap()),
            format: i16::from_be_bytes(r[16..18].try_into().unwrap()),
        });
        rest = &r[18..];
    }
    out
}

pub fn row_of(body: &[u8]) -> Row {
    let n = i16::from_be_bytes([body[0], body[1]]) as usize;
    let mut rest = &body[2..];
    let mut out = vec![];
    for _ in 0..n {
        let len = i32::from_be_bytes(rest[..4].try_into().unwrap());
        rest = &rest[4..];
        if len < 0 {
            out.push(None);
        } else {
            out.push(Some(rest[..len as usize].to_vec()));
            rest = &rest[len as usize..];
        }
    }
    out
}

/// `(severity, code, message)` of an ErrorResponse or NoticeResponse body.
pub fn problem_of(body: &[u8]) -> (String, String, String) {
    let (mut sev, mut code, mut msg) = (String::new(), String::new(), String::new());
    let mut rest = body;
    while !rest.is_empty() && rest[0] != 0 {
        let field = rest[0];
        let (v, r) = cstr(&rest[1..]);
        match field {
            b'S' => sev = v,
            b'C' => code = v,
            b'M' => msg = v,
            _ => {}
        }
        rest = r;
    }
    (sev, code, msg)
}

pub fn text(cell: &Option<Vec<u8>>) -> Option<String> {
    cell.as_ref()
        .map(|b| String::from_utf8_lossy(b).into_owned())
}

impl Reply {
    pub fn tags(&self) -> String {
        self.msgs.iter().map(|m| m.tag as char).collect()
    }

    /// All data rows as text.
    pub fn rows(&self) -> Vec<Vec<Option<String>>> {
        self.msgs
            .iter()
            .filter(|m| m.tag == b'D')
            .map(|m| row_of(&m.body).iter().map(text).collect())
            .collect()
    }

    /// The first column of every row, NULL as `NULL`.
    pub fn first_column(&self) -> Vec<String> {
        self.rows()
            .into_iter()
            .map(|r| r[0].clone().unwrap_or_else(|| "NULL".into()))
            .collect()
    }

    pub fn errors(&self) -> Vec<(String, String)> {
        self.msgs
            .iter()
            .filter(|m| m.tag == b'E')
            .map(|m| {
                let (_, c, m) = problem_of(&m.body);
                (c, m)
            })
            .collect()
    }

    /// The code of the first error.
    pub fn code(&self) -> Option<String> {
        self.errors().first().map(|e| e.0.clone())
    }

    pub fn error_message(&self) -> String {
        self.errors()
            .first()
            .map(|e| e.1.clone())
            .unwrap_or_default()
    }

    /// `(code, message)` of every NoticeResponse.
    pub fn notices(&self) -> Vec<(String, String)> {
        self.msgs
            .iter()
            .filter(|m| m.tag == b'N')
            .map(|m| {
                let (_, c, m) = problem_of(&m.body);
                (c, m)
            })
            .collect()
    }

    /// The transaction status byte of the final ReadyForQuery.
    pub fn status(&self) -> u8 {
        let z = self.msgs.iter().rev().find(|m| m.tag == b'Z').expect("Z");
        z.body[0]
    }

    pub fn fields(&self) -> Vec<Field> {
        self.msgs
            .iter()
            .find(|m| m.tag == b'T')
            .map(|m| fields_of(&m.body))
            .unwrap_or_default()
    }

    /// The command tags (CommandComplete) in order.
    pub fn command_tags(&self) -> Vec<String> {
        self.msgs
            .iter()
            .filter(|m| m.tag == b'C')
            .map(|m| cstr(&m.body).0)
            .collect()
    }

    /// The result sets: each ends with a CommandComplete or PortalSuspended.
    pub fn sets(&self) -> Vec<Set> {
        let mut out = vec![];
        let (mut fields, mut rows) = (vec![], vec![]);
        for m in &self.msgs {
            match m.tag {
                b'T' => fields = fields_of(&m.body),
                b'D' => rows.push(row_of(&m.body)),
                b'C' | b's' => out.push(Set {
                    fields: std::mem::take(&mut fields),
                    rows: std::mem::take(&mut rows),
                    tag: if m.tag == b's' {
                        "suspended".into()
                    } else {
                        cstr(&m.body).0
                    },
                }),
                _ => {}
            }
        }
        out
    }

    pub fn parameter_oids(&self) -> Vec<u32> {
        let m = self.msgs.iter().find(|m| m.tag == b't').expect("t");
        let n = i16::from_be_bytes([m.body[0], m.body[1]]) as usize;
        (0..n)
            .map(|i| u32::from_be_bytes(m.body[2 + i * 4..6 + i * 4].try_into().unwrap()))
            .collect()
    }
}

pub struct Client {
    rd: BufReader<Box<dyn AsyncRead + Send + Unpin>>,
    wr: Box<dyn AsyncWrite + Send + Unpin>,
    pub pid: i32,
    pub key: Vec<u8>,
    /// ParameterStatus values from start-up.
    pub params: Vec<(String, String)>,
}

pub fn startup_packet(params: &[(&str, &str)]) -> Vec<u8> {
    let mut body = 196608i32.to_be_bytes().to_vec();
    for (k, v) in params {
        body.extend(k.as_bytes());
        body.push(0);
        body.extend(v.as_bytes());
        body.push(0);
    }
    body.push(0);
    let mut m = ((body.len() + 4) as i32).to_be_bytes().to_vec();
    m.extend(body);
    m
}

pub const SSL_REQUEST: [u8; 8] = [0, 0, 0, 8, 0x04, 0xd2, 0x16, 0x2f];
pub const GSS_REQUEST: [u8; 8] = [0, 0, 0, 8, 0x04, 0xd2, 0x16, 0x30];

pub fn frame(tag: u8, body: &[u8]) -> Vec<u8> {
    let mut v = vec![tag];
    v.extend(((body.len() + 4) as i32).to_be_bytes());
    v.extend(body);
    v
}

pub fn password_message(password: &str) -> Vec<u8> {
    let mut b = password.as_bytes().to_vec();
    b.push(0);
    frame(b'p', &b)
}

/// An SSLRequest, which must be answered `S`, and the handshake with a client that trusts `cert`.
pub async fn tls_stream(sock: TcpStream, cert: &Path) -> TlsStream<TcpStream> {
    let mut sock = sock;
    sock.write_all(&SSL_REQUEST).await.unwrap();
    let mut s = [0u8; 1];
    sock.read_exact(&mut s).await.unwrap();
    assert_eq!(s[0], b'S', "SSLRequest is answered S");
    let name = ServerName::try_from("localhost").unwrap();
    connector(cert, &[]).connect(name, sock).await.unwrap()
}

pub fn q(sql: &str) -> Vec<u8> {
    let mut b = sql.as_bytes().to_vec();
    b.push(0);
    frame(b'Q', &b)
}

pub fn parse(name: &str, sql: &str, oids: &[u32]) -> Vec<u8> {
    let mut b = name.as_bytes().to_vec();
    b.push(0);
    b.extend(sql.as_bytes());
    b.push(0);
    b.extend((oids.len() as i16).to_be_bytes());
    for o in oids {
        b.extend(o.to_be_bytes());
    }
    frame(b'P', &b)
}

pub fn bind(
    portal: &str,
    stmt: &str,
    param_formats: &[i16],
    params: &[Option<&[u8]>],
    result_formats: &[i16],
) -> Vec<u8> {
    let mut b = portal.as_bytes().to_vec();
    b.push(0);
    b.extend(stmt.as_bytes());
    b.push(0);
    b.extend((param_formats.len() as i16).to_be_bytes());
    for f in param_formats {
        b.extend(f.to_be_bytes());
    }
    b.extend((params.len() as i16).to_be_bytes());
    for p in params {
        match p {
            None => b.extend((-1i32).to_be_bytes()),
            Some(v) => {
                b.extend((v.len() as i32).to_be_bytes());
                b.extend(*v);
            }
        }
    }
    b.extend((result_formats.len() as i16).to_be_bytes());
    for f in result_formats {
        b.extend(f.to_be_bytes());
    }
    frame(b'B', &b)
}

pub fn describe(kind: u8, name: &str) -> Vec<u8> {
    let mut b = vec![kind];
    b.extend(name.as_bytes());
    b.push(0);
    frame(b'D', &b)
}

pub fn execute(portal: &str, max_rows: i32) -> Vec<u8> {
    let mut b = portal.as_bytes().to_vec();
    b.push(0);
    b.extend(max_rows.to_be_bytes());
    frame(b'E', &b)
}

pub fn close(kind: u8, name: &str) -> Vec<u8> {
    let mut b = vec![kind];
    b.extend(name.as_bytes());
    b.push(0);
    frame(b'C', &b)
}

pub fn sync() -> Vec<u8> {
    frame(b'S', &[])
}

pub fn flush() -> Vec<u8> {
    frame(b'H', &[])
}

impl Client {
    /// Connect and start up; panics if the server refuses.
    pub async fn connect(addr: SocketAddr) -> Client {
        Self::open(addr, &[("user", "tester"), ("database", "nwdb")])
            .await
            .unwrap_or_else(|r| panic!("start-up refused: {:?}", r.errors()))
    }

    /// Connect after an SSLRequest (answered `N`) and start up; the refusal comes back as the reply.
    pub async fn open(addr: SocketAddr, params: &[(&str, &str)]) -> Result<Client, Reply> {
        Self::open_with(addr, params, None, None).await
    }

    /// Like `open`; with `tls` (the certificate to trust) inside TLS. A request for a password is
    /// answered with `password`, or with an empty one.
    pub async fn open_with(
        addr: SocketAddr,
        params: &[(&str, &str)],
        password: Option<&str>,
        tls: Option<&Path>,
    ) -> Result<Client, Reply> {
        let mut s = TcpStream::connect(addr).await.expect("connect");
        let (rd, wr): (
            Box<dyn AsyncRead + Send + Unpin>,
            Box<dyn AsyncWrite + Send + Unpin>,
        ) = if let Some(cert) = tls {
            let (rd, wr) = tokio::io::split(tls_stream(s, cert).await);
            (Box::new(rd), Box::new(wr))
        } else {
            s.write_all(&SSL_REQUEST).await.unwrap();
            let mut n = [0u8; 1];
            s.read_exact(&mut n).await.unwrap();
            assert_eq!(n[0], b'N', "SSLRequest is answered N");
            let (rd, wr) = s.into_split();
            (Box::new(rd), Box::new(wr))
        };
        let mut c = Client {
            rd: BufReader::new(rd),
            wr,
            pid: 0,
            key: vec![],
            params: vec![],
        };
        c.send_raw(&startup_packet(params)).await;
        let mut first = c.try_read().await;
        // AuthenticationCleartextPassword.
        if first
            .as_ref()
            .is_some_and(|m| m.tag == b'R' && m.body == 3i32.to_be_bytes())
        {
            c.send_raw(&password_message(password.unwrap_or(""))).await;
            first = c.try_read().await;
        }
        let mut reply = Reply {
            msgs: first.into_iter().collect(),
        };
        if reply.msgs.first().is_some_and(|m| m.tag == b'R') {
            reply.msgs.extend(c.until_ready_or_eof().await.msgs);
        }
        if reply.msgs.iter().any(|m| m.tag == b'E') || !reply.msgs.iter().any(|m| m.tag == b'Z') {
            return Err(reply);
        }
        for m in &reply.msgs {
            match m.tag {
                b'S' => {
                    let (k, r) = cstr(&m.body);
                    c.params.push((k, cstr(r).0));
                }
                b'K' => {
                    c.pid = i32::from_be_bytes(m.body[..4].try_into().unwrap());
                    c.key = m.body[4..].to_vec();
                }
                _ => {}
            }
        }
        Ok(c)
    }

    pub fn param(&self, name: &str) -> Option<String> {
        self.params
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.clone())
    }

    pub async fn send_raw(&mut self, bytes: &[u8]) {
        self.wr.write_all(bytes).await.expect("write to the server");
        self.wr.flush().await.expect("write to the server");
    }

    /// `unit` written `times` times, in chunks; blocks while the server does not read.
    pub async fn send_repeated(&mut self, unit: &[u8], times: usize) {
        let chunk = unit.repeat(8192);
        let mut left = times;
        while left > 0 {
            let n = left.min(8192);
            self.send_raw(&chunk[..n * unit.len()]).await;
            left -= n;
        }
    }

    pub async fn send_all(&mut self, parts: &[Vec<u8>]) {
        let all: Vec<u8> = parts.concat();
        self.send_raw(&all).await;
    }

    /// The next message; `None` at end of stream.
    pub async fn try_read(&mut self) -> Option<Msg> {
        let mut h = [0u8; 5];
        match tokio::time::timeout(READ_LIMIT, self.rd.read_exact(&mut h)).await {
            Err(_) => panic!("the server did not answer within {READ_LIMIT:?}"),
            Ok(Err(_)) => return None,
            Ok(Ok(_)) => {}
        }
        let len = i32::from_be_bytes([h[1], h[2], h[3], h[4]]) as usize - 4;
        let mut body = vec![0; len];
        match tokio::time::timeout(READ_LIMIT, self.rd.read_exact(&mut body)).await {
            Err(_) => panic!("the server stopped in the middle of a message"),
            Ok(Err(_)) => return None,
            Ok(Ok(_)) => {}
        }
        Some(Msg { tag: h[0], body })
    }

    pub async fn read(&mut self) -> Msg {
        self.try_read()
            .await
            .expect("the server closed the connection")
    }

    /// Messages up to and including a ReadyForQuery; or up to the end of the stream.
    pub async fn until_ready_or_eof(&mut self) -> Reply {
        let mut msgs = vec![];
        while let Some(m) = self.try_read().await {
            let done = m.tag == b'Z';
            let fatal = m.tag == b'E' && problem_of(&m.body).0 == "FATAL";
            msgs.push(m);
            if done || fatal {
                break;
            }
        }
        Reply { msgs }
    }

    pub async fn until_ready(&mut self) -> Reply {
        let r = self.until_ready_or_eof().await;
        assert!(
            r.msgs.last().is_some_and(|m| m.tag == b'Z'),
            "no ReadyForQuery: {:?}",
            r.tags()
        );
        r
    }

    /// Read until a message with `tag` (included).
    pub async fn read_until(&mut self, tag: u8) -> Reply {
        let mut msgs = vec![];
        loop {
            let m = self.read().await;
            let done = m.tag == tag;
            msgs.push(m);
            if done {
                return Reply { msgs };
            }
        }
    }

    /// True once the server has closed the connection (reads the rest, bounded).
    pub async fn closed_within(&mut self, limit: Duration) -> bool {
        let mut sink = [0u8; 4096];
        let deadline = tokio::time::Instant::now() + limit;
        loop {
            match tokio::time::timeout_at(deadline, self.rd.read(&mut sink)).await {
                Err(_) => return false,
                Ok(Ok(0)) | Ok(Err(_)) => return true,
                Ok(Ok(_)) => {}
            }
        }
    }

    pub async fn simple(&mut self, sql: &str) -> Reply {
        self.send_raw(&q(sql)).await;
        self.until_ready().await
    }

    /// Unnamed Parse, Bind with text parameters, Describe portal, Execute, Sync.
    pub async fn ext(&mut self, sql: &str, params: &[&str]) -> Reply {
        let ps: Vec<Option<&[u8]>> = params.iter().map(|p| Some(p.as_bytes())).collect();
        self.send_all(&[
            parse("", sql, &[]),
            bind("", "", &[], &ps, &[]),
            describe(b'P', ""),
            execute("", 0),
            sync(),
        ])
        .await;
        self.until_ready().await
    }

    /// The first column as text, for a statement that must succeed.
    pub async fn col(&mut self, sql: &str) -> Vec<String> {
        let r = self.simple(sql).await;
        assert!(r.errors().is_empty(), "{sql}: {:?}", r.errors());
        r.first_column()
    }
}

/// Send a CancelRequest on a new connection; returns what the server sent back (nothing).
pub async fn cancel(addr: SocketAddr, pid: i32, key: &[u8]) -> Vec<u8> {
    let mut s = TcpStream::connect(addr).await.expect("connect");
    let mut body = 80877102i32.to_be_bytes().to_vec();
    body.extend(pid.to_be_bytes());
    body.extend(key);
    let mut m = ((body.len() + 4) as i32).to_be_bytes().to_vec();
    m.extend(body);
    s.write_all(&m).await.unwrap();
    let mut got = vec![];
    let _ = tokio::time::timeout(Duration::from_secs(5), s.read_to_end(&mut got)).await;
    got
}

/// Read the frames of a result as fast as possible and count the data rows; for large results.
/// Returns `(rows, command tag, error code)`.
pub async fn drain(c: &mut Client) -> (usize, String, Option<String>) {
    let mut rows = 0usize;
    let (mut tag, mut code) = (String::new(), None);
    loop {
        let m = c.read().await;
        match m.tag {
            b'D' => rows += 1,
            b'C' => tag = cstr(&m.body).0,
            b'E' => code = Some(problem_of(&m.body).1),
            b'Z' => return (rows, tag, code),
            _ => {}
        }
    }
}
