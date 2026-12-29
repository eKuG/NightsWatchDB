//! Credentials: the file, the hashes and the `Authorization` header.

use crate::{Refused, Right};
use aws_lc_rs::constant_time::verify_slices_are_equal;
use aws_lc_rs::digest::{SHA256, digest};
use std::path::Path;

/// Longest token.
pub(crate) const MAX_TOKEN: usize = 512;
const MIN_TOKEN: usize = 32;
const MAX_CREDENTIALS: usize = 1000;
const MAX_NAME: usize = 64;

/// A SHA-256.
pub(crate) type Hash = [u8; 32];

pub(crate) fn hash(bytes: &[u8]) -> Hash {
    let mut out = Hash::default();
    out.copy_from_slice(digest(&SHA256, bytes).as_ref());
    out
}

struct Credential {
    name: String,
    hash: Hash,
    ingest: bool,
    read: bool,
}

/// The tokens that are accepted, as hashes.
#[derive(Default)]
pub(crate) struct Credentials(Vec<Credential>);

impl Credentials {
    /// Whether the token with this hash has the right. Every stored hash is
    /// compared, also after a match, and in constant time.
    pub(crate) fn find(&self, hash: &Hash, right: Right) -> Result<(), Refused> {
        let (mut known, mut allowed) = (false, false);
        for c in &self.0 {
            let same = verify_slices_are_equal(&c.hash, hash).is_ok();
            known |= same;
            allowed |= same
                & match right {
                    Right::Ingest => c.ingest,
                    Right::Read => c.read,
                };
        }
        match (known, allowed) {
            (_, true) => Ok(()),
            (true, false) => Err(Refused::NoRight),
            (false, false) => Err(Refused::Unknown),
        }
    }

    /// One credential for any bytes, also ones no file may hold.
    #[cfg(test)]
    pub(crate) fn of_any(token: &[u8]) -> Self {
        Self(vec![Credential {
            name: "any".into(),
            hash: hash(token),
            ingest: true,
            read: true,
        }])
    }

    pub(crate) fn len(&self) -> usize {
        self.0.len()
    }

    /// The names, each once, in the order of the file.
    pub(crate) fn names(&self) -> Vec<&str> {
        let mut names: Vec<&str> = Vec::new();
        for c in &self.0 {
            if !names.contains(&c.name.as_str()) {
                names.push(&c.name);
            }
        }
        names
    }

    /// The token of `NWDB_TOKEN`, with both rights.
    pub(crate) fn single(token: &str) -> Result<Self, String> {
        check_token(token).map_err(|e| format!("NWDB_TOKEN: {e}"))?;
        Ok(Self(vec![Credential {
            name: "NWDB_TOKEN".into(),
            hash: hash(token.as_bytes()),
            ingest: true,
            read: true,
        }]))
    }

    /// The content of the credentials file at `path`. An error names the line
    /// and never quotes any of it.
    pub(crate) fn parse(path: &Path, bytes: &[u8]) -> Result<Self, String> {
        let file = format!("credentials file {}", path.display());
        if bytes.starts_with("\u{feff}".as_bytes()) {
            return Err(format!(
                "{file}: line 1: begins with a byte order mark; save the file without one"
            ));
        }
        let text = std::str::from_utf8(bytes).map_err(|e| {
            let line = 1 + bytes[..e.valid_up_to()]
                .iter()
                .filter(|&&b| b == b'\n')
                .count();
            format!("{file}: line {line}: not UTF-8")
        })?;
        let mut all: Vec<Credential> = Vec::new();
        for (number, line) in (1..).zip(text.lines()) {
            let bad = |why: &str| format!("{file}: line {number}: {why}");
            let mut fields = line.split([' ', '\t']).filter(|f| !f.is_empty());
            let Some(name) = fields.next() else { continue };
            if name.starts_with('#') {
                continue;
            }
            let (Some(rights), Some(token), None) = (fields.next(), fields.next(), fields.next())
            else {
                return Err(bad("expected `name rights token`"));
            };
            let allowed = |b: u8| b.is_ascii_alphanumeric() || b"_.-".contains(&b);
            if name.len() > MAX_NAME || !name.bytes().all(allowed) {
                return Err(bad("the name must be 1 to 64 of A-Z a-z 0-9 _ . -"));
            }
            let (ingest, read) = match rights {
                "ingest" => (true, false),
                "read" => (false, true),
                "ingest,read" | "read,ingest" => (true, true),
                _ => return Err(bad("the rights must be `ingest`, `read` or `ingest,read`")),
            };
            check_token(token).map_err(&bad)?;
            let hash = hash(token.as_bytes());
            if all.iter().any(|c| c.hash == hash) {
                return Err(bad("the token is already on an earlier line"));
            }
            if all.len() == MAX_CREDENTIALS {
                return Err(bad("more than 1,000 credentials"));
            }
            all.push(Credential {
                name: name.to_owned(),
                hash,
                ingest,
                read,
            });
        }
        if all.is_empty() {
            return Err(format!("{file}: no credential in it"));
        }
        Ok(Self(all))
    }
}

fn check_token(token: &str) -> Result<(), &'static str> {
    let fits = (MIN_TOKEN..=MAX_TOKEN).contains(&token.len());
    if fits && token.bytes().all(|b| b.is_ascii_graphic()) {
        Ok(())
    } else {
        Err(
            "the token must have 32 to 512 printable ASCII characters without a space; make one \
             with: openssl rand -hex 32",
        )
    }
}

/// The token in the value of one `Authorization` header: `Bearer <token>`, and
/// with `basic` also `Basic base64(<any user>:<token>)`. The scheme is not case
/// sensitive. `None` for anything else.
pub fn token_of(header: &[u8], basic: bool) -> Option<Vec<u8>> {
    let space = header.iter().position(|&b| b == b' ')?;
    let (scheme, rest) = header.split_at(space);
    let rest = &rest[rest.iter().position(|&b| b != b' ')?..];
    let token = if scheme.eq_ignore_ascii_case(b"bearer") {
        rest.to_vec()
    } else if basic && scheme.eq_ignore_ascii_case(b"basic") {
        let pair = base64(rest)?;
        let colon = pair.iter().position(|&b| b == b':')?;
        pair[colon + 1..].to_vec()
    } else {
        return None;
    };
    (!token.is_empty() && !token.contains(&b' ')).then_some(token)
}

/// Standard base64 with its padding.
fn base64(text: &[u8]) -> Option<Vec<u8>> {
    if !text.len().is_multiple_of(4) {
        return None;
    }
    let padding = text.iter().rev().take_while(|&&b| b == b'=').count();
    if padding > 2 {
        return None;
    }
    let mut out = Vec::with_capacity(text.len() / 4 * 3);
    let (mut bits, mut held) = (0u32, 0);
    for &b in &text[..text.len() - padding] {
        let value = match b {
            b'A'..=b'Z' => b - b'A',
            b'a'..=b'z' => b - b'a' + 26,
            b'0'..=b'9' => b - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            _ => return None,
        };
        bits = (bits << 6 | u32::from(value)) & 0xffff;
        held += 6;
        if held >= 8 {
            held -= 8;
            out.push((bits >> held) as u8);
        }
    }
    Some(out)
}
