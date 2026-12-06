//! Canned replacements for the few `psql` catalog queries the SQL library cannot plan: correlated
//! subqueries with a non-equality condition, a set-returning function over another table's column,
//! `array(...)` over a correlated `unnest`.
//!
//! These are tied to one client: the text is what `psql` 17 sends for `\d` and `\d+` (recorded against
//! server version 17.12). Another major version of `psql` sends other text; an unknown query of that kind is
//! not replaced and fails until a rule is added here. Keys are matched on the tokens of the statement (words
//! without regard to case; white space ignored), never on its text, so a key inside a string literal or a
//! comment matches nothing. A statement that matches no key is returned byte for byte; one that does is
//! changed only where the key is.

use std::borrow::Cow;

use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;
use datafusion::sql::sqlparser::tokenizer::{Token, Tokenizer};

fn norm(t: &Token) -> String {
    match t {
        Token::Word(w) if w.quote_style.is_none() => w.value.to_lowercase(),
        t => t.to_string(),
    }
}

fn tokens(sql: &str) -> Option<Vec<Token>> {
    Tokenizer::new(&PostgreSqlDialect {}, sql).tokenize().ok()
}

/// The tokens of a key as a pattern: no white space.
fn key(text: &str) -> Vec<String> {
    tokens(text)
        .unwrap_or_default()
        .iter()
        .filter(|t| !matches!(t, Token::Whitespace(_)))
        .map(norm)
        .collect()
}

fn at(words: &[String], pat: &[String], from: usize) -> bool {
    words.get(from..from + pat.len()) == Some(pat)
}

fn find(words: &[String], pat: &[String], from: usize) -> Option<usize> {
    (from..words.len()).find(|&i| at(words, pat, i))
}

/// The statement text to plan: a canned replacement if `sql` is one of the known `psql` queries, else `sql`.
pub(crate) fn apply(sql: &str) -> Cow<'_, str> {
    let Some(toks) = tokens(sql) else {
        return Cow::Borrowed(sql);
    };
    // Positions in `toks` of the tokens that are not white space (comments are one token each, and are
    // not words of any key), and their normal form.
    let sig: Vec<usize> = (0..toks.len())
        .filter(|&i| !matches!(toks[i], Token::Whitespace(_)))
        .collect();
    let words: Vec<String> = sig.iter().map(|&i| norm(&toks[i])).collect();
    let starts = |text: &str| at(&words, &key(text), 0);
    let has = |text: &str| find(&words, &key(text), 0).is_some();
    // `\d` policies: the engine has no policies, so the query becomes a plain read of the (empty) table.
    if starts("SELECT pol.polname") && has("FROM pg_catalog.pg_policy pol") {
        // After `pol . polrelid =` comes the oid, as a number or a quoted number.
        let oid: String = find(&words, &key("pol.polrelid ="), 0)
            .and_then(|i| sig.get(i + 4))
            .map(|&t| toks[t].to_string())
            .unwrap_or_default()
            .chars()
            .filter(|c| c.is_ascii_digit())
            .collect();
        let oid = if oid.is_empty() { "0" } else { &oid };
        return Cow::Owned(format!(
            "SELECT polname, polpermissive, NULL AS roles, NULL AS qual, NULL AS check_expr, 'SELECT' AS cmd \
             FROM pg_catalog.pg_policy WHERE polrelid = {oid}"
        ));
    }
    // `\d` publications: a lateral `generate_series` over `prattrs`; there are no publications.
    if starts("SELECT pubname") && has("pg_catalog.pg_publication_namespace") {
        return Cow::Borrowed(
            "SELECT pubname, NULL AS a, NULL AS b FROM pg_catalog.pg_publication WHERE false",
        );
    }
    // Edits as (first word, last word, replacement), in positions of `words`.
    let mut edits: Vec<(usize, usize, &str)> = vec![];
    // `\d` column list: the collation name is a correlated subquery with `<>` between inner and outer
    // tables; there are no collations, so it is NULL. The edit ends at the `)` of `) AS attcollation`.
    let open = key("(SELECT c.collname FROM pg_catalog.pg_collation c");
    let close = key(") AS attcollation");
    let mut from = 0;
    while let Some(a) = find(&words, &open, from)
        && let Some(b) = find(&words, &close, a + open.len())
    {
        edits.push((a, b, "NULL"));
        from = b + close.len();
    }
    // `\d+` table options: `array(select ... unnest(tc.reloptions))` is a correlated unnest.
    let toast = key("|| array(select 'toast.' || x from pg_catalog.unnest(tc.reloptions) x)");
    let mut from = 0;
    while let Some(a) = find(&words, &toast, from) {
        edits.push((a, a + toast.len() - 1, ""));
        from = a + toast.len();
    }
    if edits.is_empty() {
        return Cow::Borrowed(sql);
    }
    edits.sort();
    let mut out = String::new();
    let mut next = 0;
    for (a, b, text) in edits {
        if sig[a] < next {
            continue;
        }
        toks[next..sig[a]]
            .iter()
            .for_each(|t| out.push_str(&t.to_string()));
        out.push_str(text);
        next = sig[b] + 1;
    }
    toks[next..]
        .iter()
        .for_each(|t| out.push_str(&t.to_string()));
    Cow::Owned(out)
}
