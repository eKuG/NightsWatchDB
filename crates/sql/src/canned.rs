//! Canned replacements for the few `psql` catalog queries the SQL library cannot plan: correlated
//! subqueries with a non-equality condition, a set-returning function over another table's column,
//! `array(...)` over a correlated `unnest`.
//!
//! These are tied to one client: the text is what `psql` 17 sends for `\d` and `\d+` (recorded against
//! server version 17.12). Another major version of `psql` sends other text; an unknown query of that kind is
//! not replaced and fails until a rule is added here. Keys are matched on the statement with its white
//! space collapsed, and a statement that matches no key is returned untouched.

use std::borrow::Cow;

/// The statement text to plan: a canned replacement if `sql` is one of the known `psql` queries, else `sql`.
pub(crate) fn apply(sql: &str) -> Cow<'_, str> {
    let flat = sql.split_whitespace().collect::<Vec<_>>().join(" ");
    // `\d` policies: the engine has no policies, so the query becomes a plain read of the (empty) table.
    if flat.starts_with("SELECT pol.polname") && flat.contains("FROM pg_catalog.pg_policy pol") {
        let oid = digits_after(&flat, "pol.polrelid =");
        return Cow::Owned(format!(
            "SELECT polname, polpermissive, NULL AS roles, NULL AS qual, NULL AS check_expr, 'SELECT' AS cmd \
             FROM pg_catalog.pg_policy WHERE polrelid = {oid}"
        ));
    }
    // `\d` publications: a lateral `generate_series` over `prattrs`; there are no publications.
    if flat.starts_with("SELECT pubname") && flat.contains("pg_catalog.pg_publication_namespace") {
        return Cow::Borrowed(
            "SELECT pubname, NULL AS a, NULL AS b FROM pg_catalog.pg_publication WHERE false",
        );
    }
    let mut out = flat;
    let mut changed = false;
    // `\d` column list: the collation name is a correlated subquery with `<>` between inner and outer
    // tables; there are no collations, so it is NULL.
    if let (Some(a), Some(b)) = (
        out.find("(SELECT c.collname FROM pg_catalog.pg_collation c"),
        out.find(") AS attcollation"),
    ) {
        out.replace_range(a..b + 1, "NULL");
        changed = true;
    }
    // `\d+` table options: `array(select ... unnest(tc.reloptions))` is a correlated unnest.
    let toast = " || array(select 'toast.' || x from pg_catalog.unnest(tc.reloptions) x)";
    if out.contains(toast) {
        out = out.replace(toast, "");
        changed = true;
    }
    if changed {
        Cow::Owned(out)
    } else {
        Cow::Borrowed(sql)
    }
}

fn digits_after(text: &str, marker: &str) -> String {
    let d: String = text
        .split(marker)
        .nth(1)
        .unwrap_or("")
        .trim_start_matches(['\'', ' '])
        .chars()
        .take_while(|c| c.is_ascii_digit())
        .collect();
    if d.is_empty() { "0".into() } else { d }
}
