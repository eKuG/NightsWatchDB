//! Parsing one statement text and sorting it: a query, or a control statement the caller answers itself.

use datafusion::sql::parser::{DFParser, ResetStatement, Statement as Df};
use std::ops::ControlFlow;

use datafusion::sql::sqlparser::ast::{
    Expr, Ident, ObjectName, ObjectNamePart, Query, Set, SetExpr, Statement as Sql, Visit, Visitor,
    visit_relations,
};
use datafusion::sql::sqlparser::dialect::PostgreSqlDialect;
use datafusion::sql::sqlparser::keywords::Keyword;
use datafusion::sql::sqlparser::tokenizer::{Token, Tokenizer};

use crate::{ErrorClass, SqlError, canned, rewrite};

/// What a statement is, and so who answers it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StatementKind {
    /// Runs on the engine and returns rows. `SHOW name` is a query too (it reads the fixed settings).
    Query,
    /// Empty or comment-only text: the caller answers an empty response.
    Empty,
    /// `SET`, `RESET`, `DISCARD` of a client setting: the caller acknowledges it; nothing changes, as
    /// every statement runs in a fresh session. `SET` of an engine option is refused instead.
    Set,
    /// `BEGIN` / `START TRANSACTION`: the caller acknowledges it.
    Begin,
    /// `COMMIT` / `END`: the caller acknowledges it.
    Commit,
    /// `ROLLBACK`: the caller acknowledges it.
    Rollback,
}

pub(crate) struct Parsed {
    pub kind: StatementKind,
    /// Present for a query: rewritten, ready to plan.
    pub statement: Option<Df>,
}

/// Levels of nesting a statement may have: expressions, sub-selects, and the operands of a chain of
/// operators count one level each. Later stages (planning, running the plan, dropping it) recurse once
/// per level on stacks this crate does not choose; see the README for how the number was measured.
pub(crate) const MAX_DEPTH: usize = 50;
/// Tables one FROM clause may name: each is a level of joins in the plan, and running a join nests the
/// streams of its inputs, which costs far more stack per level than an expression does.
pub(crate) const MAX_TABLES: usize = 12;
/// Tokens that can open a level (anything but names, literals and separators) one text may have. This
/// is what keeps the depth measure itself within the stack of the thread that runs it: no tree is deeper
/// than this.
pub(crate) const MAX_STRUCTURE: usize = 20_000;

fn too_complex(what: String) -> SqlError {
    SqlError::new(
        ErrorClass::TooComplex,
        format!("statement is too complex: {what}"),
    )
}

/// The cheap, flat bound: counts tokens and recurses over nothing. A text that does not tokenize is left
/// to the parser, which reports it.
fn check_tokens(sql: &str) -> Result<(), SqlError> {
    let Ok(tokens) = Tokenizer::new(&PostgreSqlDialect {}, sql).tokenize() else {
        return Ok(());
    };
    let (mut structure, mut sets) = (0usize, 0usize);
    for t in &tokens {
        match t {
            Token::Whitespace(_)
            | Token::EOF
            | Token::Comma
            | Token::Period
            | Token::SemiColon
            | Token::Number(..)
            | Token::SingleQuotedString(_)
            | Token::DoubleQuotedString(_)
            | Token::Placeholder(_) => {}
            Token::Word(w) if w.keyword == Keyword::NoKeyword => {}
            Token::Word(w) => {
                structure += 1;
                if matches!(
                    w.keyword,
                    Keyword::UNION | Keyword::INTERSECT | Keyword::EXCEPT
                ) {
                    sets += 1;
                }
            }
            _ => structure += 1,
        }
    }
    if structure > MAX_STRUCTURE {
        return Err(too_complex(format!(
            "it has more than {MAX_STRUCTURE} operators, keywords and brackets"
        )));
    }
    if sets > MAX_DEPTH {
        return Err(too_complex(format!(
            "it combines more than {MAX_DEPTH} queries with UNION, INTERSECT or EXCEPT"
        )));
    }
    Ok(())
}

/// `COPY` in either direction (also what psql's `\copy` sends) is refused before parsing, because the
/// parser reports it as a syntax error.
fn refuse_copy(sql: &str) -> Result<(), SqlError> {
    let first = Tokenizer::new(&PostgreSqlDialect {}, sql)
        .tokenize()
        .ok()
        .and_then(|t| t.into_iter().find(|t| !matches!(t, Token::Whitespace(_))));
    match first {
        Some(Token::Word(w)) if w.keyword == Keyword::COPY => Err(SqlError::new(
            ErrorClass::ReadOnly,
            "COPY is refused: the session is read-only and answers queries only; run a SELECT and export its result in the client",
        )),
        _ => Ok(()),
    }
}

/// Nesting of the parsed statement. Stops at the first level over the limit, so it recurses at most that
/// deep however deep the tree is.
struct Depth {
    now: usize,
}

/// The most tables one SELECT of a query body names in its FROM clause. A UNION of many SELECTs is not a
/// chain: it runs as one operator over all of them.
fn joined(body: &SetExpr) -> usize {
    match body {
        SetExpr::Select(s) => s.from.iter().map(|t| 1 + t.joins.len()).sum(),
        SetExpr::SetOperation { left, right, .. } => joined(left).max(joined(right)),
        _ => 0,
    }
}

impl Depth {
    fn open(&mut self) -> ControlFlow<()> {
        self.now += 1;
        if self.now > MAX_DEPTH {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    }
}

impl Visitor for Depth {
    type Break = ();

    fn pre_visit_expr(&mut self, _: &Expr) -> ControlFlow<()> {
        self.open()
    }

    fn post_visit_expr(&mut self, _: &Expr) -> ControlFlow<()> {
        self.now -= 1;
        ControlFlow::Continue(())
    }

    fn pre_visit_query(&mut self, q: &Query) -> ControlFlow<()> {
        // The tables of one FROM clause (comma or JOIN) become a chain of joins in the plan.
        if joined(&q.body) > MAX_TABLES {
            return ControlFlow::Break(());
        }
        self.open()
    }

    fn post_visit_query(&mut self, _: &Query) -> ControlFlow<()> {
        self.now -= 1;
        ControlFlow::Continue(())
    }
}

fn check_tree(stmt: &Df) -> Result<(), SqlError> {
    match stmt {
        Df::Statement(s) => {
            let mut depth = Depth { now: 0 };
            if s.visit(&mut depth).is_break() {
                return Err(too_complex(format!(
                    "nested more than {MAX_DEPTH} levels, or a FROM clause with more than {MAX_TABLES} tables"
                )));
            }
            Ok(())
        }
        Df::Explain(e) => check_tree(&e.statement),
        _ => Ok(()),
    }
}

/// Parse one text. Runs on a thread of [`crate::threads`]; the checks come before anything that
/// recurses over the tree.
pub(crate) fn parse(sql: &str) -> Result<Parsed, SqlError> {
    check_tokens(sql)?;
    refuse_copy(sql)?;
    let text = canned::apply(sql);
    let mut all = DFParser::parse_sql_with_dialect(&text, &PostgreSqlDialect {})?;
    for stmt in &all {
        check_tree(stmt)?;
    }
    let control = |kind| {
        Ok(Parsed {
            kind,
            statement: None,
        })
    };
    let mut stmt = match all.len() {
        0 => return control(StatementKind::Empty),
        1 => all.pop_front().expect("one statement"),
        _ => {
            return Err(SqlError::new(
                ErrorClass::FeatureNotSupported,
                "more than one statement in one text is not supported",
            ));
        }
    };
    let mut shown = None;
    match &stmt {
        Df::Statement(s) => match s.as_ref() {
            Sql::Set(Set::SingleAssignment { variable, .. }) if is_engine_option(variable) => {
                return Err(engine_option());
            }
            Sql::Set(_) | Sql::Discard { .. } => return control(StatementKind::Set),
            Sql::StartTransaction { .. } => return control(StatementKind::Begin),
            Sql::Commit { .. } => return control(StatementKind::Commit),
            Sql::Rollback { .. } => return control(StatementKind::Rollback),
            Sql::ShowVariable { variable } => shown = Some(show(variable)?),
            Sql::ExplainTable { .. } | Sql::ShowTables { .. } | Sql::ShowColumns { .. } => {
                return Err(SqlError::new(
                    ErrorClass::FeatureNotSupported,
                    "DESCRIBE and SHOW TABLES are not supported: read information_schema or pg_catalog",
                ));
            }
            Sql::Insert { .. }
            | Sql::Update { .. }
            | Sql::Delete { .. }
            | Sql::Merge { .. }
            | Sql::Truncate { .. }
            | Sql::CreateTable { .. }
            | Sql::CreateView { .. }
            | Sql::CreateSchema { .. }
            | Sql::CreateIndex { .. }
            | Sql::CreateFunction { .. }
            | Sql::AlterTable { .. }
            | Sql::Drop { .. }
            | Sql::Copy { .. } => {
                return Err(read_only());
            }
            _ => {}
        },
        Df::CopyTo(_) | Df::CreateExternalTable(_) | Df::CreateExternalCatalog(_) => {
            return Err(read_only());
        }
        Df::Reset(ResetStatement::Variable(name)) => {
            return if is_engine_option(name) {
                Err(engine_option())
            } else {
                control(StatementKind::Set)
            };
        }
        _ => {}
    }
    if let Some(s) = shown {
        stmt = s;
    }
    no_files(&stmt)?;
    rewrite::statement(&mut stmt);
    Ok(Parsed {
        kind: StatementKind::Query,
        statement: Some(stmt),
    })
}

/// The library's own options live under `datafusion.`; no client may reach them. The name may be quoted,
/// in one piece (`"datafusion.execution.batch_size"`) or in parts, in any case.
fn is_engine_option(name: &ObjectName) -> bool {
    matches!(name.0.first(), Some(ObjectNamePart::Identifier(i))
        if i.value.split('.').next().is_some_and(|w| w.trim().eq_ignore_ascii_case("datafusion")))
}

fn read_only() -> SqlError {
    SqlError::new(
        ErrorClass::ReadOnly,
        "the session is read-only: only queries are accepted",
    )
}

fn engine_option() -> SqlError {
    SqlError::new(
        ErrorClass::ReadOnly,
        "engine options cannot be set: the session is read-only",
    )
}

/// `SHOW name` reads one of the fixed settings.
fn show(variable: &[Ident]) -> Result<Df, SqlError> {
    let [name] = variable else {
        return Err(SqlError::new(
            ErrorClass::FeatureNotSupported,
            "SHOW of this setting is not supported",
        ));
    };
    if name.value.eq_ignore_ascii_case("all") {
        return Err(SqlError::new(
            ErrorClass::FeatureNotSupported,
            "SHOW ALL is not supported",
        ));
    }
    let n = &name.value;
    let sql = format!(
        "SELECT current_setting('{}') AS \"{}\"",
        n.replace('\'', "''"),
        n.replace('"', "\"\"")
    );
    let mut all = DFParser::parse_sql_with_dialect(&sql, &PostgreSqlDialect {})?;
    all.pop_front()
        .ok_or_else(|| SqlError::new(ErrorClass::Internal, "SHOW rewrite did not parse"))
}

/// The library reads files through string-literal table names and a few table functions; none of that is
/// compiled in or switched on, and this keeps the answer the same if it ever were.
fn no_files(stmt: &Df) -> Result<(), SqlError> {
    let flow = match stmt {
        Df::Statement(s) => visit_relations(s.as_ref(), |name| {
            if reads_files(name) {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        }),
        Df::Explain(e) => return no_files(&e.statement),
        _ => ControlFlow::Continue(()),
    };
    match flow {
        ControlFlow::Break(()) => Err(SqlError::new(
            ErrorClass::FeatureNotSupported,
            "files and URLs cannot be read",
        )),
        ControlFlow::Continue(()) => Ok(()),
    }
}

fn reads_files(name: &ObjectName) -> bool {
    let path = name.0.iter().any(|p| {
        matches!(p, ObjectNamePart::Identifier(i) if i.quote_style == Some('\'') || i.value.contains('/'))
    });
    let function = name.0.last().is_some_and(|p| {
        let n = p.to_string().to_lowercase();
        n.starts_with("read_") || n.contains("parquet") || n.ends_with("_cache")
    });
    path || function
}

/// One statement of a text, cut out of it unchanged.
pub(crate) struct Segment {
    /// The statement text without its `;`.
    pub text: String,
    /// The first two words, upper case: they pick the command tag of a control statement.
    pub words: Vec<String>,
}

/// Cut a text into its statements at the `;` tokens of the SQL lexer, so a `;` in a literal, a quoted
/// name or a comment does not split. Segments with nothing but white space and comments are dropped.
pub(crate) fn split(sql: &str) -> Result<Vec<Segment>, SqlError> {
    let dialect = PostgreSqlDialect {};
    let tokens = Tokenizer::new(&dialect, sql)
        .tokenize_with_location()
        .map_err(|e| SqlError::new(ErrorClass::Syntax, e.to_string()))?;
    let mut lines = vec![0usize];
    lines.extend(sql.match_indices('\n').map(|(i, _)| i + 1));
    // Byte offset of a 1-based line and column (a column counts characters).
    let offset = |line: u64, column: u64| -> usize {
        let start = lines[(line as usize - 1).min(lines.len() - 1)];
        sql[start..]
            .char_indices()
            .nth(column as usize - 1)
            .map_or(sql.len(), |(i, _)| start + i)
    };
    let mut out = vec![];
    let mut from = 0;
    let mut words: Vec<String> = vec![];
    let mut blank = true;
    let mut cut = |from: usize, to: usize, words: &mut Vec<String>, blank: &mut bool| {
        if !*blank {
            out.push(Segment {
                text: sql[from..to].trim().to_string(),
                words: std::mem::take(words),
            });
        }
        words.clear();
        *blank = true;
    };
    for t in &tokens {
        match &t.token {
            Token::SemiColon => {
                let at = offset(t.span.start.line, t.span.start.column);
                cut(from, at, &mut words, &mut blank);
                from = (at + 1).min(sql.len());
            }
            Token::Whitespace(_) | Token::EOF => {}
            other => {
                blank = false;
                if words.len() < 2
                    && let Token::Word(w) = other
                {
                    words.push(w.value.to_uppercase());
                }
            }
        }
    }
    cut(from, sql.len(), &mut words, &mut blank);
    Ok(out)
}
