//! Parsing one statement text and sorting it: a query, or a control statement the caller answers itself.

use datafusion::sql::parser::{DFParser, ResetStatement, Statement as Df};
use std::ops::ControlFlow;

use datafusion::sql::sqlparser::ast::{
    Expr, GroupByExpr, Ident, ObjectName, ObjectNamePart, Query, Select, SelectItem, Set, SetExpr,
    Statement as Sql, TableFactor, Visit, Visitor, visit_relations,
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

/// Levels of nesting a statement may have once its CTE references are expanded: a query, an expression
/// (a chain of `a + b + c` nests one level per operator), a set operation and a table factor (a
/// parenthesised join one more for each of its joins) open one level each, and a reference to a CTE
/// adds the levels of the CTE. See the README for how the number was measured.
pub(crate) const MAX_DEPTH: usize = 512;
/// Relations a statement may have once its CTE references are expanded: a table, a table function, a
/// sub-select anywhere (FROM, select list, WHERE, HAVING, ORDER BY, IN, EXISTS, set operations) and a
/// CTE definition count one each, and a reference to a CTE counts one plus what the CTE has. Each can
/// become a join of the plan, and the joins of a plan nest. It also bounds the wildcards (`*`, `t.*`)
/// of one select list: the planner expands each to every column it names before it refuses two that
/// repeat a column.
pub(crate) const MAX_TABLES: usize = 64;
/// The nodes of the expressions, queries and table factors, each counted once for each level it is
/// nested in (a chain of `n` operators weighs about `n * n`), CTE references expanded: planning and
/// optimizing take time that grows with it.
pub(crate) const MAX_WEIGHT: usize = 600_000;
/// `UNION`, `INTERSECT` and `EXCEPT` one text may have.
pub(crate) const MAX_SET_OPERATIONS: usize = 100;
/// Tokens that can open a level (anything but names, literals and separators) one text may have. The
/// parser's own recursion limit does not see a chain of operators, so this is what bounds the depth of
/// the tree it builds, and so how deep dropping that tree recurses.
pub(crate) const MAX_STRUCTURE: usize = 20_000;
/// `EXPLAIN`s one text may have: the parser recurses once for each, without a limit of its own.
const MAX_EXPLAIN: usize = 2;
/// Levels a type may nest (lists, structs, maps): PostgreSQL itself allows 6 array dimensions. The
/// parser builds the `[]` after a type in a loop its recursion limit does not see, and much of the
/// library recurses once per level of a type (casting, formatting, comparing, dropping it).
pub(crate) const MAX_TYPE_DEPTH: usize = 32;
/// Grouping sets one GROUP BY may expand to (PostgreSQL's own limit): the planner lists every one of
/// them, outside the memory pool, and a CUBE of `n` columns has `2^n`.
pub(crate) const MAX_GROUPING_SETS: usize = 4_096;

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
    let (mut structure, mut sets, mut explains) = (0usize, 0usize, 0usize);
    // Runs of `[]` or `[n]`: the array dimensions of a type (subscripts are counted too).
    let (mut run, mut longest, mut open) = (0usize, 0usize, 0u8);
    for t in &tokens {
        if !matches!(t, Token::Whitespace(_)) {
            open = match (open, t) {
                (0, Token::LBracket) => 1,
                (1, Token::Number(..)) => 2,
                (1 | 2, Token::RBracket) => {
                    run += 1;
                    longest = longest.max(run);
                    0
                }
                (_, Token::LBracket) => {
                    run = 0;
                    1
                }
                _ => {
                    run = 0;
                    0
                }
            };
        }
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
                match w.keyword {
                    Keyword::UNION | Keyword::INTERSECT | Keyword::EXCEPT => sets += 1,
                    Keyword::EXPLAIN => explains += 1,
                    _ => {}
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
    if sets > MAX_SET_OPERATIONS {
        return Err(too_complex(format!(
            "it combines more than {MAX_SET_OPERATIONS} queries with UNION, INTERSECT or EXCEPT"
        )));
    }
    if explains > MAX_EXPLAIN {
        return Err(too_complex(format!(
            "it has more than {MAX_EXPLAIN} EXPLAIN"
        )));
    }
    if longest > MAX_TYPE_DEPTH {
        return Err(too_complex(format!(
            "it has an array type or subscript with more than {MAX_TYPE_DEPTH} dimensions"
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

/// What a query costs once expanded: its relations, the levels it nests below where it stands, and its
/// weight.
#[derive(Clone, Copy)]
struct Cost {
    tables: usize,
    depth: usize,
    weight: usize,
}

/// A query being measured.
struct Frame {
    /// The level the query stands at.
    base: usize,
    /// Levels the query opened (itself and its set operations).
    opened: usize,
    /// Relations inside it so far, CTE references expanded.
    tables: usize,
    /// The deepest level inside it so far, CTE references expanded.
    deepest: usize,
    /// The weight of the statement when the query began.
    weight: usize,
    /// Entries of the CTE scope when the query began: its own CTEs go when it ends.
    scope: usize,
    /// The bodies of its CTEs not measured yet, the first one last: where each is, and its name.
    pending: Vec<(*const Query, String)>,
}

/// The statement as the plan will have it, every CTE reference expanded, measured without expanding
/// anything: a CTE is measured once, when its body has been walked, and its cost is added at each
/// reference, so a chain of CTEs that each read the one before twice measures 2^n in one walk of its
/// text. The walk visits each node of the tree once and stops at the first level over [`MAX_DEPTH`], so
/// it recurses at most that deep.
struct Expanded {
    now: usize,
    weight: usize,
    /// How many times the optimizer may work on the current node: it writes `x BETWEEN a AND b` as
    /// `x >= a AND x <= b` and `x IN (a, b)` as `x = a OR x = b`, so each copies `x`, and it optimizes a
    /// sub-select in an expression again for each one around it (measured: 1.8 to 1.9 times the time
    /// for each level), so each such level counts twice.
    copies: usize,
    /// The operand the next expression would be, if it is one that is copied, and how many times.
    next: Option<(*const Expr, usize)>,
    /// Copied operands being walked, with the copies before each.
    marks: Vec<(*const Expr, usize)>,
    frames: Vec<Frame>,
    /// CTEs in scope, the latest last: lower-case name and cost.
    ctes: Vec<(String, Cost)>,
    /// Levels opened by each table factor being walked.
    factors: Vec<usize>,
}

impl Expanded {
    fn open(&mut self, levels: usize) -> ControlFlow<String> {
        self.now += levels;
        self.weight = self
            .weight
            .saturating_add(self.now.saturating_mul(self.copies));
        if let Some(f) = self.frames.last_mut() {
            f.deepest = f.deepest.max(self.now);
        }
        self.over()
    }

    /// `tables` relations at the current level, whose plans nest `depth` levels below it.
    fn add(&mut self, tables: usize, depth: usize) -> ControlFlow<String> {
        if let Some(f) = self.frames.last_mut() {
            f.tables = f.tables.saturating_add(tables);
            f.deepest = f.deepest.max(self.now.saturating_add(depth));
        }
        self.over()
    }

    fn over(&self) -> ControlFlow<String> {
        let (tables, deepest) = self
            .frames
            .last()
            .map_or((0, self.now), |f| (f.tables, f.deepest.max(self.now)));
        if deepest > MAX_DEPTH {
            ControlFlow::Break(format!(
                "it nests more than {MAX_DEPTH} levels (CTE references expanded)"
            ))
        } else if tables > MAX_TABLES {
            ControlFlow::Break(format!(
                "it reads more than {MAX_TABLES} tables, sub-selects and CTEs (CTE references expanded)"
            ))
        } else if self.weight > MAX_WEIGHT {
            ControlFlow::Break(format!(
                "its expressions weigh more than {MAX_WEIGHT} (each counted once for each level it is nested in)"
            ))
        } else {
            ControlFlow::Continue(())
        }
    }

    fn cte(&self, name: &ObjectName) -> Option<Cost> {
        let [ObjectNamePart::Identifier(i)] = name.0.as_slice() else {
            return None;
        };
        let name = i.value.to_lowercase();
        self.ctes
            .iter()
            .rev()
            .find(|(n, _)| *n == name)
            .map(|(_, c)| *c)
    }
}

impl Visitor for Expanded {
    type Break = String;

    fn pre_visit_query(&mut self, q: &Query) -> ControlFlow<String> {
        // The set operations of the body, without recursion: a chain of them is as deep as it is long.
        let mut levels = 1;
        let mut todo = vec![q.body.as_ref()];
        while let Some(body) = todo.pop() {
            if let SetExpr::SetOperation { left, right, .. } = body {
                levels += 1;
                todo.push(left);
                todo.push(right);
            }
        }
        let ctes = q.with.as_ref().map_or(&[][..], |w| &w.cte_tables[..]);
        self.frames.push(Frame {
            base: self.now,
            opened: levels,
            tables: 0,
            deepest: self.now,
            weight: self.weight,
            scope: self.ctes.len(),
            pending: ctes
                .iter()
                .rev()
                .map(|c| (&*c.query as *const Query, c.alias.name.value.to_lowercase()))
                .collect(),
        });
        self.open(levels)?;
        self.add(ctes.len(), 0)
    }

    fn post_visit_query(&mut self, q: &Query) -> ControlFlow<String> {
        let Some(f) = self.frames.pop() else {
            return ControlFlow::Continue(());
        };
        self.now -= f.opened;
        self.ctes.truncate(f.scope);
        let cost = Cost {
            tables: f.tables,
            depth: f.deepest - f.base,
            weight: self.weight - f.weight,
        };
        let Some(parent) = self.frames.last_mut() else {
            return ControlFlow::Continue(());
        };
        if parent
            .pending
            .last()
            .is_some_and(|(body, _)| std::ptr::eq(*body, q))
        {
            // The body of a CTE: it costs what it costs at each reference.
            let (_, name) = parent.pending.pop().expect("a pending CTE");
            self.ctes.push((name, cost));
            return ControlFlow::Continue(());
        }
        // A sub-select or a derived table: a relation of the query it is in.
        parent.tables = parent.tables.saturating_add(cost.tables).saturating_add(1);
        parent.deepest = parent.deepest.max(f.deepest);
        self.over()
    }

    fn pre_visit_table_factor(&mut self, t: &TableFactor) -> ControlFlow<String> {
        let levels = match t {
            TableFactor::NestedJoin {
                table_with_joins, ..
            } => 1 + table_with_joins.joins.len(),
            _ => 1,
        };
        self.factors.push(levels);
        self.open(levels)?;
        match t {
            TableFactor::Table {
                name, args: None, ..
            } => match self.cte(name) {
                Some(c) => {
                    self.weight = self
                        .weight
                        .saturating_add(c.weight.saturating_mul(self.copies));
                    self.add(c.tables.saturating_add(1), c.depth)
                }
                None => self.add(1, 0),
            },
            // What these hold is counted as it is walked.
            TableFactor::NestedJoin { .. } | TableFactor::Derived { .. } => {
                ControlFlow::Continue(())
            }
            _ => self.add(1, 0),
        }
    }

    fn pre_visit_select(&mut self, s: &Select) -> ControlFlow<String> {
        let wildcards = s
            .projection
            .iter()
            .filter(|i| {
                matches!(
                    i,
                    SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(..)
                )
            })
            .count();
        if wildcards > MAX_TABLES {
            return ControlFlow::Break(format!(
                "its select list has more than {MAX_TABLES} wildcards"
            ));
        }
        if let GroupByExpr::Expressions(items, _) = &s.group_by
            && items
                .iter()
                .fold(1usize, |n, e| n.saturating_mul(grouping_sets(e)))
                > MAX_GROUPING_SETS
        {
            return ControlFlow::Break(format!(
                "its GROUP BY makes more than {MAX_GROUPING_SETS} grouping sets (a CUBE of n \
                 columns makes 2^n, a ROLLUP n + 1)"
            ));
        }
        ControlFlow::Continue(())
    }

    fn post_visit_table_factor(&mut self, _: &TableFactor) -> ControlFlow<String> {
        self.now -= self.factors.pop().unwrap_or(0);
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, e: &Expr) -> ControlFlow<String> {
        if let Some((operand, k)) = self.next.take()
            && std::ptr::eq(operand, e)
        {
            self.marks.push((operand, self.copies));
            self.copies = self.copies.saturating_mul(k);
        }
        if matches!(
            e,
            Expr::Subquery(_) | Expr::Exists { .. } | Expr::InSubquery { .. }
        ) {
            self.marks.push((e, self.copies));
            self.copies = self.copies.saturating_mul(2);
        }
        self.next = match e {
            Expr::Between { expr, .. } => Some((&**expr as *const Expr, 2)),
            Expr::InList { expr, list, .. } if list.len() <= 3 => {
                Some((&**expr as *const Expr, list.len().max(1)))
            }
            _ => None,
        };
        self.open(1)
    }

    fn post_visit_expr(&mut self, e: &Expr) -> ControlFlow<String> {
        while let Some(&(marked, copies)) = self.marks.last()
            && std::ptr::eq(marked, e)
        {
            self.marks.pop();
            self.copies = copies;
        }
        self.now -= 1;
        ControlFlow::Continue(())
    }
}

/// The grouping sets one item of a GROUP BY makes (the items of one GROUP BY multiply), saturating.
fn grouping_sets(e: &Expr) -> usize {
    match e {
        Expr::Cube(v) => 1usize.checked_shl(v.len() as u32).unwrap_or(usize::MAX),
        Expr::Rollup(v) => v.len().saturating_add(1),
        Expr::GroupingSets(sets) => sets.iter().fold(0usize, |t, set| {
            t.saturating_add(
                set.iter()
                    .fold(1usize, |n, e| n.saturating_mul(grouping_sets(e))),
            )
        }),
        _ => 1,
    }
}

fn check_tree(stmt: &Df) -> Result<(), SqlError> {
    let mut stmt = stmt;
    while let Df::Explain(e) = stmt {
        stmt = &e.statement;
    }
    let Df::Statement(s) = stmt else {
        return Ok(());
    };
    let mut walk = Expanded {
        now: 0,
        weight: 0,
        copies: 1,
        next: None,
        marks: vec![],
        frames: vec![],
        ctes: vec![],
        factors: vec![],
    };
    match s.visit(&mut walk) {
        ControlFlow::Break(why) => Err(too_complex(why)),
        ControlFlow::Continue(()) => Ok(()),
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
    // Byte offset of a 1-based line and column (a column counts characters). The `;` tokens come in
    // order, so one pass over the text finds them all: the time is linear in the text.
    let (mut at, mut rest) = ((1u64, 1u64, 0usize), sql.chars());
    let mut offset = |line: u64, column: u64| -> usize {
        while (at.0, at.1) < (line, column) {
            let Some(c) = rest.next() else {
                return sql.len();
            };
            at = if c == '\n' {
                (at.0 + 1, 1, at.2 + 1)
            } else {
                (at.0, at.1 + 1, at.2 + c.len_utf8())
            };
        }
        at.2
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
