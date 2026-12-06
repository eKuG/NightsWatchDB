//! A minimal PostgreSQL wire front end (pgwire 0.43) over the SQL slice.

use std::fmt::Debug;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use datafusion::arrow::array::{Array, AsArray, RecordBatch};
use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
use datafusion::error::DataFusionError;
use datafusion::logical_expr::LogicalPlan;
use datafusion::prelude::SessionContext;
use futures::{Sink, StreamExt, stream};
use pgwire::api::auth::StartupHandler;
use pgwire::api::auth::noop::NoopStartupHandler;
use pgwire::api::cancel::{CancelHandler, DefaultCancelHandler};
use pgwire::api::portal::{Format, Portal};
use pgwire::api::query::{ExtendedQueryHandler, SimpleQueryHandler};
use pgwire::api::results::{DataRowEncoder, FieldFormat, FieldInfo, QueryResponse, Response, Tag};
use pgwire::api::stmt::QueryParser;
use pgwire::api::store::PortalStore;
use pgwire::api::{ClientInfo, ClientPortalStore, ConnectionManager, PgWireServerHandlers, Type};
use pgwire::error::{ErrorInfo, PgWireError, PgWireResult};
use pgwire::messages::PgWireBackendMessage;
use pgwire::messages::data::DataRow;
use pgwire::tokio::process_socket;
use pgwire::types::format::FormatOptions as PgFormatOptions;
use tokio::net::TcpListener;

use crate::engine::{self, Stage, StageError};
use crate::pgcat;
use crate::rewrite::{self, Control};
use crate::scan::GenTable;

/// Per-statement limits.
#[derive(Debug, Clone)]
pub struct Cfg {
    /// Memory pool per statement.
    pub mem_limit: usize,
    /// Deadline per statement.
    pub timeout: Duration,
    /// Row cap: the result is buffered inside `do_query` (see notes), so it must be bounded.
    pub max_rows: usize,
}

enum Kind {
    Control(Control),
    Plan {
        ctx: SessionContext,
        plan: Box<LogicalPlan>,
    },
}

/// A parsed statement kept between Parse and Execute.
pub struct Prepared {
    kind: Kind,
}

impl Debug for Prepared {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Prepared")
    }
}

fn session(cfg: &Cfg) -> SessionContext {
    let ctx = pgcat::new_session(Some(cfg.mem_limit));
    // Scans with blocking producers: a slow endless one (for deadline and cancel) and a large one (for the memory cap).
    ctx.register_table(
        "slow",
        Arc::new(GenTable::new(
            usize::MAX / 2,
            1000,
            Duration::from_millis(50),
        )),
    )
    .expect("slow");
    ctx.register_table(
        "big",
        Arc::new(GenTable::new(2_000_000, 8192, Duration::ZERO)),
    )
    .expect("big");
    ctx
}

fn pg_error(code: &str, msg: String) -> PgWireError {
    PgWireError::UserError(Box::new(ErrorInfo::new(
        "ERROR".to_owned(),
        code.to_owned(),
        msg,
    )))
}

fn to_pg(e: StageError) -> PgWireError {
    let m = e.err.to_string();
    let code = match e.stage {
        Stage::Parse => "42601",
        Stage::Refused => "25006",
        Stage::Plan if m.contains("not found") => "42P01",
        Stage::Plan if m.contains("not implemented") => "0A000",
        Stage::Plan => "42601",
        Stage::Exec if m.contains("Resources exhausted") => "53200",
        Stage::Exec => "XX000",
    };
    pg_error(code, m.chars().take(600).collect())
}

fn pg_type(dt: &DataType) -> Type {
    match dt {
        DataType::Boolean => Type::BOOL,
        DataType::Int16 => Type::INT2,
        DataType::Int32 => Type::INT4,
        DataType::Int64 => Type::INT8,
        DataType::UInt32 => Type::OID,
        DataType::Float32 => Type::FLOAT4,
        DataType::Float64 => Type::FLOAT8,
        DataType::Timestamp(_, Some(_)) => Type::TIMESTAMPTZ,
        DataType::Timestamp(_, None) => Type::TIMESTAMP,
        DataType::List(f) => match f.data_type() {
            DataType::UInt32 => Type::OID_ARRAY,
            DataType::Int16 => Type::INT2_ARRAY,
            _ => Type::TEXT_ARRAY,
        },
        _ => Type::TEXT,
    }
}

fn fields_of(schema: &datafusion::arrow::datatypes::Schema) -> Vec<FieldInfo> {
    schema
        .fields()
        .iter()
        .map(|f| {
            FieldInfo::new(
                f.name().clone(),
                None,
                None,
                pg_type(f.data_type()),
                FieldFormat::Text,
            )
        })
        .collect()
}

fn cell(a: &dyn Array, f: &ArrayFormatter, i: usize, opts: &FormatOptions) -> Option<String> {
    if a.is_null(i) {
        return None;
    }
    match a.data_type() {
        DataType::Boolean => Some(if a.as_boolean().value(i) { "t" } else { "f" }.to_string()),
        DataType::List(_) => {
            let l = a.as_list::<i32>().value(i);
            let fm = ArrayFormatter::try_new(l.as_ref(), opts).ok()?;
            let items: Vec<String> = (0..l.len())
                .map(|j| {
                    if l.is_null(j) {
                        "NULL".to_string()
                    } else {
                        fm.value(j).to_string()
                    }
                })
                .collect();
            Some(format!("{{{}}}", items.join(",")))
        }
        _ => Some(f.value(i).to_string()),
    }
}

fn to_rows(fields: &Arc<Vec<FieldInfo>>, batches: &[RecordBatch]) -> PgWireResult<Vec<DataRow>> {
    let opts = FormatOptions::default()
        .with_timestamp_tz_format(Some("%Y-%m-%d %H:%M:%S%.6f%:z"))
        .with_timestamp_format(Some("%Y-%m-%d %H:%M:%S%.6f"));
    let mut rows = vec![];
    for b in batches {
        let fmts = b
            .columns()
            .iter()
            .map(|c| ArrayFormatter::try_new(c.as_ref(), &opts))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| pg_error("XX000", e.to_string()))?;
        for i in 0..b.num_rows() {
            let mut enc = DataRowEncoder::new(fields.clone());
            for (c, f) in b.columns().iter().zip(&fmts) {
                let v = cell(c.as_ref(), f, i, &opts);
                enc.encode_field_with_type_and_format(
                    &v,
                    &Type::TEXT,
                    FieldFormat::Text,
                    &PgFormatOptions::default(),
                )?;
            }
            rows.push(enc.take_row());
        }
    }
    Ok(rows)
}

async fn prepare(cfg: &Cfg, sql: &str) -> PgWireResult<Option<Arc<Prepared>>> {
    if let Some(c) = rewrite::control(sql) {
        return Ok(if c == Control::Empty {
            None
        } else {
            Some(Arc::new(Prepared {
                kind: Kind::Control(c),
            }))
        });
    }
    let ctx = session(cfg);
    let plan = engine::plan_staged(&ctx, sql).await.map_err(to_pg)?;
    Ok(Some(Arc::new(Prepared {
        kind: Kind::Plan {
            ctx,
            plan: Box::new(plan),
        },
    })))
}

/// The backend: one per server, shared by all connections.
pub struct Backend {
    cfg: Cfg,
    manager: Arc<ConnectionManager>,
    parser: Arc<PgParser>,
}

/// Parses (plans) a statement at Parse time so Describe can answer before execution.
pub struct PgParser {
    cfg: Cfg,
}

#[async_trait]
impl QueryParser for PgParser {
    type Statement = Arc<Prepared>;

    async fn parse_sql<C>(
        &self,
        _client: &C,
        sql: &str,
        _types: &[Option<Type>],
    ) -> PgWireResult<Option<Self::Statement>>
    where
        C: ClientInfo + Unpin + Send + Sync,
    {
        prepare(&self.cfg, sql).await
    }

    fn get_parameter_types(&self, stmt: &Self::Statement) -> PgWireResult<Vec<Type>> {
        let Kind::Plan { plan, .. } = &stmt.kind else {
            return Ok(vec![]);
        };
        let types = plan
            .get_parameter_types()
            .map_err(|e| pg_error("XX000", e.to_string()))?;
        Ok((1..=types.len())
            .map(|i| {
                types
                    .get(&format!("${i}"))
                    .cloned()
                    .flatten()
                    .map_or(Type::TEXT, |d| pg_type(&d))
            })
            .collect())
    }

    fn get_result_schema(
        &self,
        stmt: &Self::Statement,
        _column_format: Option<&Format>,
    ) -> PgWireResult<Vec<FieldInfo>> {
        let Kind::Plan { plan, .. } = &stmt.kind else {
            return Ok(vec![]);
        };
        Ok(fields_of(plan.schema().as_arrow()))
    }
}

impl Backend {
    /// A backend with the given limits.
    pub fn new(cfg: Cfg) -> Self {
        Self {
            parser: Arc::new(PgParser { cfg: cfg.clone() }),
            cfg,
            manager: Arc::new(ConnectionManager::new()),
        }
    }

    async fn run(&self, p: &Prepared, params: Vec<Option<String>>) -> PgWireResult<Response> {
        let (ctx, plan) = match &p.kind {
            Kind::Control(c) => {
                return Ok(match c {
                    Control::Empty => Response::EmptyQuery,
                    Control::Set => Response::Execution(Tag::new("SET")),
                    Control::Begin => Response::TransactionStart(Tag::new("BEGIN")),
                    Control::Commit => Response::TransactionEnd(Tag::new("COMMIT")),
                    Control::Rollback => Response::TransactionEnd(Tag::new("ROLLBACK")),
                });
            }
            Kind::Plan { ctx, plan } => (ctx, (**plan).clone()),
        };
        let plan = if params.is_empty() {
            plan
        } else {
            engine::bind_text_params(plan, &params).map_err(|err| {
                to_pg(StageError {
                    stage: Stage::Plan,
                    err,
                })
            })?
        };
        let max_rows = self.cfg.max_rows;
        let work = async {
            let mut stream = engine::execute(ctx, plan).await?;
            let schema = stream.schema();
            let mut batches = vec![];
            let mut rows = 0;
            while let Some(b) = stream.next().await {
                let b = b?;
                rows += b.num_rows();
                if rows > max_rows {
                    return Err(DataFusionError::ResourcesExhausted(format!(
                        "result exceeds {max_rows} rows"
                    )));
                }
                batches.push(b);
            }
            Ok::<_, DataFusionError>((schema, batches))
        };
        // Dropping `work` (deadline or client cancel) drops the stream, which stops the blocking producers.
        let (schema, batches) = match tokio::time::timeout(self.cfg.timeout, work).await {
            Err(_) => {
                return Err(pg_error(
                    "57014",
                    "canceling statement due to statement timeout".into(),
                ));
            }
            Ok(r) => r.map_err(|err| {
                to_pg(StageError {
                    stage: Stage::Exec,
                    err,
                })
            })?,
        };
        let fields = Arc::new(fields_of(&schema));
        let rows = to_rows(&fields, &batches)?;
        Ok(Response::Query(QueryResponse::new(
            fields,
            stream::iter(rows.into_iter().map(Ok)),
        )))
    }
}

#[async_trait]
impl NoopStartupHandler for Backend {
    fn connection_manager(&self) -> Option<Arc<ConnectionManager>> {
        Some(self.manager.clone())
    }
}

#[async_trait]
impl SimpleQueryHandler for Backend {
    async fn do_query<C>(&self, client: &mut C, query: &str) -> PgWireResult<Vec<Response>>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let _ = client;
        let p = match prepare(&self.cfg, query).await? {
            Some(p) => p,
            None => return Ok(vec![Response::EmptyQuery]),
        };
        Ok(vec![self.run(&p, vec![]).await?])
    }
}

#[async_trait]
impl ExtendedQueryHandler for Backend {
    type Statement = Arc<Prepared>;
    type QueryParser = PgParser;

    fn query_parser(&self) -> Arc<Self::QueryParser> {
        self.parser.clone()
    }

    async fn do_query<C>(
        &self,
        _client: &mut C,
        portal: &Portal<Self::Statement>,
        _max_rows: usize,
    ) -> PgWireResult<Response>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let mut params = Vec::with_capacity(portal.parameters.len());
        for (i, p) in portal.parameters.iter().enumerate() {
            if portal.parameter_format.is_binary(i) {
                return Err(pg_error(
                    "0A000",
                    "binary parameters are not supported".into(),
                ));
            }
            params.push(p.as_ref().map(|b| String::from_utf8_lossy(b).into_owned()));
        }
        self.run(&portal.statement.statement, params).await
    }
}

/// The handler set pgwire asks for per connection.
pub struct Handlers {
    backend: Arc<Backend>,
    cancel: Arc<DefaultCancelHandler>,
}

impl Handlers {
    /// Build the handlers.
    pub fn new(cfg: Cfg) -> Self {
        let backend = Arc::new(Backend::new(cfg));
        let cancel = Arc::new(DefaultCancelHandler::new(backend.manager.clone()));
        Self { backend, cancel }
    }
}

impl PgWireServerHandlers for Handlers {
    fn simple_query_handler(&self) -> Arc<impl SimpleQueryHandler> {
        self.backend.clone()
    }
    fn extended_query_handler(&self) -> Arc<impl ExtendedQueryHandler> {
        self.backend.clone()
    }
    fn startup_handler(&self) -> Arc<impl StartupHandler> {
        self.backend.clone()
    }
    fn cancel_handler(&self) -> Arc<impl CancelHandler> {
        self.cancel.clone()
    }
}

/// Accept connections forever (no TLS: `process_socket` answers an SSLRequest with `N`).
pub async fn serve(listener: TcpListener, cfg: Cfg) {
    let handlers = Arc::new(Handlers::new(cfg));
    loop {
        let Ok((sock, _)) = listener.accept().await else {
            continue;
        };
        let h = handlers.clone();
        tokio::spawn(async move {
            let _ = process_socket(sock, None, h).await;
        });
    }
}
