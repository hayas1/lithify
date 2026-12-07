use crate::sink::TablePath;
use lithify_schema::event::{MalformedEvent, SchemaChange, TableChange};
use lithify_schema::listener::{CatalogModel, OutOfOrder};
use lithify_schema::model::{TableId, TableModel};
use lithify_schema::position::Position;
use lithify_schema::source::{ChangeLog, ColumnPath, SchemaHistory};
use lithify_schema::ts::{Event, Ts};
use lithify_schema::window::Window;

pub trait SchemaChangeLog: ChangeLog {
    type Record;
    // How the tables standing when a window opens, and the schema changes within it, are read.
    type History: SchemaHistoryRead;

    fn ddl_landed_table(&self) -> TablePath;

    fn schema_change(
        &self,
        record: Self::Record,
    ) -> Result<SchemaChange<Self::Position>, MalformedEvent>;
}

// How the tables a change log holds rows of are told apart and where those rows show their
// columns, so the tables can be read off them when no schema change says what they are.
pub trait LandedShape: ChangeLog {
    // The table whose row changes landed under `name`, if they are row changes at all.
    fn landed_table_id(&self, name: &str) -> Option<TableId>;

    fn landed_columns(&self) -> ColumnPath;

    fn landed_key(&self) -> ColumnPath;

    // The position before any the log holds, which tables read off their rows are taken to have
    // stood since.
    fn earliest(&self) -> Self::Position;
}

// Reads the schema history of a window: the tables standing when it opens, and the schema changes
// within it.
pub trait SchemaHistoryRead {
    async fn history<K, L, E>(
        client: &K,
        log: &L,
        window: &Window,
    ) -> Result<SchemaHistory<L::Position>, E>
    where
        K: SchemaChangeStream<L> + ?Sized,
        L: SchemaChangeLog + LandedShape,
        K::Error: Into<E>;
}

// The tables standing when a window opens are those the schema changes before it leave, replayed
// from the first, and the schema changes within it are read as they landed.
pub struct ReplayedStatements;

impl SchemaHistoryRead for ReplayedStatements {
    async fn history<K, L, E>(
        client: &K,
        log: &L,
        window: &Window,
    ) -> Result<SchemaHistory<L::Position>, E>
    where
        K: SchemaChangeStream<L> + ?Sized,
        L: SchemaChangeLog + LandedShape,
        K::Error: Into<E>,
    {
        Ok(SchemaHistory::new(
            client
                .collected::<E>(log, &Window::until(*window.from()))
                .await?,
            client.collected::<E>(log, window).await?,
        ))
    }
}

// For a source whose connector publishes no schema change, as the PostgreSQL connector of Debezium
// does not: the tables standing when a window opens are those whose rows landed, shaped as the
// rows show them and taken to have stood so from the earliest position on, and no schema change
// falls within it.
pub struct LandedTables;

impl SchemaHistoryRead for LandedTables {
    async fn history<K, L, E>(
        client: &K,
        log: &L,
        _: &Window,
    ) -> Result<SchemaHistory<L::Position>, E>
    where
        K: SchemaChangeStream<L> + ?Sized,
        L: SchemaChangeLog + LandedShape,
        K::Error: Into<E>,
    {
        let tables = client.landed_tables(log).await.map_err(Into::into)?;
        let standing = SchemaChange::new(
            log.earliest(),
            Ts::epoch(),
            "",
            tables.into_iter().map(TableChange::Created).collect(),
            Vec::new(),
        )
        .captured();

        Ok(SchemaHistory::new(vec![standing], Vec::new()))
    }
}

pub trait RowChangeLog: ChangeLog {
    fn dml_landed_table(&self, table: &TableId) -> TablePath;

    fn operation(&self) -> ColumnPath;

    fn before(&self) -> ColumnPath;

    fn after(&self) -> ColumnPath;
}

pub trait ChangeLogs {
    type Position: Position;
    type SchemaChangeLog: SchemaChangeLog<Position = Self::Position> + LandedShape;
    type RowChangeLog: RowChangeLog<Position = Self::Position>;

    fn schema_changes(&self) -> &Self::SchemaChangeLog;

    fn row_changes(&self) -> &Self::RowChangeLog;
}

// The log stays a parameter of the trait rather than of its methods: each warehouse decodes the
// records of a log its own way (DuckDB with FromSql, BigQuery with TryFrom<Row>), a bound a method
// could not take on per warehouse, and naming the row instead would need a higher-ranked bound
// over the lifetime of a DuckDB row.
pub trait SchemaChangeStream<L: SchemaChangeLog + LandedShape> {
    type Error: std::error::Error;
    type Changes<'a>: SchemaChanges<L, Error = Self::Error>
    where
        Self: 'a,
        L: 'a;

    async fn schema_changes<'a>(
        &'a self,
        log: &'a L,
        window: &Window,
    ) -> Result<Self::Changes<'a>, Self::Error>;

    // The tables whose row changes landed, each shaped as its rows show it.
    async fn landed_tables(&self, log: &L) -> Result<Vec<TableModel>, Self::Error>;

    async fn each_schema_change<E>(
        &self,
        log: &L,
        window: &Window,
        mut visit: impl FnMut(SchemaChange<L::Position>) -> Result<(), E>,
    ) -> Result<(), E>
    where
        Self::Error: Into<E>,
    {
        let mut changes = self.schema_changes(log, window).await.map_err(Into::into)?;

        for change in changes.stream().map_err(Into::into)? {
            visit(change.map_err(Into::into)?)?;
        }

        Ok(())
    }

    async fn history<E>(&self, log: &L, window: &Window) -> Result<SchemaHistory<L::Position>, E>
    where
        Self::Error: Into<E>,
    {
        L::History::history::<Self, L, E>(self, log, window).await
    }

    async fn collected<E>(
        &self,
        log: &L,
        window: &Window,
    ) -> Result<Vec<SchemaChange<L::Position>>, E>
    where
        Self::Error: Into<E>,
    {
        let mut changes = Vec::new();

        self.each_schema_change::<E>(log, window, |change| {
            changes.push(change);
            Ok(())
        })
        .await?;

        Ok(changes)
    }

    async fn catalog_at<E>(&self, log: &L, at: Ts<Event>) -> Result<CatalogModel<L::Position>, E>
    where
        Self::Error: Into<E>,
        E: From<OutOfOrder>,
    {
        Ok(self
            .history::<E>(log, &Window::new(at, at))
            .await?
            .replay::<OutOfOrder, ()>(&(), &mut ())?)
    }

    async fn table<E>(
        &self,
        log: &L,
        table: &TableId,
        at: Ts<Event>,
    ) -> Result<Option<TableModel>, E>
    where
        Self::Error: Into<E>,
        E: From<OutOfOrder>,
    {
        let catalog = self.catalog_at::<E>(log, at).await?;

        Ok(catalog.table(table).cloned())
    }
}

pub type Streamed<P, E> = Result<SchemaChange<P>, E>;

pub trait SchemaChanges<L: SchemaChangeLog> {
    type Error: std::error::Error;

    fn stream(
        &mut self,
    ) -> Result<impl Iterator<Item = Streamed<L::Position, Self::Error>>, Self::Error>;
}
