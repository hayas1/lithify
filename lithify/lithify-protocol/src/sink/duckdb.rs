#[cfg(feature = "duckdb")]
pub mod client;
pub mod config;
#[cfg(feature = "duckdb")]
pub mod from_sql;
#[cfg(feature = "duckdb")]
pub mod store;

use lithify_build::sink::{ChangeLogSql, Namespace, TablePath, UnsupportedColumn, WarehouseSql};
use lithify_build::sql::SqlString;
use lithify_schema::model::ColumnType;
use lithify_schema::source::ColumnPath;

use crate::landing::Landing;
use crate::source::CdcFormat;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DuckDbWarehouse {
    change_log: Namespace,
    store: Option<config::Store>,
}

impl DuckDbWarehouse {
    pub fn new(change_log: impl Into<Namespace>) -> Self {
        Self {
            change_log: change_log.into(),
            store: None,
        }
    }

    pub fn over(change_log: impl Into<Namespace>, store: config::Store) -> Self {
        Self {
            change_log: change_log.into(),
            store: Some(store),
        }
    }
}
impl WarehouseSql for DuckDbWarehouse {
    fn identifier(&self, name: &str) -> SqlString {
        SqlString::from(format!("\"{name}\""))
    }

    fn table_ref(&self, table: &TablePath) -> SqlString {
        match &self.store {
            Some(store) => store.scan(table),
            None => SqlString::from(format!(
                "{}.{}",
                self.namespace_ref(table.namespace()),
                self.identifier(table.name())
            )),
        }
    }

    fn create_table(&self, table: &TablePath, columns: &[(SqlString, SqlString)]) -> SqlString {
        let Some(store) = &self.store else {
            let columns: Vec<_> = columns
                .iter()
                .map(|(name, column_type)| format!("{name} {column_type}"))
                .collect();

            return SqlString::from(format!(
                "CREATE TABLE IF NOT EXISTS {} ({})",
                self.table_ref(table),
                columns.join(", ")
            ));
        };
        let nulls: Vec<_> = columns
            .iter()
            .map(|(name, column_type)| format!("CAST(NULL AS {column_type}) AS {name}"))
            .collect();

        store.replace(
            table,
            &SqlString::from(format!("SELECT {} LIMIT 0", nulls.join(", "))),
        )
    }

    fn create_table_as(&self, table: &TablePath, select: &SqlString) -> SqlString {
        match &self.store {
            Some(store) => store.replace(table, select),
            None => SqlString::from(format!(
                "CREATE OR REPLACE TABLE {} AS\n{select}",
                self.table_ref(table)
            )),
        }
    }

    fn create_view(&self, view: &TablePath, select: &SqlString) -> SqlString {
        match &self.store {
            Some(store) => store.replace(view, select),
            None => SqlString::from(format!(
                "CREATE OR REPLACE VIEW {} AS\n{select}",
                self.table_ref(view)
            )),
        }
    }

    fn insert(&self, table: &TablePath, columns: &[SqlString], select: &SqlString) -> SqlString {
        let columns: Vec<_> = columns.iter().map(SqlString::to_string).collect();

        match &self.store {
            Some(store) => store.append(
                table,
                &SqlString::from(format!(
                    "SELECT * FROM (\n{select}\n) AS {}({})",
                    self.identifier("inserted"),
                    columns.join(", ")
                )),
            ),
            None => SqlString::from(format!(
                "INSERT INTO {} ({})\n{select}",
                self.table_ref(table),
                columns.join(", ")
            )),
        }
    }

    fn column_type(&self, column_type: &ColumnType) -> Result<SqlString, UnsupportedColumn> {
        match column_type {
            ColumnType::Bool => Ok(SqlString::from("BOOLEAN")),
            ColumnType::Int16 => Ok(SqlString::from("SMALLINT")),
            ColumnType::Int32 => Ok(SqlString::from("INTEGER")),
            ColumnType::Int64 => Ok(SqlString::from("BIGINT")),
            ColumnType::Float32 => Ok(SqlString::from("REAL")),
            ColumnType::Float64 => Ok(SqlString::from("DOUBLE")),
            ColumnType::Decimal { precision, scale } => {
                Ok(SqlString::from(format!("DECIMAL({precision}, {scale})")))
            }
            ColumnType::Text => Ok(SqlString::from("VARCHAR")),
            ColumnType::Bytes => Ok(SqlString::from("BLOB")),
            ColumnType::Date => Ok(SqlString::from("DATE")),
            ColumnType::Time => Ok(SqlString::from("TIME")),
            ColumnType::Timestamp => Ok(SqlString::from("TIMESTAMP")),
            ColumnType::ZonedTimestamp => Ok(SqlString::from("TIMESTAMPTZ")),
            ColumnType::Json => Ok(SqlString::from("JSON")),
            ColumnType::Array(element) => {
                Ok(SqlString::from(format!("{}[]", self.column_type(element)?)))
            }
            unsupported @ ColumnType::Unsupported(_) => Err(UnsupportedColumn::new(unsupported)),
        }
    }

    fn unix_millis(&self, expression: &SqlString) -> SqlString {
        SqlString::from(format!("epoch_ms({expression})"))
    }

    fn select_existence(&self, table: &TablePath) -> SqlString {
        if let Some(store) = &self.store {
            return store.existence(table);
        }

        SqlString::from(format!(
            "SELECT COUNT(*) AS {} FROM information_schema.tables WHERE table_schema = {} AND table_name = {}",
            self.identifier("count"),
            self.literal(&table.namespace().to_string()),
            self.literal(table.name())
        ))
    }

    fn timestamp_millis(&self, milliseconds: i64) -> SqlString {
        SqlString::from(format!(
            "(TIMESTAMPTZ '1970-01-01 00:00:00+00' + INTERVAL ({milliseconds}) MILLISECOND)"
        ))
    }

    fn cast_or_null(
        &self,
        expression: &SqlString,
        column_type: &ColumnType,
    ) -> Result<SqlString, UnsupportedColumn> {
        Ok(SqlString::from(format!(
            "TRY_CAST({expression} AS {})",
            self.column_type(column_type)?
        )))
    }

    fn read(
        &self,
        expression: &SqlString,
        column_type: &ColumnType,
    ) -> Result<SqlString, UnsupportedColumn> {
        match column_type {
            ColumnType::Date => Ok(SqlString::from(format!(
                "(DATE '1970-01-01' + ({expression})::INTEGER)"
            ))),
            ColumnType::Time => Ok(SqlString::from(format!(
                "(TIME '00:00:00' + INTERVAL (({expression})::BIGINT) MICROSECOND)"
            ))),
            ColumnType::Timestamp => Ok(SqlString::from(format!(
                "make_timestamp(({expression})::BIGINT)"
            ))),
            other => Ok(SqlString::from(format!(
                "CAST({expression} AS {})",
                self.column_type(other)?
            ))),
        }
    }
}

impl DuckDbWarehouse {
    // The name of each table landed in the change log, one row each.
    pub fn select_landed_tables(&self) -> SqlString {
        match &self.store {
            Some(store) => store.landed(&self.change_log),
            None => SqlString::from(format!(
                "SELECT table_name AS {} FROM information_schema.tables WHERE table_schema = {}",
                self.identifier("name"),
                self.literal(&self.change_log.to_string())
            )),
        }
    }

    // The fields of the struct at `path` in a landed table, one row each, named and typed.
    pub fn describe_fields(&self, table: &TablePath, path: &ColumnPath) -> SqlString {
        SqlString::from(format!(
            "SELECT column_name, column_type FROM (DESCRIBE SELECT unnest({}) FROM {})",
            self.path(path),
            self.table_ref(table)
        ))
    }

    // When the first row of a landed table took place and was processed, in milliseconds.
    pub fn select_first_landed(
        &self,
        table: &TablePath,
        event_time: &ColumnPath,
        processing_time: &ColumnPath,
    ) -> SqlString {
        SqlString::from(format!(
            "SELECT min({}), min({}) FROM {}",
            self.path(event_time),
            self.path(processing_time),
            self.table_ref(table)
        ))
    }

    // The type a field landed as, which is the type its connector wrote rather than the one the
    // source declares: a date landed as the days since the epoch reads as a whole number.
    pub fn landed_column_type(&self, landed: &str) -> ColumnType {
        match landed {
            "BOOLEAN" => ColumnType::Bool,
            "TINYINT" | "SMALLINT" => ColumnType::Int16,
            "INTEGER" => ColumnType::Int32,
            "BIGINT" => ColumnType::Int64,
            "FLOAT" => ColumnType::Float32,
            "DOUBLE" => ColumnType::Float64,
            "VARCHAR" => ColumnType::Text,
            "BLOB" => ColumnType::Bytes,
            "DATE" => ColumnType::Date,
            "TIME" => ColumnType::Time,
            "TIMESTAMP" => ColumnType::Timestamp,
            "TIMESTAMP WITH TIME ZONE" => ColumnType::ZonedTimestamp,
            "JSON" => ColumnType::Json,
            unsupported => match unsupported.strip_suffix("[]") {
                Some(element) => ColumnType::Array(Box::new(self.landed_column_type(element))),
                None => ColumnType::Unsupported(unsupported.to_owned()),
            },
        }
    }
}

impl ChangeLogSql for DuckDbWarehouse {
    fn change_log_namespace(&self) -> &Namespace {
        &self.change_log
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct S3Sink;

impl<C: CdcFormat> Landing<C> for S3Sink {
    type Warehouse = DuckDbWarehouse;

    fn envelope(&self) -> Option<ColumnPath> {
        Some(ColumnPath::from("value"))
    }

    fn landed_table(&self, change_log: &Namespace, topic: &str) -> TablePath {
        TablePath::new(change_log.clone(), topic)
    }

    fn landed_topic(&self, name: &str) -> Option<String> {
        Some(name.to_owned())
    }

    fn key(&self) -> ColumnPath {
        ColumnPath::from("key")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_view_over_a_store_is_written_as_a_table_since_a_store_keeps_no_view() {
        let warehouse = DuckDbWarehouse::over("cdc", s3("http://rustfs:9000"));
        let view = TablePath::new("mysql_shop_scd1", "people");
        let select = SqlString::from("SELECT 1");

        assert_eq!(
            warehouse.create_view(&view, &select),
            warehouse.create_table_as(&view, &select)
        );
        assert!(
            DuckDbWarehouse::new("cdc")
                .create_view(&view, &select)
                .as_str()
                .starts_with("CREATE OR REPLACE VIEW")
        );
    }
    use crate::landing::Landed;
    use crate::sink::duckdb::config::tests::s3;
    use crate::source::debezium::Debezium;
    use crate::source::debezium::mysql::MySql;
    use lithify_schema::model::ColumnModel;
    use lithify_schema::position::Coordinate;
    use lithify_schema::ts::Ts;
    use lithify_schema::window::Window;

    fn read(column_type: ColumnType) -> SqlString {
        DuckDbWarehouse::new("mysql_shop_cdc")
            .read(&SqlString::from("\"after\".\"amount\""), &column_type)
            .unwrap()
    }

    #[test]
    fn a_column_is_filled_with_its_default_or_else_with_null() {
        let warehouse = DuckDbWarehouse::new("mysql_shop_cdc");
        let with_default =
            ColumnModel::new("note", "VARCHAR", ColumnType::Text, true, Some("none"));
        let without = ColumnModel::new("note", "VARCHAR", ColumnType::Text, true, None);

        assert_eq!(
            warehouse.fill(&with_default).unwrap(),
            "TRY_CAST('none' AS VARCHAR)"
        );
        assert_eq!(warehouse.fill(&without).unwrap(), "CAST(NULL AS VARCHAR)");
    }

    #[test]
    fn a_coordinate_is_written_as_a_literal_or_a_number() {
        let warehouse = DuckDbWarehouse::new("mysql_shop_cdc");

        assert_eq!(
            warehouse.coordinate(&Coordinate::Text("binlog.000002".to_owned())),
            "'binlog.000002'"
        );
        assert_eq!(warehouse.coordinate(&Coordinate::Number(448)), "448");
    }

    #[test]
    fn a_value_that_cannot_take_the_type_of_its_column_is_cast_into_null() {
        assert_eq!(
            DuckDbWarehouse::new("mysql_shop_cdc")
                .cast_or_null(
                    &SqlString::from("'CURRENT_TIMESTAMP'"),
                    &ColumnType::Timestamp
                )
                .unwrap(),
            "TRY_CAST('CURRENT_TIMESTAMP' AS TIMESTAMP)"
        );
    }

    #[test]
    fn whole_numbers_keep_the_width_the_source_declared() {
        assert_eq!(
            DuckDbWarehouse::new("mysql_shop_cdc")
                .column_type(&ColumnType::Int16)
                .unwrap(),
            "SMALLINT"
        );
        assert_eq!(
            DuckDbWarehouse::new("mysql_shop_cdc")
                .column_type(&ColumnType::Int32)
                .unwrap(),
            "INTEGER"
        );
        assert_eq!(
            DuckDbWarehouse::new("mysql_shop_cdc")
                .column_type(&ColumnType::Int64)
                .unwrap(),
            "BIGINT"
        );
    }

    #[test]
    fn a_decimal_keeps_the_precision_and_scale_the_source_declared() {
        assert_eq!(
            DuckDbWarehouse::new("mysql_shop_cdc")
                .column_type(&ColumnType::Decimal {
                    precision: 12,
                    scale: 2
                })
                .unwrap(),
            "DECIMAL(12, 2)"
        );
    }

    #[test]
    fn a_decimal_is_read_from_the_string_debezium_publishes() {
        assert_eq!(
            read(ColumnType::Decimal {
                precision: 12,
                scale: 2
            }),
            "CAST(\"after\".\"amount\" AS DECIMAL(12, 2))"
        );
    }

    #[test]
    fn a_date_is_read_from_the_days_debezium_counts_since_the_epoch() {
        assert_eq!(
            read(ColumnType::Date),
            "(DATE '1970-01-01' + (\"after\".\"amount\")::INTEGER)"
        );
    }

    #[test]
    fn a_timestamp_is_read_from_the_microseconds_debezium_counts_since_the_epoch() {
        assert_eq!(
            read(ColumnType::Timestamp),
            "make_timestamp((\"after\".\"amount\")::BIGINT)"
        );
    }

    #[test]
    fn a_zoned_timestamp_is_read_from_the_text_debezium_publishes() {
        assert_eq!(
            read(ColumnType::ZonedTimestamp),
            "CAST(\"after\".\"amount\" AS TIMESTAMPTZ)"
        );
    }

    #[test]
    fn an_array_takes_the_type_of_its_elements() {
        assert_eq!(
            DuckDbWarehouse::new("mysql_shop_cdc")
                .column_type(&ColumnType::Array(Box::new(ColumnType::Text)))
                .unwrap(),
            "VARCHAR[]"
        );
    }

    #[test]
    fn a_type_no_dialect_mapped_has_no_column() {
        let unsupported = ColumnType::Unsupported("tsvector".to_owned());

        assert_eq!(
            DuckDbWarehouse::new("mysql_shop_cdc")
                .column_type(&unsupported)
                .unwrap_err(),
            UnsupportedColumn::new(&unsupported)
        );
    }
    #[test]
    fn the_schema_changes_of_a_window_are_read_from_the_envelope_in_the_order_of_their_processing_time_then_position()
     {
        let log = Landed::new(
            Debezium::new("mysql", MySql),
            S3Sink,
            &DuckDbWarehouse::new("mysql_shop_cdc"),
        );
        let window = Window::new(Ts::try_from(0).unwrap(), Ts::try_from(10).unwrap());

        assert_eq!(
            DuckDbWarehouse::new("mysql_shop_cdc").select_schema_changes(&log, &window),
            concat!(
                "SELECT \"value\"\n",
                "FROM \"mysql_shop_cdc\".\"mysql\"\n",
                "WHERE \"value\".\"source\".\"ts_ms\" >= 0 AND \"value\".\"source\".\"ts_ms\" < 10\n",
                "ORDER BY \"value\".\"ts_ms\", \"value\".\"source\".\"file\", \"value\".\"source\".\"pos\"",
            )
        );
    }

    #[test]
    fn a_change_log_lives_in_the_database_unless_it_was_sunk_into_object_storage() {
        assert_eq!(
            DuckDbWarehouse::new("mysql_shop_cdc")
                .table_ref(&TablePath::new("mysql_shop_cdc", "mysql")),
            "\"mysql_shop_cdc\".\"mysql\""
        );
        assert_eq!(
            DuckDbWarehouse::over("mysql_shop_cdc", s3("http://rustfs:9000"))
                .table_ref(&TablePath::new("mysql_shop_cdc", "mysql")),
            "read_parquet('s3://lithify/mysql_shop_cdc/mysql/*.parquet', union_by_name = true)"
        );
    }

    fn lake() -> DuckDbWarehouse {
        DuckDbWarehouse::over("mysql_shop_cdc", s3("http://rustfs:9000"))
    }

    #[test]
    fn what_is_built_lives_beside_the_change_log_in_object_storage_once_one_is_named() {
        let customers = TablePath::new("mysql_shop", "customers");

        assert_eq!(
            DuckDbWarehouse::new("mysql_shop_cdc").table_ref(&customers),
            "\"mysql_shop\".\"customers\""
        );
        assert_eq!(
            lake().table_ref(&customers),
            "read_parquet('s3://lithify/mysql_shop/customers/*.parquet', union_by_name = true)"
        );
    }

    #[test]
    fn a_table_built_into_object_storage_is_one_file_replaced_whole() {
        assert_eq!(
            lake().create_table_as(
                &TablePath::new("mysql_shop", "customers_20260920"),
                &SqlString::from("SELECT 1 AS id")
            ),
            "COPY (\nSELECT 1 AS id\n) TO 's3://lithify/mysql_shop/customers_20260920/customers_20260920.parquet' (FORMAT parquet)"
        );
    }

    #[test]
    fn a_table_created_in_object_storage_is_a_file_holding_its_columns_alone() {
        assert_eq!(
            lake().create_table(
                &TablePath::new("mysql_shop", "_lithify_log"),
                &[
                    (SqlString::from("\"id\""), SqlString::from("BIGINT")),
                    (SqlString::from("\"run_id\""), SqlString::from("VARCHAR"))
                ]
            ),
            "COPY (\nSELECT CAST(NULL AS BIGINT) AS \"id\", CAST(NULL AS VARCHAR) AS \"run_id\" LIMIT 0\n) TO 's3://lithify/mysql_shop/_lithify_log/_lithify_log.parquet' (FORMAT parquet)"
        );
    }

    #[test]
    fn rows_inserted_into_object_storage_are_appended_as_a_file_of_their_own() {
        assert_eq!(
            lake().insert(
                &TablePath::new("mysql_shop", "_lithify_log"),
                &[SqlString::from("\"id\""), SqlString::from("\"run_id\"")],
                &SqlString::from("SELECT 1, 'run'")
            ),
            "COPY (\nSELECT * FROM (\nSELECT 1, 'run'\n) AS \"inserted\"(\"id\", \"run_id\")\n) TO 's3://lithify/mysql_shop/_lithify_log' (FORMAT parquet, FILENAME_PATTERN '_lithify_log_{uuid}', PER_THREAD_OUTPUT true, APPEND true)"
        );
    }

    #[test]
    fn a_table_in_object_storage_exists_once_a_file_of_it_does() {
        assert_eq!(
            lake().select_existence(&TablePath::new("mysql_shop", "customers")),
            "SELECT COUNT(*) AS \"count\" FROM glob('s3://lithify/mysql_shop/customers/*.parquet')"
        );
    }
}
