#[cfg(feature = "bigquery")]
pub mod client;
pub mod config;
#[cfg(feature = "bigquery")]
pub mod from_sql;

use lithify_build::sink::{ChangeLogSql, Namespace, TablePath, UnsupportedColumn, WarehouseSql};
use lithify_build::sql::SqlString;
use lithify_schema::model::ColumnType;
use lithify_schema::source::ColumnPath;

use crate::landing::Landing;
use crate::source::CdcFormat;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BigQueryWarehouse {
    project: String,
    change_log: Namespace,
}

impl BigQueryWarehouse {
    pub fn new(project: &str, change_log: impl Into<Namespace>) -> Self {
        Self {
            project: project.to_owned(),
            change_log: change_log.into(),
        }
    }

    pub fn project(&self) -> &str {
        &self.project
    }

    fn dataset<'a>(&'a self, namespace: &'a Namespace) -> [&'a str; 2] {
        let mut parts = namespace.parts().rev();
        let dataset = parts.next().unwrap_or_default();

        [parts.next().unwrap_or(&self.project), dataset]
    }
}
impl WarehouseSql for BigQueryWarehouse {
    fn identifier(&self, name: &str) -> SqlString {
        SqlString::from(format!("`{name}`"))
    }

    fn namespace_ref(&self, namespace: &Namespace) -> SqlString {
        SqlString::from(
            self.dataset(namespace)
                .map(|part| self.identifier(part).to_string())
                .join("."),
        )
    }

    fn table_ref(&self, table: &TablePath) -> SqlString {
        SqlString::from(format!(
            "{}.{}",
            self.namespace_ref(table.namespace()),
            self.identifier(table.name())
        ))
    }

    fn literal(&self, text: &str) -> SqlString {
        SqlString::from(format!(
            "'{}'",
            text.replace('\\', "\\\\").replace('\'', "\\'")
        ))
    }

    fn column_type(&self, column_type: &ColumnType) -> Result<SqlString, UnsupportedColumn> {
        match column_type {
            ColumnType::Bool => Ok(SqlString::from("BOOL")),
            ColumnType::Int16 | ColumnType::Int32 | ColumnType::Int64 => {
                Ok(SqlString::from("INT64"))
            }
            ColumnType::Float32 | ColumnType::Float64 => Ok(SqlString::from("FLOAT64")),
            ColumnType::Decimal { precision, scale } => {
                Ok(SqlString::from(format!("NUMERIC({precision}, {scale})")))
            }
            ColumnType::Text => Ok(SqlString::from("STRING")),
            ColumnType::Bytes => Ok(SqlString::from("BYTES")),
            ColumnType::Date => Ok(SqlString::from("DATE")),
            ColumnType::Time => Ok(SqlString::from("TIME")),
            ColumnType::Timestamp => Ok(SqlString::from("DATETIME")),
            ColumnType::ZonedTimestamp => Ok(SqlString::from("TIMESTAMP")),
            ColumnType::Json => Ok(SqlString::from("JSON")),
            ColumnType::Array(element) => Ok(SqlString::from(format!(
                "ARRAY<{}>",
                self.column_type(element)?
            ))),
            unsupported @ ColumnType::Unsupported(_) => Err(UnsupportedColumn::new(unsupported)),
        }
    }

    fn unix_millis(&self, expression: &SqlString) -> SqlString {
        SqlString::from(format!("UNIX_MILLIS({expression})"))
    }

    fn select_existence(&self, table: &TablePath) -> SqlString {
        SqlString::from(format!(
            "SELECT COUNT(*) AS {} FROM {}.INFORMATION_SCHEMA.TABLES WHERE table_name = {}",
            self.identifier("count"),
            self.namespace_ref(table.namespace()),
            self.literal(table.name())
        ))
    }

    fn timestamp_millis(&self, milliseconds: i64) -> SqlString {
        SqlString::from(format!("TIMESTAMP_MILLIS({milliseconds})"))
    }

    fn cast_or_null(
        &self,
        expression: &SqlString,
        column_type: &ColumnType,
    ) -> Result<SqlString, UnsupportedColumn> {
        Ok(SqlString::from(format!(
            "SAFE_CAST({expression} AS {})",
            self.column_type(column_type)?
        )))
    }

    fn read(
        &self,
        expression: &SqlString,
        column_type: &ColumnType,
    ) -> Result<SqlString, UnsupportedColumn> {
        match column_type {
            ColumnType::Json => Ok(SqlString::from(format!("PARSE_JSON({expression})"))),
            other => Ok(SqlString::from(format!(
                "CAST({expression} AS {})",
                self.column_type(other)?
            ))),
        }
    }
}

impl ChangeLogSql for BigQueryWarehouse {
    fn change_log_namespace(&self) -> &Namespace {
        &self.change_log
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct BigQuerySink;

impl<C: CdcFormat> Landing<C> for BigQuerySink {
    type Warehouse = BigQueryWarehouse;

    fn envelope(&self) -> Option<ColumnPath> {
        None
    }

    fn landed_table(&self, change_log: &Namespace, topic: &str) -> TablePath {
        TablePath::new(
            change_log.clone(),
            &topic
                .chars()
                .map(|character| match character.is_ascii_alphanumeric() {
                    true => character,
                    false => '_',
                })
                .collect::<String>(),
        )
    }

    // A topic is sanitized into the name of its table, so the name cannot tell it back.
    fn landed_topic(&self, _: &str) -> Option<String> {
        None
    }

    fn key(&self) -> ColumnPath {
        ColumnPath::from("_kafka_key")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::landing::Landed;
    use crate::source::debezium::Debezium;
    use crate::source::debezium::mysql::MySql;

    use chrono::DateTime;
    use lithify_build::sink::{ChangeLogSql, TablePath, UnsupportedColumn};
    use lithify_pipeline::build_log::{
        BuildLog, BuildLogQuery, Latest, Run, Series, Status, TableBuilt,
    };
    use lithify_schema::model::{ColumnType, TableId};
    use lithify_schema::ts::Ts;
    use lithify_schema::window::Window;
    use ulid::Ulid;

    fn bigquery() -> BigQueryWarehouse {
        BigQueryWarehouse::new("local-project", "mysql_shop_cdc")
    }

    fn read(column_type: ColumnType) -> SqlString {
        bigquery()
            .read(&SqlString::from("`after`.`amount`"), &column_type)
            .unwrap()
    }

    #[test]
    fn a_value_that_cannot_take_the_type_of_its_column_is_cast_into_null() {
        assert_eq!(
            bigquery()
                .cast_or_null(
                    &SqlString::from("'CURRENT_TIMESTAMP'"),
                    &ColumnType::Timestamp
                )
                .unwrap(),
            "SAFE_CAST('CURRENT_TIMESTAMP' AS DATETIME)"
        );
    }

    #[test]
    fn a_build_log_is_created_with_the_types_bigquery_has_for_its_columns() {
        assert_eq!(
            BuildLog::create_table(&bigquery(), &Namespace::from("mysql_shop")).unwrap(),
            "CREATE TABLE IF NOT EXISTS `local-project`.`mysql_shop`.`_lithify_log` (`id` INT64, `run_id` STRING, `started_at` TIMESTAMP, `artifact` STRING, `schedule` STRING, `source` STRING, `capture` STRING, `table_from` STRING, `table_to` STRING, `lifecycle` STRING, `base` STRING, `target` STRING, `window_from` TIMESTAMP, `window_to` TIMESTAMP, `status` STRING, `finished_at` TIMESTAMP, `error` STRING, `version` STRING)"
        );
    }

    #[test]
    fn a_build_log_is_appended_under_the_next_id_with_its_instants_in_milliseconds() {
        let log = TableBuilt::new(
            Some(TableId::new("shop", "customers")),
            Some(TableId::new("shop", "clients")),
            Some(TablePath::new("mysql_shop", "customers_20260919")),
            Some(TablePath::new("mysql_shop", "customers_20260920")),
            Window::new(
                Ts::try_from(1789862400000).unwrap(),
                Ts::try_from(1789948800000).unwrap(),
            ),
            Status::Succeeded,
            Ts::from(chrono::DateTime::from_timestamp_millis(1789949000000).unwrap()),
        )
        .logged(
            &Run::new(
                Ulid::nil(),
                Ts::from(DateTime::UNIX_EPOCH),
                "primary",
                "{}",
                "0.1.0",
            ),
            &Series::new("snapshot".into(), "daily"),
        );

        assert_eq!(
            BuildLog::insert(
                std::slice::from_ref(&log),
                &bigquery(),
                &Namespace::from("mysql_shop")
            )
            .unwrap(),
            "INSERT INTO `local-project`.`mysql_shop`.`_lithify_log` (`id`, `run_id`, `started_at`, `artifact`, `schedule`, `source`, `capture`, `table_from`, `table_to`, `lifecycle`, `base`, `target`, `window_from`, `window_to`, `status`, `finished_at`, `error`, `version`)\nSELECT COALESCE(MAX(`id`), 0) + 1, '00000000000000000000000000', TIMESTAMP_MILLIS(0), 'snapshot', 'daily', 'primary', '{}', 'shop.customers', 'shop.clients', 'renamed', 'mysql_shop.customers_20260919', 'mysql_shop.customers_20260920', TIMESTAMP_MILLIS(1789862400000), TIMESTAMP_MILLIS(1789948800000), 'succeeded', TIMESTAMP_MILLIS(1789949000000), NULL, '0.1.0'\nFROM `local-project`.`mysql_shop`.`_lithify_log`"
        );
    }

    const COLUMNS: &str = "`run_id`, UNIX_MILLIS(`started_at`) AS `started_at`, `artifact`, `schedule`, `source`, `capture`, `table_from`, `table_to`, `lifecycle`, `base`, `target`, UNIX_MILLIS(`window_from`) AS `window_from`, UNIX_MILLIS(`window_to`) AS `window_to`, `status`, UNIX_MILLIS(`finished_at`) AS `finished_at`, `error`, `version`";

    #[test]
    fn a_build_log_is_read_by_the_latest_success_under_each_name_a_table_still_goes_by() {
        assert_eq!(
            Latest::Succeeded.select(&bigquery(), &Namespace::from("mysql_shop")),
            format!(
                "SELECT {COLUMNS}\nFROM `local-project`.`mysql_shop`.`_lithify_log` AS `latest`\nWHERE `latest`.`table_to` IS NOT NULL AND `latest`.`status` = 'succeeded' AND NOT EXISTS (SELECT 1 FROM `local-project`.`mysql_shop`.`_lithify_log` AS `departed` WHERE `departed`.`artifact` = `latest`.`artifact` AND `departed`.`schedule` = `latest`.`schedule` AND `departed`.`table_from` = `latest`.`table_to` AND `departed`.`lifecycle` IN ('renamed', 'dropped') AND `departed`.`window_from` >= `latest`.`window_to` AND `departed`.`status` = 'succeeded')\nQUALIFY ROW_NUMBER() OVER (PARTITION BY `artifact`, `schedule`, `table_to` ORDER BY `id` DESC) = 1\nORDER BY `artifact`, `schedule`, `table_to`"
            )
            .as_str()
        );
    }

    #[test]
    fn a_build_log_is_read_whole_from_the_newest_record() {
        assert_eq!(
            BuildLogQuery::All.select(&bigquery(), &Namespace::from("mysql_shop")),
            format!(
                "SELECT {COLUMNS}\nFROM `local-project`.`mysql_shop`.`_lithify_log`\nORDER BY `id` DESC"
            )
            .as_str()
        );
    }

    #[test]
    fn a_build_log_is_read_by_the_latest_success_closing_at_an_instant_under_the_name_it_closed_with()
     {
        assert_eq!(
            Latest::SucceededUntil(Ts::try_from(1789948800000).unwrap())
                .select(&bigquery(), &Namespace::from("mysql_shop")),
            format!(
                "SELECT {COLUMNS}\nFROM `local-project`.`mysql_shop`.`_lithify_log` AS `latest`\nWHERE `latest`.`table_to` IS NOT NULL AND `latest`.`status` = 'succeeded' AND `latest`.`window_to` = TIMESTAMP_MILLIS(1789948800000)\nQUALIFY ROW_NUMBER() OVER (PARTITION BY `artifact`, `schedule`, `table_to` ORDER BY `id` DESC) = 1\nORDER BY `artifact`, `schedule`, `table_to`"
            )
            .as_str()
        );
    }

    #[test]
    fn a_table_is_looked_up_among_the_tables_of_its_dataset() {
        assert_eq!(
            bigquery().select_existence(&TablePath::new("mysql_shop", "people_20260920")),
            "SELECT COUNT(*) AS `count` FROM `local-project`.`mysql_shop`.INFORMATION_SCHEMA.TABLES WHERE table_name = 'people_20260920'"
        );
    }

    #[test]
    fn a_table_is_qualified_by_the_project_it_lives_in() {
        assert_eq!(
            bigquery().table_ref(&TablePath::new("mysql_shop", "customers_20260920")),
            "`local-project`.`mysql_shop`.`customers_20260920`"
        );
    }

    #[test]
    fn a_table_in_another_project_is_qualified_by_that_project() {
        assert_eq!(
            bigquery().table_ref(&TablePath::new("analytics-project.shop", "customers")),
            "`analytics-project`.`shop`.`customers`"
        );
    }

    #[test]
    fn a_table_in_another_project_is_looked_up_among_the_tables_of_that_project() {
        assert_eq!(
            bigquery().select_existence(&TablePath::new("analytics-project.shop", "people")),
            "SELECT COUNT(*) AS `count` FROM `analytics-project`.`shop`.INFORMATION_SCHEMA.TABLES WHERE table_name = 'people'"
        );
    }

    #[test]
    fn whole_numbers_and_text_take_the_one_type_bigquery_has_for_them() {
        assert_eq!(bigquery().column_type(&ColumnType::Int16).unwrap(), "INT64");
        assert_eq!(bigquery().column_type(&ColumnType::Int64).unwrap(), "INT64");
        assert_eq!(bigquery().column_type(&ColumnType::Text).unwrap(), "STRING");
        assert_eq!(bigquery().column_type(&ColumnType::Json).unwrap(), "JSON");
    }

    #[test]
    fn a_decimal_keeps_the_precision_and_scale_the_source_declared() {
        assert_eq!(
            bigquery()
                .column_type(&ColumnType::Decimal {
                    precision: 12,
                    scale: 2
                })
                .unwrap(),
            "NUMERIC(12, 2)"
        );
    }

    #[test]
    fn a_decimal_is_read_from_the_string_debezium_publishes() {
        assert_eq!(
            read(ColumnType::Decimal {
                precision: 12,
                scale: 2
            }),
            "CAST(`after`.`amount` AS NUMERIC(12, 2))"
        );
    }

    #[test]
    fn temporal_columns_are_read_from_the_types_the_sink_connector_lands() {
        assert_eq!(read(ColumnType::Date), "CAST(`after`.`amount` AS DATE)");
        assert_eq!(
            read(ColumnType::Timestamp),
            "CAST(`after`.`amount` AS DATETIME)"
        );
    }

    #[test]
    fn a_zoned_timestamp_is_read_from_the_text_debezium_publishes() {
        assert_eq!(
            read(ColumnType::ZonedTimestamp),
            "CAST(`after`.`amount` AS TIMESTAMP)"
        );
    }

    #[test]
    fn json_is_read_from_the_text_debezium_publishes() {
        assert_eq!(read(ColumnType::Json), "PARSE_JSON(`after`.`amount`)");
    }

    #[test]
    fn bytes_are_read_from_the_bytes_the_sink_connector_lands() {
        assert_eq!(read(ColumnType::Bytes), "CAST(`after`.`amount` AS BYTES)");
    }

    #[test]
    fn an_array_takes_the_type_of_its_elements() {
        assert_eq!(
            bigquery()
                .column_type(&ColumnType::Array(Box::new(ColumnType::Text)))
                .unwrap(),
            "ARRAY<STRING>"
        );
    }

    #[test]
    fn a_type_no_dialect_mapped_has_no_column() {
        let unsupported = ColumnType::Unsupported("GEOMETRY".to_owned());

        assert_eq!(
            bigquery().column_type(&unsupported).unwrap_err(),
            UnsupportedColumn::new(&unsupported)
        );
    }

    #[test]
    fn the_schema_changes_of_a_window_are_read_whole_in_the_order_of_their_processing_time_then_position()
     {
        let log = Landed::new(Debezium::new("mysql", MySql), BigQuerySink, &bigquery());
        let window = Window::new(Ts::try_from(0).unwrap(), Ts::try_from(10).unwrap());

        assert_eq!(
            BigQueryWarehouse::new("local-project", "mysql_shop_cdc")
                .select_schema_changes(&log, &window),
            concat!(
                "SELECT *\n",
                "FROM `local-project`.`mysql_shop_cdc`.`mysql`\n",
                "WHERE `source`.`ts_ms` >= 0 AND `source`.`ts_ms` < 10\n",
                "ORDER BY `ts_ms`, `source`.`file`, `source`.`pos`",
            )
        );
    }

    #[test]
    fn a_literal_escapes_its_quotes_the_way_bigquery_reads_them() {
        assert_eq!(bigquery().literal("it's"), "'it\\'s'");
    }

    #[test]
    fn a_namespace_is_made_within_the_project_of_the_warehouse() {
        assert_eq!(
            bigquery().create_namespace(&Namespace::from("mysql_shop")),
            "CREATE SCHEMA IF NOT EXISTS `local-project`.`mysql_shop`"
        );
    }
}
