pub mod debezium;

use lithify_build::source::SchemaHistoryRead;
use lithify_schema::event::{MalformedEvent, SchemaChange};
use lithify_schema::model::TableId;
use lithify_schema::position::{Coordinate, Position};
use lithify_schema::source::ColumnPath;

pub trait CdcFormat {
    type Position: Position;
    type Record;
    type History: SchemaHistoryRead;

    fn ddl_topic(&self) -> String;

    fn dml_topic(&self, table: &TableId) -> String;

    // The table whose row changes `topic` carries, if it carries row changes at all.
    fn dml_topic_table(&self, topic: &str) -> Option<TableId>;

    fn earliest(&self) -> Self::Position;

    fn event_time(&self) -> ColumnPath;

    fn processing_time(&self) -> ColumnPath;

    fn ordering(&self) -> Vec<ColumnPath>;

    fn coordinates(&self, position: &Self::Position) -> Vec<Coordinate>;

    fn operation(&self) -> ColumnPath;

    fn before(&self) -> ColumnPath;

    fn after(&self) -> ColumnPath;

    fn schema_change(
        &self,
        record: Self::Record,
    ) -> Result<SchemaChange<Self::Position>, MalformedEvent>;
}
