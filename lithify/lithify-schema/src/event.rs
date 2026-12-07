use std::fmt;

use crate::model::{ColumnName, TableId, TableModel};
use crate::ts::{Processing, Ts};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TableChange {
    Created(TableModel),
    Altered(TableModel),
    Dropped(TableId),
}

impl TableChange {
    pub fn id(&self) -> &TableId {
        match self {
            Self::Created(table) | Self::Altered(table) => table.id(),
            Self::Dropped(id) => id,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DdlHint {
    TableRename {
        from: TableId,
        to: TableId,
    },
    ColumnRename {
        table: TableId,
        from: ColumnName,
        to: ColumnName,
    },
    ColumnDrop {
        table: TableId,
        column: ColumnName,
    },
}

impl DdlHint {
    pub fn ids(&self) -> Vec<&TableId> {
        match self {
            Self::TableRename { from, to } => vec![from, to],
            Self::ColumnRename { table, .. } | Self::ColumnDrop { table, .. } => vec![table],
        }
    }

    pub fn as_table_rename(&self) -> Option<(&TableId, &TableId)> {
        match self {
            Self::TableRename { from, to } => Some((from, to)),
            Self::ColumnRename { .. } | Self::ColumnDrop { .. } => None,
        }
    }

    pub fn as_column_rename(&self) -> Option<(&TableId, &ColumnName, &ColumnName)> {
        match self {
            Self::TableRename { .. } | Self::ColumnDrop { .. } => None,
            Self::ColumnRename { table, from, to } => Some((table, from, to)),
        }
    }

    fn column_table(&self) -> Option<&TableId> {
        match self {
            Self::TableRename { .. } => None,
            Self::ColumnRename { table, .. } | Self::ColumnDrop { table, .. } => Some(table),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaChange<P> {
    position: P,
    processing_time: Ts<Processing>,
    statement: String,
    tables: Vec<TableChange>,
    hints: Vec<DdlHint>,
    captured: bool,
}

impl<P> SchemaChange<P> {
    pub fn position(&self) -> &P {
        &self.position
    }

    pub fn processing_time(&self) -> &Ts<Processing> {
        &self.processing_time
    }

    pub fn statement(&self) -> &str {
        &self.statement
    }

    pub fn tables(&self) -> impl Iterator<Item = &TableChange> {
        self.tables.iter()
    }

    pub fn hints(&self) -> impl Iterator<Item = &DdlHint> {
        self.hints.iter()
    }

    pub fn column_hints<'a>(&'a self, table: &'a TableId) -> impl Iterator<Item = &'a DdlHint> {
        let renamed_to = move |id: &TableId| {
            self.hints()
                .filter_map(DdlHint::as_table_rename)
                .any(|(from, to)| from == id && to == table)
        };

        self.hints().filter(move |hint| {
            hint.column_table()
                .is_some_and(|hinted| hinted == table || renamed_to(hinted))
        })
    }

    pub fn new(
        position: P,
        processing_time: Ts<Processing>,
        statement: &str,
        tables: Vec<TableChange>,
        hints: Vec<DdlHint>,
    ) -> Self {
        Self {
            position,
            processing_time,
            statement: statement.to_owned(),
            tables,
            hints,
            captured: false,
        }
    }

    pub fn captured(self) -> Self {
        Self {
            captured: true,
            ..self
        }
    }

    pub fn is_captured(&self) -> bool {
        self.captured
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MalformedEvent {
    Undecodable(String),
    UnknownTableChange(String),
    UnknownTableId(String),
}

impl fmt::Display for MalformedEvent {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Undecodable(problem) => write!(formatter, "undecodable event: {problem}"),
            Self::UnknownTableChange(kind) => write!(formatter, "unknown table change {kind}"),
            Self::UnknownTableId(id) => write!(formatter, "unknown table id {id}"),
        }
    }
}

impl std::error::Error for MalformedEvent {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_schema_change_is_taken_at_the_source_unless_marked_captured() {
        let change = SchemaChange::new(1, Ts::try_from(1).unwrap(), "", Vec::new(), Vec::new());

        assert!(!change.is_captured());
        assert!(change.captured().is_captured());
    }
}
