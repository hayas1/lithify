use sqlparser::ast::{AlterTable, AlterTableOperation, ObjectName, RenameTableNameKind, Statement};
use sqlparser::parser::Parser;

use lithify_schema::event::DdlHint;
use lithify_schema::model::TableId;

pub struct DdlHintReader<S> {
    dialect: S,
}

impl<S: sqlparser::dialect::Dialect> DdlHintReader<S> {
    pub fn new(dialect: S) -> Self {
        Self { dialect }
    }

    pub fn read(&self, ddl: &str, schema: &str) -> Vec<DdlHint> {
        Parser::parse_sql(&self.dialect, ddl)
            .unwrap_or_default()
            .iter()
            .flat_map(|statement| Self::statement(statement, schema))
            .collect()
    }

    fn statement(statement: &Statement, schema: &str) -> Vec<DdlHint> {
        match statement {
            Statement::RenameTable(renames) => renames
                .iter()
                .map(|rename| DdlHint::TableRename {
                    from: Self::id(&rename.old_name, schema),
                    to: Self::id(&rename.new_name, schema),
                })
                .collect(),
            Statement::AlterTable(alter) => Self::alter(alter, schema),
            _ => Vec::new(),
        }
    }

    fn alter(alter: &AlterTable, schema: &str) -> Vec<DdlHint> {
        let table = Self::id(&alter.name, schema);
        let columns = alter
            .operations
            .iter()
            .flat_map(|operation| Self::columns(operation, &table));
        let tables = alter
            .operations
            .iter()
            .filter_map(|operation| Self::table(operation, &table, schema));

        columns.chain(tables).collect()
    }

    fn columns(operation: &AlterTableOperation, table: &TableId) -> Vec<DdlHint> {
        let (from, to) = match operation {
            AlterTableOperation::RenameColumn {
                old_column_name,
                new_column_name,
            } => (old_column_name, new_column_name),
            AlterTableOperation::ChangeColumn {
                old_name, new_name, ..
            } => (old_name, new_name),
            AlterTableOperation::DropColumn { column_names, .. } => {
                return column_names
                    .iter()
                    .map(|column| DdlHint::ColumnDrop {
                        table: table.clone(),
                        column: column.value.clone().into(),
                    })
                    .collect();
            }
            _ => return Vec::new(),
        };

        (from != to)
            .then(|| DdlHint::ColumnRename {
                table: table.clone(),
                from: from.value.clone().into(),
                to: to.value.clone().into(),
            })
            .into_iter()
            .collect()
    }

    fn table(operation: &AlterTableOperation, table: &TableId, schema: &str) -> Option<DdlHint> {
        match operation {
            AlterTableOperation::RenameTable {
                table_name: RenameTableNameKind::To(name) | RenameTableNameKind::As(name),
            } => Some(DdlHint::TableRename {
                from: table.clone(),
                to: Self::id(name, schema),
            }),
            _ => None,
        }
    }

    fn id(name: &ObjectName, schema: &str) -> TableId {
        let mut parts = name
            .0
            .iter()
            .filter_map(|part| part.as_ident())
            .map(|ident| ident.value.as_str())
            .rev();
        let table = parts.next().unwrap_or_default();

        TableId::new(parts.next().unwrap_or(schema), table)
    }
}
