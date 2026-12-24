#include "storage/postgres_catalog.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "storage/postgres_table_entry.hpp"
#include "storage/postgres_transaction.hpp"
#include "duckdb/storage/statistics/base_statistics.hpp"
#include "duckdb/storage/table_storage_info.hpp"
#include "duckdb/parser/constraints/unique_constraint.hpp"
#include "postgres_filter_pushdown.hpp"
#include "postgres_scanner.hpp"

namespace duckdb {

PostgresTableEntry::PostgresTableEntry(Catalog &catalog, SchemaCatalogEntry &schema, CreateTableInfo &info)
    : TableCatalogEntry(catalog, schema, info), columns(std::move(info.columns)) {
	for (idx_t c = 0; c < columns.LogicalColumnCount(); c++) {
		auto &col = columns.GetColumnMutable(LogicalIndex(c));
		if (col.GetType().HasAlias()) {
			col.TypeMutable() = PostgresUtils::RemoveAlias(col.GetType());
		}
		postgres_types.push_back(PostgresUtils::CreateEmptyPostgresType(col.GetType()));
		postgres_names.push_back(col.GetName().GetIdentifierName());
		if (col.Generated()) {
			column_defaults.push_back(PostgresColumnDefault::GENERATED);
		} else if (col.HasDefaultValue()) {
			column_defaults.push_back(PostgresColumnDefault::DEFAULT_VALUE);
		} else {
			column_defaults.push_back(PostgresColumnDefault::NONE);
		}
	}
	// the OIDs of the types are not known until the table is loaded from Postgres
	postgres_column_types.resize(columns.LogicalColumnCount());
	approx_num_pages.store(0, std::memory_order_release);
}

PostgresTableEntry::PostgresTableEntry(Catalog &catalog, SchemaCatalogEntry &schema, PostgresTableInfo &info)
    : TableCatalogEntry(catalog, schema, *info.create_info), columns(std::move(info.create_info->columns)),
      postgres_types(std::move(info.postgres_types)), postgres_names(std::move(info.postgres_names)),
      postgres_type_names(std::move(info.postgres_type_names)),
      postgres_column_types(std::move(info.postgres_column_types)), column_defaults(std::move(info.column_defaults)) {
	if (postgres_types.size() != columns.LogicalColumnCount() ||
	    postgres_column_types.size() != columns.LogicalColumnCount() ||
	    column_defaults.size() != columns.LogicalColumnCount()) {
		throw InternalException("PostgresTableEntry: column count mismatch - %llu columns, %llu types, %llu defaults",
		                        columns.LogicalColumnCount(), postgres_types.size(), column_defaults.size());
	}
	approx_num_pages.store(info.approx_num_pages, std::memory_order_release);
	has_children = info.has_children;
}

const ColumnList &PostgresTableEntry::GetColumns() const {
	return columns;
}

unique_ptr<BaseStatistics> PostgresTableEntry::GetStatistics(ClientContext &context, column_t column_id) {
	return nullptr;
}

void PostgresTableEntry::BindUpdateConstraints(Binder &binder, LogicalGet &, LogicalProjection &, LogicalUpdate &,
                                               ClientContext &) {
}

TableFunction PostgresTableEntry::GetScanFunction(ClientContext &context, unique_ptr<FunctionData> &bind_data) {
	auto &pg_catalog = catalog.Cast<PostgresCatalog>();
	auto &transaction = Transaction::Get(context, catalog).Cast<PostgresTransaction>();

	auto result = make_uniq<PostgresBindData>(context, pg_catalog.GetName());

	result->schema_name = schema.name.GetIdentifierName();
	result->table_name = name.GetIdentifierName();
	result->dsn = transaction.GetDSN();
	result->attach_path = pg_catalog.attach_path;
	result->qualified_table_name = QualifiedName(ParentCatalog().GetName(), ParentSchema().name, name);
	result->context_ptr = context.shared_from_this();
	for (auto &col : columns.Logical()) {
		result->types.push_back(col.GetType());
	}
	result->names = postgres_names;
	result->postgres_types = postgres_types;
	result->postgres_type_names = postgres_type_names;
	result->postgres_column_types = postgres_column_types;
	result->check_column_types = pg_catalog.CheckColumnTypes(context);
	result->read_only = transaction.IsReadOnly();
	result->type_config = PostgresTypeConfig::FromContext(context);
	PostgresScanFunction::PrepareBind(pg_catalog.GetPostgresVersion(), context, *result,
	                                  approx_num_pages.load(std::memory_order_acquire), pg_catalog);

	bind_data = std::move(result);
	auto function = PostgresScanFunction();
	Value filter_pushdown;
	if (context.TryGetCurrentSetting("pg_enable_filter_pushdown", filter_pushdown)) {
		function.filter_pushdown = BooleanValue::Get(filter_pushdown);
	}
	if (function.filter_pushdown) {
		function.pushdown_expression = PostgresFilterPushdown::CanPushExpressionDown;
	}
	return function;
}

bool PostgresTableEntry::HasTableOidRowId() const {
	return has_children &&
	       catalog.Cast<PostgresCatalog>().GetPostgresVersion().type_v != PostgresInstanceType::REDSHIFT;
}

void PostgresTableEntry::VerifyAffectedRows(const char *operation, int64_t affected_rows, idx_t row_id_count) const {
	if (affected_rows < 0 || NumericCast<idx_t>(affected_rows) <= row_id_count) {
		return;
	}
	throw TransactionException(
	    "%s of the Postgres table \"%s\".\"%s\": Postgres has changed %lld rows, while %llu rows were selected for "
	    "the statement (a row id has matched more than one row, or a rule of the table has changed other rows). "
	    "The transaction is aborted, its changes are not committed.",
	    operation, schema.name.GetIdentifierName(), name.GetIdentifierName(), affected_rows, row_id_count);
}

virtual_column_map_t PostgresTableEntry::GetVirtualColumns() const {
	auto virtual_columns = TableCatalogEntry::GetVirtualColumns();
	if (HasTableOidRowId()) {
		virtual_columns.insert(
		    make_pair(POSTGRES_COLUMN_IDENTIFIER_TABLE_OID, TableColumn("tableoid", LogicalType::BIGINT)));
	}
	return virtual_columns;
}

vector<column_t> PostgresTableEntry::GetRowIdColumns() const {
	// rowid (the ctid) comes first: it is not NULL for the rows of the table, MERGE INTO relies on that.
	// The rows of a table with partitions (children) are in several tables: their row id has the table OID too
	vector<column_t> result {COLUMN_IDENTIFIER_ROW_ID};
	if (HasTableOidRowId()) {
		result.push_back(POSTGRES_COLUMN_IDENTIFIER_TABLE_OID);
	}
	return result;
}

TableStorageInfo PostgresTableEntry::GetStorageInfo(ClientContext &context) {
	auto &transaction = Transaction::Get(context, catalog).Cast<PostgresTransaction>();
	auto &db = transaction.GetConnection(context);
	TableStorageInfo result;
	result.cardinality = 0;
	// get index info based on constraints
	for (auto &constraint : constraints) {
		if (constraint->type != ConstraintType::UNIQUE) {
			continue;
		}
		IndexInfo info;
		auto &unique = constraint->Cast<UniqueConstraint>();
		info.is_unique = true;
		info.is_primary = unique.IsPrimaryKey();
		info.is_foreign = false;
		if (unique.HasIndex()) {
			info.column_set.insert(unique.GetIndex().index);
		} else {
			for (auto &name : unique.GetColumnNames()) {
				info.column_set.insert(columns.GetColumn(name).Logical().index);
			}
		}
		result.index_info.push_back(std::move(info));
	}
	return result;
}

static bool CopyRequiresText(const LogicalType &type, const PostgresType &pg_type) {
	if (pg_type.info != PostgresTypeAnnotation::STANDARD) {
		return true;
	}
	switch (type.id()) {
	case LogicalTypeId::LIST: {
		D_ASSERT(pg_type.children.size() == 1);
		auto &child_type = ListType::GetChildType(type);
		if (child_type.id() != LogicalTypeId::LIST) {
			if (!PostgresUtils::SupportedPostgresOid(child_type)) {
				return true;
			}
			if (pg_type.children[0].oid != PostgresUtils::ToPostgresOid(child_type)) {
				return true;
			}
		}
		if (CopyRequiresText(child_type, pg_type.children[0])) {
			return true;
		}
		return false;
	}
	case LogicalTypeId::STRUCT: {
		auto &children = StructType::GetChildTypes(type);
		D_ASSERT(children.size() == pg_type.children.size());
		for (idx_t c = 0; c < pg_type.children.size(); c++) {
			if (!PostgresUtils::SupportedPostgresOid(children[c].second)) {
				return true;
			}
			if (CopyRequiresText(children[c].second, pg_type.children[c])) {
				return true;
			}
		}
		return false;
	}
	default:
		return false;
	}
}

PostgresCopyFormat PostgresTableEntry::GetCopyFormat(ClientContext &context) {
	PostgresQueryMode query_mode = PostgresUtils::ExtractQueryMode(context);
	switch (query_mode) {
	case PostgresQueryMode::COPY_BINARY:
	case PostgresQueryMode::PLAIN_QUERY_BINARY:
		return GetBinaryCopyFormatIfTypesAllow();
	case PostgresQueryMode::PLAIN_QUERY_TEXT:
		return PostgresCopyFormat::TEXT;
	default: {
		Value use_binary_copy;
		if (context.TryGetCurrentSetting("pg_use_binary_copy", use_binary_copy)) {
			if (!BooleanValue::Get(use_binary_copy)) {
				return PostgresCopyFormat::TEXT;
			}
		}
		return GetBinaryCopyFormatIfTypesAllow();
	}
	}
}

PostgresCopyFormat PostgresTableEntry::GetBinaryCopyFormatIfTypesAllow() {
	idx_t types_count = postgres_types.size();
	idx_t columns_count = columns.LogicalColumnCount();
	if (types_count != columns_count) {
		throw IOException("Schema discrepancy detected, types count: %llu, columns count: %llu", types_count,
		                  columns_count);
	}
	for (idx_t c = 0; c < postgres_types.size(); c++) {
		if (CopyRequiresText(columns.GetColumn(LogicalIndex(c)).GetType(), postgres_types[c])) {
			return PostgresCopyFormat::TEXT;
		}
	}
	return PostgresCopyFormat::BINARY;
}

dbconnector::attached::AttachedTable PostgresTableEntry::Lookup(ClientContext &ctx, QualifiedName name) {
	using namespace dbconnector::attached;

	AttachedTable table = AttachedTable::Lookup(ctx, "postgres", name);
	if (!table) {
		throw InvalidInputException("Attached PostgreSQL table, name: %s is not found in the specified client session",
		                            name.ToString());
	}
	return table;
}

} // namespace duckdb
