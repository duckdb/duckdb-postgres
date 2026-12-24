//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/postgres_table_entry.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "dbconnector/attached.hpp"

#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "postgres_utils.hpp"

namespace duckdb {

//! How Postgres fills in a column that is not specified in an INSERT
enum class PostgresColumnDefault : uint8_t {
	//! No default - the column is set to NULL
	NONE,
	//! DEFAULT expression, SERIAL or identity column - NULL values are replaced with the Postgres-side default
	DEFAULT_VALUE,
	//! Generated column - values cannot be inserted
	GENERATED
};

struct PostgresTableInfo {
	PostgresTableInfo() {
		create_info = make_uniq<CreateTableInfo>();
		create_info->columns.SetAllowDuplicates(true);
	}
	PostgresTableInfo(const string &schema, const string &table) {
		create_info = make_uniq<CreateTableInfo>(QualifiedName(Identifier(), Identifier(schema), Identifier(table)));
		create_info->columns.SetAllowDuplicates(true);
	}
	PostgresTableInfo(const SchemaCatalogEntry &schema, const string &table) {
		create_info = make_uniq<CreateTableInfo>((SchemaCatalogEntry &)schema, Identifier(table));
		create_info->columns.SetAllowDuplicates(true);
	}

	const string &GetTableName() const {
		return create_info->GetTableName().GetIdentifierName();
	}

	unique_ptr<CreateTableInfo> create_info;
	vector<PostgresType> postgres_types;
	vector<string> postgres_names;
	vector<string> postgres_type_names;
	vector<PostgresColumnType> postgres_column_types;
	vector<PostgresColumnDefault> column_defaults;
	int64_t approx_num_pages = 0;
	//! Whether the rows of the table can be stored in other tables (partitions, inheritance children)
	bool has_children = false;
	unordered_map<int64_t, idx_t> attnum_to_logical;
};

class PostgresTableEntry : public TableCatalogEntry {
public:
	PostgresTableEntry(Catalog &catalog, SchemaCatalogEntry &schema, CreateTableInfo &info);
	PostgresTableEntry(Catalog &catalog, SchemaCatalogEntry &schema, PostgresTableInfo &info);

public:
	const ColumnList &GetColumns() const override;

	unique_ptr<BaseStatistics> GetStatistics(ClientContext &context, column_t column_id) override;

	TableFunction GetScanFunction(ClientContext &context, unique_ptr<FunctionData> &bind_data) override;

	TableStorageInfo GetStorageInfo(ClientContext &context) override;

	virtual_column_map_t GetVirtualColumns() const override;
	//! The row id of a table is rowid (the ctid). The row id of a table with partitions or inheritance children is
	//! (ctid, tableoid): rowid and the "tableoid" virtual column
	vector<column_t> GetRowIdColumns() const override;
	//! Whether the row id has the OID of the table that stores the row: the table has partitions or inheritance
	//! children (not on Redshift)
	bool HasTableOidRowId() const;
	//! Fails the statement (and its transaction) when Postgres has changed more rows than the row ids that were
	//! sent to it: a row id must not match more than one row
	void VerifyAffectedRows(const char *operation, int64_t affected_rows, idx_t row_id_count) const;

	void BindUpdateConstraints(Binder &binder, LogicalGet &get, LogicalProjection &proj, LogicalUpdate &update,
	                           ClientContext &context) override;

	//! Get the copy format (text or binary) that should be used when writing data to this table
	PostgresCopyFormat GetCopyFormat(ClientContext &context);

	static dbconnector::attached::AttachedTable Lookup(ClientContext &ctx, QualifiedName name);

private:
	PostgresCopyFormat GetBinaryCopyFormatIfTypesAllow();

protected:
	ColumnList columns;

public:
	//! Postgres type annotations
	vector<PostgresType> postgres_types;
	//! Column names as they are within Postgres
	//! We track these separately because of case sensitivity - Postgres allows e.g. the columns "ID" and "id" together
	//! We would in this case remap them to "ID" and "id:1", while postgres_names store the original names
	vector<string> postgres_names;
	//! The (schema qualified, quoted) names of the column types within Postgres - empty if not known
	vector<string> postgres_type_names;
	//! The types of the columns within Postgres, a scan checks that they have not changed
	vector<PostgresColumnType> postgres_column_types;
	//! How Postgres fills in each column when it is not specified in an INSERT
	vector<PostgresColumnDefault> column_defaults;
	//! The approximate number of pages a table consumes in Postgres
	std::atomic<int64_t> approx_num_pages;
	//! Whether the rows of the table can be stored in other tables: a partitioned table, or a table that has (or
	//! had) inheritance children. A ctid does not identify a row of such a table
	bool has_children = false;
};

} // namespace duckdb
