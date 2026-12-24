//===----------------------------------------------------------------------===//
//                         DuckDB
//
// postgres_column_check.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb.hpp"
#include "duckdb/planner/logical_operator.hpp"
#include "postgres_connection.hpp"

namespace duckdb {
struct PostgresBindData;
class PostgresTableEntry;
class TableCatalogEntry;

//! Checks that the columns that a query reads still have the types that the query was bound with. A table can be
//! changed after it was loaded into the catalog: the values are read (and pushed down queries are written) for the
//! types in the catalog, a BIGINT column that has become a DOUBLE PRECISION one gives wrong values without an error.
//!
//! * plain queries: the result has the types of its columns, they are compared before the first row is read
//! * binary COPY: the data has no types, the query is described first. This locks the table (ACCESS SHARE) until the
//!   end of the transaction, the types cannot change before the COPY
//! * queries that are pushed down: the used columns of the tables are described together with the query itself, the
//!   types of its result do not tell the types of the columns it is computed from
//! * writes: see PostgresWriteCheck
class PostgresColumnCheck {
public:
	//! The key in the extra info of the error when a column can have another type than the cached one: the tables of
	//! the statement are removed from the cache, see PostgresExtensionState
	static constexpr const char *COLUMN_TYPE_CHANGED = "postgres_column_type_changed";

	//! Whether the check is enabled (pg_check_column_types)
	static bool IsEnabled(ClientContext &context);
	//! The cast that is added to the column when it is read, empty if it is read as it is
	static string GetReadCast(const PostgresBindData &bind_data, column_t column_id);

	//! Compares the types of the columns of the result (or of the description) of a scan query
	static void VerifyScanResult(const PostgresBindData &bind_data, const vector<column_t> &column_ids,
	                             PGresult *result, bool text_format);
	//! Describes the columns that a binary COPY is going to read from a table and compares their types. Nothing is
	//! sent when all of them are read with a cast to VARCHAR
	static void DescribeTable(ClientContext &context, PostgresConnection &con, const PostgresBindData &bind_data,
	                          const vector<column_t> &column_ids);
	//! Describes a query (without a table) that a binary COPY is going to run and compares the types of its result
	static void DescribeQuery(ClientContext &context, PostgresConnection &con, const PostgresBindData &bind_data,
	                          const vector<column_t> &column_ids, const string &query);
	//! Throws the error of a query of a table with COLUMN_TYPE_CHANGED added to it, when Postgres could not apply an
	//! operator or a cast of the query: the type of a column has probably changed. Does nothing for other errors
	static void ThrowTypeError(const string &table_name, std::exception &ex);

public:
	//! Collects the columns of the attached tables that a bound (not optimized) plan reads and writes
	PostgresColumnCheck(ClientContext &context, unique_ptr<LogicalOperator> plan);

	bool Empty() const {
		return tables.empty();
	}
	//! The statements to describe
	vector<PostgresDescribeCommand> GetCommands() const;
	//! Compares the types with the descriptions, "commands" starts with the ones from GetCommands
	void Verify(PostgresConnection &con, const vector<PostgresDescribeCommand> &commands) const;
	//! Describes and compares
	void Run(ClientContext &context, PostgresConnection &con) const;

private:
	struct TableColumns {
		reference<const PostgresBindData> bind_data;
		vector<column_t> column_ids;
	};

	void AddOperator(ClientContext &context, LogicalOperator &op);
	//! Adds the columns that an INSERT, UPDATE or MERGE INTO writes
	void AddWrittenColumns(ClientContext &context, LogicalOperator &op);
	void AddWrittenColumns(ClientContext &context, TableCatalogEntry &table, const vector<PhysicalIndex> &columns);
	void AddColumns(const PostgresBindData &bind_data, const vector<column_t> &column_ids);
	//! Calls the callback for each statement with the columns it describes: (index in tables, column id)
	void EnumerateStatements(
	    const std::function<void(const string &sql, const vector<pair<idx_t, column_t>> &columns)> &callback) const;

private:
	//! Owns the bind data of the scans
	unique_ptr<LogicalOperator> plan;
	//! The bind data of the tables that are written
	vector<unique_ptr<FunctionData>> written_tables;
	vector<TableColumns> tables;
};

//! Checks the types of the columns that an INSERT or UPDATE sends values for: DuckDB has converted the values to the
//! types in the catalog. A binary COPY stores the bytes of a BIGINT as a DOUBLE PRECISION, with the text formats the
//! value 1.7 was already rounded to 2.
//! A column is checked before its first value is sent. NULLs have no type: a column that an INSERT does not name is
//! never checked. DELETE and CREATE TABLE AS do not need the check.
class PostgresWriteCheck {
public:
	//! No check
	PostgresWriteCheck();
	//! "columns" are the columns of the table that the columns of the written chunks belong to
	PostgresWriteCheck(ClientContext &context, PostgresTableEntry &table, const vector<PhysicalIndex> &columns,
	                   bool text_format);
	~PostgresWriteCheck();
	PostgresWriteCheck(PostgresWriteCheck &&) noexcept;
	PostgresWriteCheck &operator=(PostgresWriteCheck &&) noexcept;

	//! Whether the (flattened) chunk has the first values of a column, Run has to be called before it is sent
	bool HasNewColumns(DataChunk &chunk);
	//! Describes these columns and compares their types - the connection must not be in a COPY
	void Run(ClientContext &context, PostgresConnection &con);

private:
	unique_ptr<FunctionData> bind_data;
	//! The columns of the chunks that were not checked yet, INVALID_INDEX for the ones that do not require a check
	vector<column_t> unchecked_columns;
	vector<column_t> new_columns;
};

} // namespace duckdb
