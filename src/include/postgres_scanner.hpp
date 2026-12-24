//===----------------------------------------------------------------------===//
//                         DuckDB
//
// postgres_scanner.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb.hpp"
#include "duckdb/main/client_context.hpp"

#include "postgres_utils.hpp"
#include "postgres_connection.hpp"
#include "postgres_parameters.hpp"
#include "postgres_prepared_statement.hpp"
#include "storage/postgres_connection_pool.hpp"

namespace duckdb {
class PostgresCatalog;
struct PostgresLocalState;
struct PostgresGlobalState;
class PostgresTransaction;

struct PostgresBindData : public FunctionData {
	static constexpr const idx_t DEFAULT_PAGES_PER_TASK = 1000;

public:
	PostgresBindData(ClientContext &context, const Identifier &catalog_name);

	string schema_name;
	string table_name;

	Identifier catalog_name;
	QualifiedName qualified_table_name;

	PostgresQueryMode query_mode = PostgresQueryMode::AUTO;

	// required for get_bind_info and only used there
	weak_ptr<ClientContext> context_ptr;

	//! Set by postgres_query, executed (without parameters) on the scan connection before the main query
	vector<string> preliminary_queries;
	string sql;
	PostgresParameters params;
	idx_t pages_approx = 0;

	vector<PostgresType> postgres_types;
	//! The (schema qualified, quoted) names of the column types within Postgres, see PostgresTableEntry - empty
	//! if not known
	vector<string> postgres_type_names;
	//! The types of the columns within Postgres when the table was loaded, see PostgresTableEntry, or when the query
	//! was described
	vector<PostgresColumnType> postgres_column_types;
	vector<string> names;
	vector<LogicalType> types;

	idx_t pages_per_task = DEFAULT_PAGES_PER_TASK;
	string dsn;
	string attach_path;

	bool requires_materialization = true;
	bool can_use_main_thread = true;
	bool read_only = true;
	bool emit_ctid = false;
	bool use_transaction = true;
	//! Check that the types of the columns have not changed since the table was loaded / the query was bound, see
	//! PostgresColumnCheck
	bool check_column_types = false;
	//! postgres_query: the transaction that has described the query. The tables of the query stay locked until its
	//! end, only a prepared statement can find other types: it is executed in later transactions
	transaction_t bind_transaction = 0;
	bool use_text_protocol = false;
	//! Plain queries with binary results are used, but a scan falls back to the text protocol when it reads a column
	//! that can only be read using the text protocol
	bool text_protocol_fallback = false;
	//! Set by postgres_query's bind when the statement returns no columns (a command like DDL, or
	//! DML without RETURNING). InitGlobalState executes it and returns a single-row Success result.
	bool command_only = false;
	//! Set by postgres_query, clears the attached catalog cache after the query is executed
	bool clear_catalog_cache = false;
	idx_t max_threads = 1;
	PostgresTypeConfig type_config;
	//! The server the scan reads from - set in PrepareBind
	PostgresInstanceType instance_type = PostgresInstanceType::POSTGRES;

	string limit_clause;

	uint64_t pinned_connection_id = 0;

	//! Statement prepared by postgres_query's bind to describe the query result
	unique_ptr<PostgresPreparedStatement> prepared_statement;

public:
	void SetTablePages(idx_t approx_num_pages);

	unique_ptr<FunctionData> Copy() const override {
		throw NotImplementedException("");
	}
	bool Equals(const FunctionData &other_p) const override {
		return false;
	}
};

class PostgresScanFunction : public TableFunction {
public:
	PostgresScanFunction();

	static void PrepareBind(PostgresVersion version, ClientContext &context, PostgresBindData &bind,
	                        int64_t approx_num_pages, optional_ptr<PostgresCatalog> pg_catalog);
};

class PostgresClearCacheFunction : public TableFunction {
public:
	PostgresClearCacheFunction();

	static void ClearCacheOnSetting(ClientContext &context, SetScope scope, Value &parameter);
	static void ClearPostgresCaches(ClientContext &context);
};

class PostgresQueryFunction : public TableFunction {
public:
	PostgresQueryFunction();
};

class PostgresExecuteFunction : public TableFunction {
public:
	PostgresExecuteFunction();
};

class PostgresPinConnectionFunction : public ScalarFunction {
public:
	PostgresPinConnectionFunction();
};

class PostgresClosePinnedConnectionFunction : public ScalarFunction {
public:
	PostgresClosePinnedConnectionFunction();
};

} // namespace duckdb
