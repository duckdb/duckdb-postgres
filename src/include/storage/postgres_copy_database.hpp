//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/postgres_copy_database.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/planner/operator/logical_insert.hpp"

namespace duckdb {
struct DBConfig;

//! COPY FROM DATABASE with a Postgres database as the target, or from a Postgres database into a DuckDB database.
//! The objects that the target cannot represent are skipped, with a warning in the DuckDB log, instead of failing
//! the statement. Errors that are not about a single object (e.g. a name that is taken in the target, or a value that
//! cannot be converted) still fail it.
struct PostgresCopyDatabase {
	static void Register(DBConfig &config);
};

//! Inserts the rows of a table that COPY FROM DATABASE copies into Postgres
class LogicalPostgresCopyInsert : public LogicalInsert {
public:
	LogicalPostgresCopyInsert(TableCatalogEntry &table, TableIndex table_index,
	                          unordered_set<idx_t> unspecified_columns_p)
	    : LogicalInsert(table, table_index), unspecified_columns(std::move(unspecified_columns_p)) {
	}

	//! Physical indexes of the columns that the source does not have
	unordered_set<idx_t> unspecified_columns;
};

} // namespace duckdb
