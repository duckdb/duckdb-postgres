//===----------------------------------------------------------------------===//
//                         DuckDB
//
// postgres_ducklake_stats.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb.hpp"

namespace duckdb {

//! Registers the functions that write the Postgres SQL with which DuckLake prunes files by their min/max stats
void RegisterDuckLakeStatsFunctions(ExtensionLoader &loader);

} // namespace duckdb
