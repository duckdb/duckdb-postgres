//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/postgres_table_set.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "storage/postgres_catalog_set.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/planner/parsed_data/bound_create_table_info.hpp"
#include "storage/postgres_table_entry.hpp"

namespace duckdb {
struct CreateTableInfo;
class PostgresConnection;
class PostgresResult;
class PostgresSchemaEntry;

//! The CREATE TABLE statement for a (bound) table definition
string GetPostgresCreateTable(CreateTableInfo &info);

class PostgresTableSet : public PostgresInSchemaSet {
public:
	explicit PostgresTableSet(PostgresSchemaEntry &schema, unique_ptr<PostgresResultSlice> tables = nullptr);

public:
	optional_ptr<CatalogEntry> CreateTable(ClientContext &context, PostgresTransaction &transaction,
	                                       BoundCreateTableInfo &info);

	static unique_ptr<PostgresTableInfo> GetTableInfo(ClientContext &context, PostgresTransaction &transaction,
	                                                  PostgresSchemaEntry &schema, const string &table_name);
	static unique_ptr<PostgresTableInfo> GetTableInfo(ClientContext &context, PostgresConnection &connection,
	                                                  const string &schema_name, const string &table_name);
	optional_ptr<CatalogEntry> ReloadEntry(ClientContext &context, PostgresTransaction &transaction,
	                                       const string &table_name) override;

	void AlterTable(ClientContext &context, PostgresTransaction &transaction, AlterTableInfo &info);

	static string GetInitializeQuery(PostgresVersion version, const string &schema, const string &table = string());
	static string GetInitializeQuery(PostgresVersion version, const vector<string> &schemas,
	                                 const string &table = string());
	static string GetInitializeQueryInformationSchema(const string &schema = string(), const string &table = string());
	static string GetInitializeQueryInformationSchema(const vector<string> &schemas, const string &table = string());
	//! Query that returns the snapshot of the server (it changes when a transaction that has written something
	//! completes), empty if the staleness check of the tables cannot use it
	static string GetSnapshotQuery(ClientContext &context, PostgresVersion version);

protected:
	void LoadEntries(ClientContext &context, PostgresTransaction &transaction) override;
	bool SupportReload() const override {
		return true;
	}
	PostgresStalenessMode StalenessMode(ClientContext &context) const override;
	string GetStalenessQuery(ClientContext &context, const string &table_name) const override;
	string GetSnapshotQuery(ClientContext &context) const override;
	void VerifyPreloadedEntries(const PostgresStalenessCheck &check) override;

	void AlterTable(ClientContext &context, PostgresTransaction &transaction, RenameTableInfo &info);
	void AlterTable(ClientContext &context, PostgresTransaction &transaction, RenameColumnInfo &info);
	void AlterTable(ClientContext &context, PostgresTransaction &transaction, AddColumnInfo &info);
	void AlterTable(ClientContext &context, PostgresTransaction &transaction, RemoveColumnInfo &info);

	static void AddColumn(optional_ptr<ClientContext> context, optional_ptr<PostgresSchemaEntry> schema,
	                      const PostgresTypeConfig &type_config, PostgresResult &result, idx_t row,
	                      PostgresTableInfo &table_info);
	static void AddConstraint(PostgresResult &result, idx_t row, PostgresTableInfo &table_info);
	static void AddColumnOrConstraint(optional_ptr<ClientContext> context, optional_ptr<PostgresSchemaEntry> schema,
	                                  const PostgresTypeConfig &type_config, PostgresResult &result, idx_t row,
	                                  PostgresTableInfo &table_info);

	void CreateEntries(ClientContext &context, PostgresTransaction &transaction, PostgresResult &result, idx_t start,
	                   idx_t end);
	//! Runs the query that loads tables (GetInitializeQuery)
	unique_ptr<PostgresResult> RunLoadQuery(ClientContext &context, PostgresTransaction &transaction,
	                                        const string &query);
	//! The table that the result of GetInitializeQuery describes, nullptr if the result is empty
	static unique_ptr<PostgresTableInfo> GetTableInfo(ClientContext &context, PostgresSchemaEntry &schema,
	                                                  const string &table_name, PostgresResult &result);

private:
	string GetAlterTablePrefix(ClientContext &context, PostgresTransaction &transaction, const string &name);
	string GetAlterTablePrefix(const string &name, optional_ptr<CatalogEntry> entry);
	string GetAlterTableColumnName(const string &name, optional_ptr<CatalogEntry> entry);

protected:
	unique_ptr<PostgresResultSlice> table_result;
};

} // namespace duckdb
