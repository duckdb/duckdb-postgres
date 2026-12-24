//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/postgres_transaction.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/transaction/transaction.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/context.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/common/map.hpp"
#include "postgres_connection.hpp"
#include "storage/postgres_connection_pool.hpp"

namespace duckdb {
class PostgresCatalog;
class PostgresCatalogSet;
class PostgresColumnCheck;
class PostgresSchemaEntry;
class PostgresTableEntry;

enum class PostgresTransactionState { TRANSACTION_NOT_YET_STARTED, TRANSACTION_STARTED, TRANSACTION_FINISHED };

class PostgresTransaction : public Transaction {
public:
	PostgresTransaction(PostgresCatalog &postgres_catalog, TransactionManager &manager, Context &context);
	~PostgresTransaction() override;

	void Start();
	void Commit(ClientContext &context);
	void Rollback(ClientContext &context);

	PostgresConnection &GetConnectionWithoutTransaction();
	PostgresConnection &GetConnection(ClientContext &context);
	//! ID of the pooled connection used by this transaction
	uint64_t GetPoolConnectionId();

	string GetDSN();
	unique_ptr<PostgresResult> Query(ClientContext &context, const string &query);
	unique_ptr<PostgresResult> QueryWithoutTransaction(ClientContext &context, const string &query);
	vector<unique_ptr<PostgresResult>> ExecuteQueries(ClientContext &context, const string &queries);
	//! Runs queries that read the catalog of Postgres for a catalog cache that is checked for changes made in
	//! Postgres. A transaction that has taken its snapshot in an earlier statement (REPEATABLE READ) reads the
	//! catalog as it was then, while Postgres runs the statements of the transaction with the catalog as it is
	//! now. Such a transaction reads the catalog on another connection - unless it has changed something itself:
	//! only its own connection sees that
	vector<unique_ptr<PostgresResult>> ExecuteCatalogQueries(ClientContext &context, const string &queries);
	static PostgresTransaction &Get(ClientContext &context, Catalog &catalog);
	//! The query number of the query that runs in the client context
	static idx_t GetActiveQuery(ClientContext &context);
	static string GetBeginTransactionQuery(PostgresIsolationLevel isolation_level, AccessMode access_mode);

	optional_ptr<CatalogEntry> ReferenceEntry(shared_ptr<CatalogEntry> &entry);

	string GetTemporarySchema(ClientContext &context);

	PostgresTransactionState GetTransactionState() const {
		return transaction_state;
	}

	//! Staleness checks compare the cached entries with what a new connection sees in Postgres. A transaction can see
	//! something else: an older snapshot, or its own changes. It loads an entry (name) or all the entries (empty
	//! name) of a catalog set only once for a revision marker (signature) that a check has found in Postgres
	void SetReconciled(PostgresCatalogSet &catalog_set, const string &name, const string &signature, idx_t checked_at);
	//! Whether the transaction has already loaded the entry for this revision marker
	bool IsReconciled(PostgresCatalogSet &catalog_set, const string &name, const string &signature, idx_t checked_at);
	//! PostgresStalenessCheck::checked_at of the last check for which IsReconciled has returned true
	idx_t ReconciledAt(PostgresCatalogSet &catalog_set, const string &name);
	//! The entry was created, changed or dropped by this transaction: it is not checked until the transaction ends
	void SetOwnChange(PostgresCatalogSet &catalog_set, const string &name);

	//! Remembers an entry that the active statement has looked up by name
	void RecordLookup(ClientContext &context, PostgresCatalogSet &catalog_set, const string &name);
	//! Removes the entries that the active statement has looked up from the cache - it has failed with an error
	//! that an entry that is not the same in Postgres any more can cause. Returns the number of removed entries
	idx_t InvalidateStatementLookups(ClientContext &context);

	//! Passes the check of the columns of a query that is pushed down to the bind of its postgres_query: they are
	//! described in the same round trip as the query
	void SetColumnCheck(const string &sql, unique_ptr<PostgresColumnCheck> check);
	//! Returns NULL when there is nothing to check
	unique_ptr<PostgresColumnCheck> TakeColumnCheck(const string &sql);

	//! Locks the connection of the transaction for a use that spans more than one request - e.g. a COPY, which
	//! another scan of the same statement must not interleave with
	unique_lock<mutex> LockConnection() {
		return unique_lock<mutex>(connection_lock);
	}

private:
	PostgresCatalog &postgres_catalog;
	PostgresPoolConnection connection;
	//! Held while a scan uses the connection, see LockConnection
	mutex connection_lock;
	//! Makes starting the transaction on first use atomic
	mutex transaction_state_lock;
	PostgresTransactionState transaction_state;
	//! The number of the query that has started the Postgres transaction, see ExecuteCatalogQueries
	idx_t started_query = MAXIMUM_QUERY_ID;
	//! Whether the transaction has written something in Postgres (it has a transaction id)
	bool has_written = false;
	AccessMode access_mode;
	PostgresIsolationLevel isolation_level;
	string temporary_schema;
	mutex referenced_entries_lock;
	reference_map_t<CatalogEntry, shared_ptr<CatalogEntry>> referenced_entries;
	struct ReconciledEntry {
		string signature;
		idx_t checked_at = 0;
	};
	//! Protects reconciled and statement_lookups
	mutex staleness_lock;
	map<pair<const PostgresCatalogSet *, string>, ReconciledEntry> reconciled;
	//! The entries that the statement with the query number statement_lookups_query has looked up
	vector<pair<reference<PostgresCatalogSet>, string>> statement_lookups;
	idx_t statement_lookups_query = 0;
	mutex column_checks_lock;
	unordered_map<string, unique_ptr<PostgresColumnCheck>> column_checks;

private:
	//! Retrieves the connection **without** starting a transaction if none is active
	PostgresConnection &GetConnectionRaw();
	//! Whether the catalog queries of the transaction see everything that was committed before the active statement
	bool SeesCurrentCatalog(ClientContext &context);
	//! Whether the transaction has written something in Postgres, or that is not known
	bool HasWritten(ClientContext &context);

	string GetBeginTransactionQuery();
};

} // namespace duckdb
