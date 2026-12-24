#include "storage/postgres_transaction.hpp"
#include "postgres_column_check.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/transaction/transaction_context.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "storage/postgres_catalog.hpp"
#include "storage/postgres_catalog_set.hpp"
#include "duckdb/parser/parsed_data/create_view_info.hpp"
#include "duckdb/catalog/catalog_entry/index_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/view_catalog_entry.hpp"
#include "postgres_oauth.hpp"
#include "postgres_result.hpp"

namespace duckdb {

PostgresTransaction::PostgresTransaction(PostgresCatalog &postgres_catalog, TransactionManager &manager,
                                         Context &context)
    : Transaction(manager, context), postgres_catalog(postgres_catalog), access_mode(postgres_catalog.access_mode),
      isolation_level(postgres_catalog.isolation_level) {
	auto oauth_token_holder = SetThreadLocalOAuthTokenFromSessionOption(context);
	connection = postgres_catalog.GetConnectionPool().Acquire();
}

PostgresTransaction::~PostgresTransaction() = default;

void PostgresTransaction::Start() {
	transaction_state = PostgresTransactionState::TRANSACTION_NOT_YET_STARTED;
}
void PostgresTransaction::Commit(ClientContext &context) {
	if (transaction_state == PostgresTransactionState::TRANSACTION_STARTED) {
		transaction_state = PostgresTransactionState::TRANSACTION_FINISHED;
		// the commit is not cancelled when the query is interrupted: its outcome would be unknown
		auto &con = GetConnectionRaw();
		auto result = con.QueryNoInterrupt(context, "COMMIT");
		// Postgres ends a failed transaction with a rollback and reports that in the command tag only. A scan that
		// was stopped before the end of its result is cancelled without an error when the query is interrupted
		// (or runs out of time) while the rest of the result is discarded, that fails the transaction of the scan
		bool stream_cancelled = con.ResetStreamCancelled();
		if (stream_cancelled && StringUtil::CIEquals(PQcmdStatus(result->res), "ROLLBACK")) {
			throw TransactionException("the transaction was rolled back by the Postgres server: one of its "
			                           "queries was cancelled when the query was interrupted");
		}
	}
}
void PostgresTransaction::Rollback(ClientContext &context) {
	auto &con = GetConnectionRaw();
	// nothing that still runs on the connection is needed (the query has failed or was interrupted in the middle of
	// a result or of a COPY), do not wait for it to complete
	con.CancelActiveCommand();
	con.ResetStreamCancelled();
	if (transaction_state == PostgresTransactionState::TRANSACTION_STARTED) {
		transaction_state = PostgresTransactionState::TRANSACTION_FINISHED;
		// the connection is closed when the command cannot be cancelled, the server rolls back the transaction then.
		// The rollback of an interrupted query runs while the client context still reports the interrupt
		if (con.IsOpen()) {
			con.QueryNoInterrupt(context, "ROLLBACK");
		}
	}
}

string PostgresTransaction::GetBeginTransactionQuery() {
	return GetBeginTransactionQuery(isolation_level, access_mode);
}

string PostgresTransaction::GetBeginTransactionQuery(PostgresIsolationLevel isolation_level, AccessMode access_mode) {
	string result = "BEGIN TRANSACTION ISOLATION LEVEL ";
	switch (isolation_level) {
	case PostgresIsolationLevel::READ_COMMITTED:
		result += "READ COMMITTED";
		break;
	case PostgresIsolationLevel::REPEATABLE_READ:
		result += "REPEATABLE READ";
		break;
	case PostgresIsolationLevel::SERIALIZABLE:
		result += "SERIALIZABLE";
		break;
	default:
		throw InternalException("Unsupported isolation level");
	}
	if (access_mode == AccessMode::READ_ONLY) {
		result += " READ ONLY";
	}
	return result;
}

PostgresConnection &PostgresTransaction::GetConnectionWithoutTransaction() {
	if (transaction_state == PostgresTransactionState::TRANSACTION_STARTED) {
		throw std::runtime_error("Execution without a Transaction is not possible if a Transaction already started");
	}
	if (access_mode == AccessMode::READ_ONLY) {
		throw std::runtime_error("Execution without a Transaction is not possible in Read Only Mode");
	}
	return connection.GetConnection();
}

PostgresConnection &PostgresTransaction::GetConnection(ClientContext &context) {
	auto &con = GetConnectionRaw();
	lock_guard<mutex> guard(transaction_state_lock);
	if (transaction_state == PostgresTransactionState::TRANSACTION_NOT_YET_STARTED) {
		transaction_state = PostgresTransactionState::TRANSACTION_STARTED;
		started_query = GetActiveQuery(context);
		string query = GetBeginTransactionQuery();
		con.Execute(context, query);
	}
	return con;
}

uint64_t PostgresTransaction::GetPoolConnectionId() {
	return connection.Id();
}

PostgresConnection &PostgresTransaction::GetConnectionRaw() {
	return connection.GetConnection();
}

string PostgresTransaction::GetDSN() {
	return GetConnectionRaw().GetDSN();
}

unique_ptr<PostgresResult> PostgresTransaction::Query(ClientContext &context, const string &query) {
	auto &con = GetConnectionRaw();
	unique_lock<mutex> guard(transaction_state_lock);
	if (transaction_state == PostgresTransactionState::TRANSACTION_NOT_YET_STARTED) {
		transaction_state = PostgresTransactionState::TRANSACTION_STARTED;
		started_query = GetActiveQuery(context);
		string transaction_start = GetBeginTransactionQuery();
		transaction_start += ";\n";
		return con.Query(context, transaction_start + query);
	}
	guard.unlock();
	return con.Query(context, query);
}

unique_ptr<PostgresResult> PostgresTransaction::QueryWithoutTransaction(ClientContext &context, const string &query) {
	auto &con = GetConnectionRaw();
	if (transaction_state == PostgresTransactionState::TRANSACTION_STARTED) {
		throw std::runtime_error("Execution without a Transaction is not possible if a Transaction already started");
	}
	if (access_mode == AccessMode::READ_ONLY) {
		throw std::runtime_error("Execution without a Transaction is not possible in Read Only Mode");
	}
	return con.Query(context, query);
}

vector<unique_ptr<PostgresResult>> PostgresTransaction::ExecuteQueries(ClientContext &context, const string &queries) {
	auto &con = GetConnectionRaw();
	unique_lock<mutex> guard(transaction_state_lock);
	if (transaction_state == PostgresTransactionState::TRANSACTION_NOT_YET_STARTED) {
		transaction_state = PostgresTransactionState::TRANSACTION_STARTED;
		started_query = GetActiveQuery(context);
		string transaction_start = GetBeginTransactionQuery();
		transaction_start += ";\n";
		return con.ExecuteQueries(context, transaction_start + queries);
	}
	guard.unlock();
	return con.ExecuteQueries(context, queries);
}

bool PostgresTransaction::SeesCurrentCatalog(ClientContext &context) {
	lock_guard<mutex> guard(transaction_state_lock);
	if (transaction_state != PostgresTransactionState::TRANSACTION_STARTED) {
		// the first query takes the snapshot
		return true;
	}
	if (isolation_level == PostgresIsolationLevel::READ_COMMITTED) {
		// every query has its own snapshot
		return true;
	}
	// the snapshot was taken by the active statement
	return started_query == GetActiveQuery(context);
}

bool PostgresTransaction::HasWritten(ClientContext &context) {
	if (has_written) {
		return true;
	}
	if (access_mode == AccessMode::READ_ONLY) {
		return false;
	}
	// a transaction gets its id when it writes something for the first time (also to the catalog)
	auto version = postgres_catalog.GetPostgresVersion();
	if (version.type_v != PostgresInstanceType::POSTGRES && version.type_v != PostgresInstanceType::AURORA) {
		return true;
	}
	string query;
	if (version >= PostgresVersion(13, 0)) {
		query = "SELECT pg_current_xact_id_if_assigned() IS NOT NULL";
	} else if (version >= PostgresVersion(10, 0)) {
		query = "SELECT txid_current_if_assigned() IS NOT NULL";
	} else {
		return true;
	}
	auto result = GetConnectionRaw().Query(context, query);
	has_written = result->GetBool(0, 0);
	return has_written;
}

vector<unique_ptr<PostgresResult>> PostgresTransaction::ExecuteCatalogQueries(ClientContext &context,
                                                                              const string &queries) {
	if (SeesCurrentCatalog(context) || HasWritten(context)) {
		return ExecuteQueries(context, queries);
	}
	auto pool_connection = postgres_catalog.GetConnectionPool().Acquire();
	return pool_connection.GetConnection().ExecuteQueries(context, queries);
}

optional_ptr<CatalogEntry> PostgresTransaction::ReferenceEntry(shared_ptr<CatalogEntry> &entry) {
	auto &ref = *entry;
	lock_guard<mutex> l(referenced_entries_lock);
	referenced_entries.emplace(ref, entry);
	return ref;
}

void PostgresTransaction::SetReconciled(PostgresCatalogSet &catalog_set, const string &name, const string &signature,
                                        idx_t checked_at) {
	lock_guard<mutex> l(staleness_lock);
	auto &entry = reconciled[make_pair(&catalog_set, name)];
	if (entry.checked_at == MAXIMUM_QUERY_ID) {
		// changed by this transaction
		return;
	}
	entry.signature = signature;
	entry.checked_at = checked_at;
}

bool PostgresTransaction::IsReconciled(PostgresCatalogSet &catalog_set, const string &name, const string &signature,
                                       idx_t checked_at) {
	lock_guard<mutex> l(staleness_lock);
	auto entry = reconciled.find(make_pair(&catalog_set, name));
	if (entry == reconciled.end()) {
		return false;
	}
	if (entry->second.checked_at == MAXIMUM_QUERY_ID) {
		return true;
	}
	if (entry->second.signature != signature) {
		return false;
	}
	entry->second.checked_at = MaxValue<idx_t>(entry->second.checked_at, checked_at);
	return true;
}

idx_t PostgresTransaction::ReconciledAt(PostgresCatalogSet &catalog_set, const string &name) {
	lock_guard<mutex> l(staleness_lock);
	auto entry = reconciled.find(make_pair(&catalog_set, name));
	return entry == reconciled.end() ? 0 : entry->second.checked_at;
}

void PostgresTransaction::SetOwnChange(PostgresCatalogSet &catalog_set, const string &name) {
	lock_guard<mutex> l(staleness_lock);
	auto &entry = reconciled[make_pair(&catalog_set, name)];
	entry.signature.clear();
	entry.checked_at = MAXIMUM_QUERY_ID;
}

void PostgresTransaction::RecordLookup(ClientContext &context, PostgresCatalogSet &catalog_set, const string &name) {
	idx_t query_number = GetActiveQuery(context);
	lock_guard<mutex> l(staleness_lock);
	if (statement_lookups_query != query_number) {
		statement_lookups.clear();
		statement_lookups_query = query_number;
	}
	for (auto &lookup : statement_lookups) {
		if (&lookup.first.get() == &catalog_set && lookup.second == name) {
			return;
		}
	}
	statement_lookups.emplace_back(catalog_set, name);
}

idx_t PostgresTransaction::InvalidateStatementLookups(ClientContext &context) {
	idx_t query_number = GetActiveQuery(context);
	vector<pair<reference<PostgresCatalogSet>, string>> lookups;
	{
		lock_guard<mutex> l(staleness_lock);
		if (statement_lookups_query != query_number) {
			return 0;
		}
		lookups = std::move(statement_lookups);
		statement_lookups.clear();
	}
	idx_t invalidated = 0;
	for (auto &lookup : lookups) {
		if (lookup.first.get().InvalidateEntry(lookup.second)) {
			invalidated++;
		}
	}
	return invalidated;
}

void PostgresTransaction::SetColumnCheck(const string &sql, unique_ptr<PostgresColumnCheck> check) {
	lock_guard<mutex> l(column_checks_lock);
	if (!check || check->Empty()) {
		column_checks.erase(sql);
		return;
	}
	column_checks[sql] = std::move(check);
}

unique_ptr<PostgresColumnCheck> PostgresTransaction::TakeColumnCheck(const string &sql) {
	lock_guard<mutex> l(column_checks_lock);
	auto entry = column_checks.find(sql);
	if (entry == column_checks.end()) {
		return nullptr;
	}
	auto check = std::move(entry->second);
	column_checks.erase(entry);
	return check;
}

string PostgresTransaction::GetTemporarySchema(ClientContext &context) {
	if (temporary_schema.empty()) {
		auto result = Query(context, "SELECT nspname FROM pg_namespace WHERE oid = pg_my_temp_schema();");
		if (result->Count() < 1) {
			// no temporary tables exist yet in this connection
			// create a random temporary table and return
			Query(context, "CREATE TEMPORARY TABLE __internal_temporary_table(i INTEGER)");
			result = Query(context, "SELECT nspname FROM pg_namespace WHERE oid = pg_my_temp_schema();");
			if (result->Count() < 1) {
				throw BinderException("Could not find temporary schema pg_temp_NNN for this connection");
			}
		}
		temporary_schema = result->GetString(0, 0);
	}
	return temporary_schema;
}

idx_t PostgresTransaction::GetActiveQuery(ClientContext &context) {
	return context.transaction.GetActiveQuery();
}

PostgresTransaction &PostgresTransaction::Get(ClientContext &context, Catalog &catalog) {
	return Transaction::Get(context, catalog).Cast<PostgresTransaction>();
}

} // namespace duckdb
