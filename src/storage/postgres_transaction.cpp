#include "storage/postgres_transaction.hpp"
#include "duckdb/main/client_context.hpp"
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
                                         ClientContext &context)
    : Transaction(manager, context), access_mode(postgres_catalog.access_mode),
      isolation_level(postgres_catalog.isolation_level) {
	auto oauth_token_holder = SetThreadLocalOAuthTokenFromSessionOption(context);
	connection = postgres_catalog.GetConnectionPool().Acquire();
}

PostgresTransaction::~PostgresTransaction() = default;

optional_ptr<ClientContext> PostgresTransaction::GetContext() {
	return context.lock();
}

void PostgresTransaction::Start() {
	transaction_state = PostgresTransactionState::TRANSACTION_NOT_YET_STARTED;
}
void PostgresTransaction::Commit() {
	if (transaction_state == PostgresTransactionState::TRANSACTION_STARTED) {
		transaction_state = PostgresTransactionState::TRANSACTION_FINISHED;
		// the commit is not cancelled when the query is interrupted: its outcome would be unknown
		auto &con = GetConnectionRaw();
		auto result = con.QueryNoInterrupt(GetContext(), "COMMIT");
		// Postgres ends a failed transaction with a rollback and reports that in the command tag only. A scan that
		// was stopped before the end of its result is cancelled without an error when the query is interrupted
		// (or runs out of time) while the rest of the result is discarded, that fails the transaction of the scan
		bool stream_cancelled = con.ResetStreamCancelled();
		if (stream_cancelled && StringUtil::CIEquals(PQcmdStatus(result->res), "ROLLBACK")) {
			throw TransactionException("the transaction was rolled back by the Postgres server: one of its "
			                           "queries was cancelled when the query was interrupted");
		}
	}
	vector<pair<reference<PostgresCatalogSet>, string>> to_promote;
	{
		lock_guard<mutex> l(pending_signatures_lock);
		to_promote = std::move(pending_signatures);
	}
	for (auto &entry : to_promote) {
		entry.first.get().PromoteStalenessSignature(std::move(entry.second));
	}
}
void PostgresTransaction::Rollback() {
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
			con.QueryNoInterrupt(GetContext(), "ROLLBACK");
		}
	}
	lock_guard<mutex> l(pending_signatures_lock);
	pending_signatures.clear();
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

PostgresConnection &PostgresTransaction::GetConnection() {
	auto &con = GetConnectionRaw();
	lock_guard<mutex> guard(transaction_state_lock);
	if (transaction_state == PostgresTransactionState::TRANSACTION_NOT_YET_STARTED) {
		transaction_state = PostgresTransactionState::TRANSACTION_STARTED;
		string query = GetBeginTransactionQuery();
		con.Execute(GetContext(), query);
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

unique_ptr<PostgresResult> PostgresTransaction::Query(const string &query) {
	auto &con = GetConnectionRaw();
	unique_lock<mutex> guard(transaction_state_lock);
	if (transaction_state == PostgresTransactionState::TRANSACTION_NOT_YET_STARTED) {
		transaction_state = PostgresTransactionState::TRANSACTION_STARTED;
		string transaction_start = GetBeginTransactionQuery();
		transaction_start += ";\n";
		return con.Query(GetContext(), transaction_start + query);
	}
	guard.unlock();
	return con.Query(GetContext(), query);
}

unique_ptr<PostgresResult> PostgresTransaction::QueryWithoutTransaction(const string &query) {
	auto &con = GetConnectionRaw();
	if (transaction_state == PostgresTransactionState::TRANSACTION_STARTED) {
		throw std::runtime_error("Execution without a Transaction is not possible if a Transaction already started");
	}
	if (access_mode == AccessMode::READ_ONLY) {
		throw std::runtime_error("Execution without a Transaction is not possible in Read Only Mode");
	}
	return con.Query(GetContext(), query);
}

vector<unique_ptr<PostgresResult>> PostgresTransaction::ExecuteQueries(ClientContext &context, const string &queries) {
	auto &con = GetConnectionRaw();
	unique_lock<mutex> guard(transaction_state_lock);
	if (transaction_state == PostgresTransactionState::TRANSACTION_NOT_YET_STARTED) {
		transaction_state = PostgresTransactionState::TRANSACTION_STARTED;
		string transaction_start = GetBeginTransactionQuery();
		transaction_start += ";\n";
		return con.ExecuteQueries(context, transaction_start + queries);
	}
	guard.unlock();
	return con.ExecuteQueries(context, queries);
}

optional_ptr<CatalogEntry> PostgresTransaction::ReferenceEntry(shared_ptr<CatalogEntry> &entry) {
	auto &ref = *entry;
	lock_guard<mutex> l(referenced_entries_lock);
	referenced_entries.emplace(ref, entry);
	return ref;
}

void PostgresTransaction::StageStalenessSignature(PostgresCatalogSet &catalog_set, string signature) {
	lock_guard<mutex> l(pending_signatures_lock);
	pending_signatures.emplace_back(catalog_set, std::move(signature));
}

string PostgresTransaction::GetTemporarySchema() {
	if (temporary_schema.empty()) {
		auto result = Query("SELECT nspname FROM pg_namespace WHERE oid = pg_my_temp_schema();");
		if (result->Count() < 1) {
			// no temporary tables exist yet in this connection
			// create a random temporary table and return
			Query("CREATE TEMPORARY TABLE __internal_temporary_table(i INTEGER)");
			result = Query("SELECT nspname FROM pg_namespace WHERE oid = pg_my_temp_schema();");
			if (result->Count() < 1) {
				throw BinderException("Could not find temporary schema pg_temp_NNN for this connection");
			}
		}
		temporary_schema = result->GetString(0, 0);
	}
	return temporary_schema;
}

PostgresTransaction &PostgresTransaction::Get(ClientContext &context, Catalog &catalog) {
	return Transaction::Get(context, catalog).Cast<PostgresTransaction>();
}

} // namespace duckdb
