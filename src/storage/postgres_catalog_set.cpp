#include "storage/postgres_catalog_set.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/catalog/catalog.hpp"

#include "storage/postgres_catalog.hpp"
#include "storage/postgres_transaction.hpp"
#include "duckdb/parser/parsed_data/drop_info.hpp"
#include "storage/postgres_schema_entry.hpp"
#include "duckdb/main/database_manager.hpp"

namespace duckdb {

//! When more entries than this have changed in Postgres, all the entries of the set are loaded again with one
//! query instead of one query per entry
static constexpr idx_t MAX_ENTRY_RELOADS = 8;

PostgresCatalogSet::PostgresCatalogSet(Catalog &catalog, bool is_loaded_p)
    : catalog(catalog), is_loaded(is_loaded_p), loading_thread(thread_id()) {
}

optional_ptr<shared_ptr<CatalogEntry>> PostgresCatalogSet::FindEntryLocked(const string &name, string &entry_name) {
	entry_name = name;
	auto entry = entries.find(name);
	if (entry != entries.end()) {
		return &entry->second;
	}
	// check the case insensitive map
	auto name_entry = entry_map.find(name);
	if (name_entry == entry_map.end()) {
		return nullptr;
	}
	entry_name = name_entry->second;
	entry = entries.find(entry_name);
	if (entry == entries.end()) {
		return nullptr;
	}
	return &entry->second;
}

optional_ptr<CatalogEntry> PostgresCatalogSet::GetEntry(ClientContext &context, PostgresTransaction &transaction,
                                                        const string &name) {
	// remove the entry from the cache if it was changed in Postgres
	VerifyEntry(context, transaction, name);
	string entry_name;
	{
		auto l = LoadEntriesForRead(context, transaction);
		auto entry = FindEntryLocked(name, entry_name);
		if (entry) {
			auto result = transaction.ReferenceEntry(*entry);
			if (SupportReload()) {
				transaction.RecordLookup(context, *this, entry_name);
			}
			return result;
		}
	}
	// entry not found
	if (!SupportReload()) {
		return nullptr;
	}
	{
		lock_guard<mutex> lock(load_lock);
		// try loading the entry again - maybe there has been a change remotely
		auto entry = ReloadEntry(context, transaction, entry_name);
		{
			lock_guard<mutex> l(entry_lock);
			invalidated_entries.erase(entry_name);
		}
		if (entry) {
			transaction.RecordLookup(context, *this, entry_name);
			return entry;
		}
	}
	if (StalenessMode(context) != PostgresStalenessMode::PER_ENTRY) {
		return nullptr;
	}
	// Postgres does not have an entry with this name. An entry that was created there since the entries were loaded
	// can have a name that only differs in case: load the new entries, they are compared case insensitively
	VerifyEntries(context, transaction);
	ReloadInvalidatedEntries(context, transaction);
	auto l = LoadEntriesForRead(context, transaction);
	auto entry = FindEntryLocked(name, entry_name);
	if (!entry) {
		return nullptr;
	}
	auto result = transaction.ReferenceEntry(*entry);
	transaction.RecordLookup(context, *this, entry_name);
	return result;
}

string PostgresCatalogSet::GetStalenessQuery(ClientContext &context, const string &entry_name) const {
	throw InternalException("PostgresCatalogSet does not support GetStalenessQuery");
}

static string TerminateQuery(string query) {
	while (!query.empty() && (StringUtil::CharacterIsSpace(query.back()) || query.back() == ';')) {
		query.pop_back();
	}
	return query + ";\n";
}

PostgresStalenessCheck PostgresCatalogSet::RunStalenessCheck(ClientContext &context, PostgresTransaction &transaction,
                                                             const string &entry_name, bool use_transaction_connection,
                                                             const string &extra_query,
                                                             unique_ptr<PostgresResult> *extra_result) {
	auto &pg_catalog = catalog.Cast<PostgresCatalog>();
	auto mode = StalenessMode(context);
	PostgresStalenessCheck check;
	// read before the queries are sent: the check does not cover a statement that starts while it runs
	check.checked_at = DatabaseManager::Get(context).ActiveQueryNumber();
	// the snapshot is read first: when it is the same in a later check, nothing has changed since this one
	auto snapshot_query = GetSnapshotQuery(context);
	auto query = snapshot_query + TerminateQuery(GetStalenessQuery(context, entry_name)) + extra_query;
	vector<unique_ptr<PostgresResult>> results;
	if (use_transaction_connection) {
		// what the transaction sees, including its own changes - or the catalog as it is now, when the transaction
		// has an older snapshot
		results = transaction.ExecuteCatalogQueries(context, query);
	} else {
		// a short-lived pooled connection, not the one of the transaction: it sees what a statement that starts
		// now sees, and the transaction is not started (pinning a backend with transaction pooling) for the check
		auto connection = pg_catalog.GetConnectionPool().Acquire();
		results = connection.GetConnection().ExecuteQueries(context, query);
	}
	idx_t result_idx = 0;
	idx_t expected_results = (snapshot_query.empty() ? 0 : 1) + 1 + (extra_query.empty() ? 0 : 1);
	if (results.size() != expected_results) {
		throw InvalidInputException("pg_staleness_query must be a single query that returns rows");
	}
	if (!snapshot_query.empty()) {
		auto &snapshot_result = *results[result_idx++];
		if (snapshot_result.Count() != 1 || snapshot_result.ColumnCount() != 1) {
			throw InternalException("Failed to read the snapshot of the Postgres server");
		}
		check.snapshot = snapshot_result.GetString(0, 0);
	}
	auto &result = *results[result_idx++];
	if (result.ColumnCount() < 3) {
		throw InvalidInputException(
		    "pg_staleness_query must return at least 3 columns (identity, name, revision marker), got %llu",
		    result.ColumnCount());
	}
	auto rows = result.Count();
	// never empty, an empty signature is one that is not known
	check.set_signature = "\x02";
	for (idx_t row = 0; row < rows; row++) {
		if (mode == PostgresStalenessMode::PER_ENTRY) {
			string signature = result.GetString(row, 0);
			signature += '\0';
			signature += result.GetString(row, 2);
			check.signatures[result.GetString(row, 1)] = std::move(signature);
			continue;
		}
		check.set_signature += result.GetString(row, 0);
		check.set_signature += '\0';
		check.set_signature += result.GetString(row, 1);
		check.set_signature += '\0';
		check.set_signature += result.GetString(row, 2);
		check.set_signature += '\x01';
	}
	if (extra_result) {
		*extra_result = std::move(results[result_idx]);
	}
	if (!use_transaction_connection && !check.snapshot.empty()) {
		// the snapshot of a transaction can be older than the statements that run in it
		pg_catalog.SetStalenessSnapshot(check.checked_at, check.snapshot);
	}
	return check;
}

void PostgresCatalogSet::LoadEntriesLocked(ClientContext &context, PostgresTransaction &transaction) {
	loading_thread = ThreadUtil::GetThreadId();
	try {
		auto mode = StalenessMode(context);
		PostgresStalenessCheck check;
		if (mode != PostgresStalenessMode::NONE) {
			// the markers are read before the entries and on the same connection: a change that is made in between
			// is found by the next check (the marker is then older than the entry, never the other way around)
			check = RunStalenessCheck(context, transaction, string(), /*use_transaction_connection=*/true);
			VerifyPreloadedEntries(check);
		}
		LoadEntries(context, transaction);
		if (mode != PostgresStalenessMode::NONE) {
			lock_guard<mutex> l(entry_lock);
			entry_staleness.clear();
			for (auto &signature : check.signatures) {
				auto &staleness = entry_staleness[signature.first];
				staleness.signature = signature.second;
				staleness.snapshot = check.snapshot;
				staleness.checked_at = check.checked_at;
			}
			set_signature = mode == PostgresStalenessMode::WHOLE_SET ? check.set_signature : string();
			set_snapshot = check.snapshot;
			set_checked_at = check.checked_at;
		}
	} catch (...) {
		loading_thread = thread_id();
		throw;
	}
	is_loaded = true;
	loading_thread = thread_id();
}

unique_lock<mutex> PostgresCatalogSet::LoadEntriesForRead(ClientContext &context, PostgresTransaction &transaction) {
	while (true) {
		TryLoadEntries(context, transaction);
		unique_lock<mutex> l(entry_lock);
		// the loading thread may read partially loaded entries
		if (is_loaded || loading_thread == ThreadUtil::GetThreadId()) {
			return l;
		}
	}
}

void PostgresCatalogSet::TryLoadEntries(ClientContext &context, PostgresTransaction &transaction) {
	if (is_loaded) {
		return;
	}
	if (HasInternalDependencies() && loading_thread == ThreadUtil::GetThreadId()) {
		return;
	}
	lock_guard<mutex> lock(load_lock);
	if (is_loaded) {
		// someone else already loaded while we were waiting for the lock.
		return;
	}
	LoadEntriesLocked(context, transaction);
}

bool PostgresCatalogSet::SnapshotUnchanged(ClientContext &context, idx_t query_number) {
	auto &pg_catalog = catalog.Cast<PostgresCatalog>();
	string snapshot;
	idx_t checked_at;
	if (!pg_catalog.GetStalenessSnapshot(query_number, snapshot, checked_at)) {
		// no check has read the snapshot since the statement has started
		auto snapshot_query = GetSnapshotQuery(context);
		if (snapshot_query.empty()) {
			return false;
		}
		{
			lock_guard<mutex> l(entry_lock);
			if (set_snapshot.empty()) {
				return false;
			}
		}
		checked_at = DatabaseManager::Get(context).ActiveQueryNumber();
		auto connection = pg_catalog.GetConnectionPool().Acquire();
		auto result = connection.GetConnection().Query(context, snapshot_query);
		if (result->Count() != 1 || result->ColumnCount() != 1) {
			throw InternalException("Failed to read the snapshot of the Postgres server");
		}
		snapshot = result->GetString(0, 0);
		pg_catalog.SetStalenessSnapshot(checked_at, snapshot);
	}
	lock_guard<mutex> l(entry_lock);
	if (!is_loaded || set_snapshot != snapshot) {
		return false;
	}
	// no transaction that has written something has completed since the last check of the set
	set_checked_at = MaxValue<idx_t>(set_checked_at, checked_at);
	return true;
}

void PostgresCatalogSet::VerifyEntry(ClientContext &context, PostgresTransaction &transaction, const string &name) {
	auto mode = StalenessMode(context);
	if (mode == PostgresStalenessMode::NONE) {
		return;
	}
	if (mode == PostgresStalenessMode::WHOLE_SET) {
		VerifyEntries(context, transaction);
		return;
	}
	auto &pg_catalog = catalog.Cast<PostgresCatalog>();
	// the entry is checked once per statement: a check that has started after the statement covers everything that
	// was committed before the statement
	idx_t query_number = PostgresTransaction::GetActiveQuery(context);
	string entry_name;
	string entry_snapshot;
	{
		auto l = LoadEntriesForRead(context, transaction);
		if (set_checked_at > query_number) {
			return;
		}
		if (!FindEntryLocked(name, entry_name)) {
			// not cached: the entry is looked up in Postgres
			return;
		}
		auto staleness = entry_staleness.find(entry_name);
		if (staleness != entry_staleness.end()) {
			if (staleness->second.checked_at > query_number) {
				return;
			}
			entry_snapshot = staleness->second.snapshot;
		}
	}
	if (transaction.ReconciledAt(*this, entry_name) > query_number) {
		return;
	}
	string snapshot;
	idx_t snapshot_checked_at;
	if (!entry_snapshot.empty() && pg_catalog.GetStalenessSnapshot(query_number, snapshot, snapshot_checked_at) &&
	    snapshot == entry_snapshot) {
		// another check of this statement has read the snapshot of the server, and it is the one of the last check
		// of this entry: no transaction that has written something has completed in between
		lock_guard<mutex> l(entry_lock);
		auto staleness = entry_staleness.find(entry_name);
		if (staleness != entry_staleness.end() && staleness->second.snapshot == snapshot) {
			staleness->second.checked_at = MaxValue<idx_t>(staleness->second.checked_at, snapshot_checked_at);
			return;
		}
	}
	auto check = RunStalenessCheck(context, transaction, entry_name, /*use_transaction_connection=*/false);

	lock_guard<mutex> l(entry_lock);
	if (!is_loaded) {
		return;
	}
	auto staleness = entry_staleness.find(entry_name);
	if (staleness != entry_staleness.end() && staleness->second.checked_at >= check.checked_at) {
		// checked (or loaded again) in the meantime
		return;
	}
	auto current = check.signatures.find(entry_name);
	string current_signature = current == check.signatures.end() ? string() : current->second;
	if (staleness != entry_staleness.end() && !current_signature.empty() &&
	    staleness->second.signature == current_signature) {
		staleness->second.checked_at = check.checked_at;
		staleness->second.snapshot = check.snapshot;
		return;
	}
	if (transaction.IsReconciled(*this, entry_name, current_signature, check.checked_at)) {
		// the transaction has already loaded the entry for this state of Postgres
		return;
	}
	// changed or dropped in Postgres (or loaded without a marker): the entry is loaded again when it is used
	InvalidateEntryLocked(entry_name);
	transaction.SetReconciled(*this, entry_name, current_signature, check.checked_at);
}

void PostgresCatalogSet::VerifyEntries(ClientContext &context, PostgresTransaction &transaction) {
	auto mode = StalenessMode(context);
	if (mode == PostgresStalenessMode::NONE) {
		return;
	}
	idx_t query_number = PostgresTransaction::GetActiveQuery(context);
	{
		lock_guard<mutex> l(entry_lock);
		if (!is_loaded || set_checked_at > query_number) {
			// when not loaded: the entries are read from Postgres by the caller
			return;
		}
	}
	if (transaction.ReconciledAt(*this, string()) > query_number) {
		return;
	}
	if (SnapshotUnchanged(context, query_number)) {
		return;
	}
	auto check = RunStalenessCheck(context, transaction, string(), /*use_transaction_connection=*/false);

	lock_guard<mutex> load_guard(load_lock);
	bool reload = false;
	// the entries that are not the same in Postgres, with their markers there (empty if they do not exist)
	vector<pair<string, string>> changed;
	{
		lock_guard<mutex> l(entry_lock);
		if (!is_loaded || set_checked_at >= check.checked_at) {
			return;
		}
		if (mode == PostgresStalenessMode::WHOLE_SET) {
			if (set_signature == check.set_signature) {
				set_checked_at = check.checked_at;
				return;
			}
			if (transaction.IsReconciled(*this, string(), check.set_signature, check.checked_at)) {
				return;
			}
			reload = true;
		} else {
			for (auto &entry : entries) {
				auto &entry_name = entry.first;
				auto staleness = entry_staleness.find(entry_name);
				if (staleness != entry_staleness.end() && staleness->second.checked_at >= check.checked_at) {
					continue;
				}
				auto current = check.signatures.find(entry_name);
				if (current == check.signatures.end()) {
					// dropped
					changed.emplace_back(entry_name, string());
				} else if (staleness == entry_staleness.end() || staleness->second.signature != current->second) {
					changed.emplace_back(entry_name, current->second);
				} else {
					staleness->second.checked_at = check.checked_at;
					staleness->second.snapshot = check.snapshot;
				}
			}
			for (auto &current : check.signatures) {
				if (entries.find(current.first) != entries.end()) {
					continue;
				}
				auto staleness = entry_staleness.find(current.first);
				if (staleness != entry_staleness.end() && staleness->second.signature == current.second) {
					// could not be loaded before and has not changed since (e.g. a table without columns)
					staleness->second.checked_at = MaxValue<idx_t>(staleness->second.checked_at, check.checked_at);
					continue;
				}
				// created, or removed from the cache before
				changed.emplace_back(current.first, current.second);
			}
			// without the entries that the transaction has already loaded for this state of Postgres
			changed.erase(std::remove_if(changed.begin(), changed.end(),
			                             [&](const pair<string, string> &entry) {
				                             return transaction.IsReconciled(*this, entry.first, entry.second,
				                                                             check.checked_at);
			                             }),
			              changed.end());
			if (changed.size() > MAX_ENTRY_RELOADS) {
				reload = true;
			} else {
				// loaded again by ReloadInvalidatedEntries, or when they are looked up
				for (auto &entry : changed) {
					InvalidateEntryLocked(entry.first);
				}
				set_checked_at = check.checked_at;
				set_snapshot = check.snapshot;
			}
		}
	}
	if (reload) {
		ClearEntriesLocked();
		LoadEntriesLocked(context, transaction);
	}
	if (mode == PostgresStalenessMode::WHOLE_SET) {
		transaction.SetReconciled(*this, string(), check.set_signature, check.checked_at);
	}
	for (auto &entry : changed) {
		transaction.SetReconciled(*this, entry.first, entry.second, check.checked_at);
	}
}

void PostgresCatalogSet::ReloadInvalidatedEntries(ClientContext &context, PostgresTransaction &transaction) {
	if (!SupportReload()) {
		return;
	}
	{
		lock_guard<mutex> l(entry_lock);
		if (!is_loaded || invalidated_entries.empty()) {
			return;
		}
	}
	lock_guard<mutex> load_guard(load_lock);
	vector<string> names;
	{
		lock_guard<mutex> l(entry_lock);
		if (!is_loaded) {
			return;
		}
		for (auto &name : invalidated_entries) {
			if (entries.find(name) == entries.end()) {
				names.push_back(name);
			}
		}
		invalidated_entries.clear();
	}
	for (idx_t i = 0; i < names.size(); i++) {
		try {
			ReloadEntry(context, transaction, names[i]);
		} catch (...) {
			// keep the entries that were not loaded
			lock_guard<mutex> l(entry_lock);
			invalidated_entries.insert(names.begin() + i, names.end());
			throw;
		}
	}
}

optional_ptr<CatalogEntry> PostgresCatalogSet::ReloadEntry(ClientContext &context, PostgresTransaction &transaction,
                                                           const string &name) {
	throw InternalException("PostgresCatalogSet does not support ReloadEntry");
}

void PostgresCatalogSet::EraseEntry(const string &name) {
	lock_guard<mutex> l(entry_lock);
	entries.erase(name);
	entry_staleness.erase(name);
}

void PostgresCatalogSet::SetEntryLoaded(ClientContext &context, const string &name,
                                        const PostgresStalenessCheck &check) {
	lock_guard<mutex> l(entry_lock);
	invalidated_entries.erase(name);
	if (StalenessMode(context) != PostgresStalenessMode::PER_ENTRY) {
		return;
	}
	auto &staleness = entry_staleness[name];
	auto signature = check.signatures.find(name);
	// without a marker the entry is loaded again by the next check
	staleness.signature = signature == check.signatures.end() ? string() : signature->second;
	staleness.snapshot = check.snapshot;
	staleness.checked_at = check.checked_at;
}

void PostgresCatalogSet::SetEntryModified(ClientContext &context, PostgresTransaction &transaction, const string &name,
                                          bool dropped) {
	auto mode = StalenessMode(context);
	if (mode == PostgresStalenessMode::WHOLE_SET) {
		// the marker is read on the connection of the transaction, which sees the change
		auto check = RunStalenessCheck(context, transaction, string(), /*use_transaction_connection=*/true);
		lock_guard<mutex> l(entry_lock);
		set_signature = check.set_signature;
		set_checked_at = check.checked_at;
	}
	if (mode != PostgresStalenessMode::NONE) {
		// the change is not committed yet: a check, which runs on another connection, does not see it. The
		// transaction uses what it has cached, everyone else loads the entry again
		transaction.SetOwnChange(*this, mode == PostgresStalenessMode::WHOLE_SET ? string() : name);
	}
	lock_guard<mutex> l(entry_lock);
	entry_staleness.erase(name);
	if (dropped) {
		invalidated_entries.erase(name);
	}
}

void PostgresCatalogSet::DropEntry(ClientContext &context, PostgresTransaction &transaction, DropInfo &info) {
	string drop_query = "DROP ";
	drop_query += CatalogTypeToString(info.type) + " ";
	if (info.if_not_found == OnEntryNotFound::RETURN_NULL) {
		drop_query += " IF EXISTS ";
	}
	if (!info.GetQualifiedName().Schema().empty() && info.type != CatalogType::SCHEMA_ENTRY) {
		drop_query += PostgresUtils::WriteIdentifier(info.GetQualifiedName().Schema().GetIdentifierName()) + ".";
	}
	drop_query += PostgresUtils::WriteIdentifier(info.GetQualifiedName().Name().GetIdentifierName());
	if (info.cascade) {
		drop_query += " CASCADE";
	}
	transaction.Query(context, drop_query);

	// erase the entry from the catalog set
	auto name = info.GetQualifiedName().Name().GetIdentifierName();
	{
		lock_guard<mutex> l(entry_lock);
		entries.erase(name);
	}
	SetEntryModified(context, transaction, name, /*dropped=*/true);
}

void PostgresCatalogSet::Scan(ClientContext &context, PostgresTransaction &transaction,
                              const std::function<void(CatalogEntry &)> &callback) {
	// remove the entries that were changed in Postgres from the cache, and load them again
	VerifyEntries(context, transaction);
	ReloadInvalidatedEntries(context, transaction);
	auto l = LoadEntriesForRead(context, transaction);
	for (auto &entry : entries) {
		transaction.ReferenceEntry(entry.second);
		callback(*entry.second);
	}
}

optional_ptr<CatalogEntry> PostgresCatalogSet::CreateEntry(PostgresTransaction &transaction,
                                                           shared_ptr<CatalogEntry> entry) {
	lock_guard<mutex> l(entry_lock);
	auto result = transaction.ReferenceEntry(entry);
	if (result->name.empty()) {
		throw InternalException("PostgresCatalogSet::CreateEntry called with empty name");
	}
	entry_map.insert(make_pair(result->name, result->name));
	entries.insert(make_pair(result->name, std::move(entry)));
	return result;
}

bool PostgresCatalogSet::InvalidateEntryLocked(const string &name) {
	entry_staleness.erase(name);
	if (SupportReload()) {
		// Scan loads the entry again
		invalidated_entries.insert(name);
	}
	return entries.erase(name) > 0;
}

bool PostgresCatalogSet::InvalidateEntry(const string &name) {
	lock_guard<mutex> l(entry_lock);
	string entry_name;
	FindEntryLocked(name, entry_name);
	return InvalidateEntryLocked(entry_name);
}

shared_ptr<CatalogEntry> PostgresCatalogSet::GetCachedEntry(const string &name) {
	lock_guard<mutex> l(entry_lock);
	string entry_name;
	auto entry = FindEntryLocked(name, entry_name);
	return entry ? *entry : nullptr;
}

void PostgresCatalogSet::ClearEntries() {
	lock_guard<mutex> load_guard(load_lock);
	ClearEntriesLocked();
}

void PostgresCatalogSet::ClearEntriesLocked() {
	lock_guard<mutex> entry_guard(entry_lock);
	entry_map.clear();
	entries.clear();
	invalidated_entries.clear();
	entry_staleness.clear();
	set_signature.clear();
	set_snapshot.clear();
	set_checked_at = 0;
	is_loaded = false;
	EntriesCleared();
}

PostgresInSchemaSet::PostgresInSchemaSet(PostgresSchemaEntry &schema, bool is_loaded)
    : PostgresCatalogSet(schema.ParentCatalog(), is_loaded), schema(schema) {
}

optional_ptr<CatalogEntry> PostgresInSchemaSet::CreateEntry(PostgresTransaction &transaction,
                                                            shared_ptr<CatalogEntry> entry) {
	entry->internal = schema.internal;
	return PostgresCatalogSet::CreateEntry(transaction, std::move(entry));
}

} // namespace duckdb
