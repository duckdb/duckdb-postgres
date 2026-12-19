//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/postgres_catalog_set.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/transaction/transaction.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/thread.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/common/unordered_set.hpp"

namespace duckdb {
struct DropInfo;
class PostgresResult;
class PostgresSchemaEntry;
class PostgresTransaction;

//! How the cached entries of a catalog set are checked for changes that were made in Postgres by someone else
enum class PostgresStalenessMode : uint8_t {
	//! The entries are never checked once they are loaded
	NONE,
	//! Every entry has its own revision marker: a lookup checks (and reloads) only the entry it returns
	PER_ENTRY,
	//! The entries have one revision marker (custom staleness query): all of them are reloaded when it changes
	WHOLE_SET
};

//! The revision markers that a staleness query has read from Postgres
struct PostgresStalenessCheck {
	//! The number of the next DuckDB query at the time the check has started. The statements with a lower query
	//! number have started before the check, so it has seen everything that was committed before they started
	idx_t checked_at = 0;
	//! Snapshot of the server (pg_current_snapshot) taken right before the markers were read. It only changes when
	//! a transaction that has written something completes, empty if not available
	string snapshot;
	//! PER_ENTRY: entry name -> identity and revision marker
	unordered_map<string, string> signatures;
	//! WHOLE_SET: the result of the staleness query
	string set_signature;
};

class PostgresCatalogSet {
public:
	PostgresCatalogSet(Catalog &catalog, bool is_loaded);
	virtual ~PostgresCatalogSet() = default;

	optional_ptr<CatalogEntry> GetEntry(ClientContext &context, PostgresTransaction &transaction, const string &name);
	void DropEntry(ClientContext &context, PostgresTransaction &transaction, DropInfo &info);
	void Scan(ClientContext &context, PostgresTransaction &transaction,
	          const std::function<void(CatalogEntry &)> &callback);
	virtual optional_ptr<CatalogEntry> CreateEntry(PostgresTransaction &transaction, shared_ptr<CatalogEntry> entry);
	void ClearEntries();
	//! The entry if it is cached: nothing is loaded from Postgres and the entry is not checked for changes
	shared_ptr<CatalogEntry> GetCachedEntry(const string &name);
	//! Remove an entry from the cache (without dropping it) - it is reloaded when it is looked up the next time.
	//! Returns whether the entry was cached
	bool InvalidateEntry(const string &name);
	virtual bool SupportReload() const {
		return false;
	}
	//! Loads one entry from Postgres, replacing the cached one. Must be called with load_lock held
	virtual optional_ptr<CatalogEntry> ReloadEntry(ClientContext &context, PostgresTransaction &transaction,
	                                               const string &name);

protected:
	virtual void LoadEntries(ClientContext &context, PostgresTransaction &transaction) = 0;
	//! Whether or not the catalog set contains dependencies to itself that have
	//! to be resolved WHILE loading
	virtual bool HasInternalDependencies() const {
		return false;
	}
	virtual PostgresStalenessMode StalenessMode(ClientContext &context) const {
		return PostgresStalenessMode::NONE;
	}
	//! Query that returns (identity, name, revision marker) of the entries. With PER_ENTRY and a non-empty
	//! entry_name it only returns that entry
	virtual string GetStalenessQuery(ClientContext &context, const string &entry_name) const;
	//! Query that returns the snapshot of the server, empty if it cannot be used with the staleness query
	virtual string GetSnapshotQuery(ClientContext &context) const {
		return string();
	}
	//! Called before LoadEntries with the markers that were just read: entries that were read from Postgres in
	//! advance must not be used when something could have changed since then
	virtual void VerifyPreloadedEntries(const PostgresStalenessCheck &check) {
	}
	//! Called with load_lock held when all the entries are removed from the cache: entries that were read from
	//! Postgres in advance are older than what has made the cache invalid
	virtual void EntriesCleared() {
	}
	void TryLoadEntries(ClientContext &context, PostgresTransaction &transaction);

	//! Reads the revision markers of the set (or of one entry), on the connection of the transaction or on a
	//! short-lived pooled connection. extra_query is run in the same round trip, after the staleness query
	PostgresStalenessCheck RunStalenessCheck(ClientContext &context, PostgresTransaction &transaction,
	                                         const string &entry_name, bool use_transaction_connection,
	                                         const string &extra_query = string(),
	                                         unique_ptr<PostgresResult> *extra_result = nullptr);
	//! Remove an entry from the cache before it is loaded again
	void EraseEntry(const string &name);
	//! Stores the markers of an entry that was loaded right after `check` has read them
	void SetEntryLoaded(ClientContext &context, const string &name, const PostgresStalenessCheck &check);
	//! An entry was created or dropped in Postgres by this transaction: the markers that are stored for it (or for
	//! the set) do not describe it any more
	void SetEntryModified(ClientContext &context, PostgresTransaction &transaction, const string &name, bool dropped);

private:
	//! The staleness state of a cached entry (PER_ENTRY)
	struct EntryStaleness {
		//! Identity and revision marker of the entry when it was loaded, empty if not known
		string signature;
		//! Server snapshot taken before the marker was read (or confirmed) the last time
		string snapshot;
		//! PostgresStalenessCheck::checked_at of the last check that has confirmed the entry
		idx_t checked_at = 0;
	};

	//! Runs LoadEntries, must be called with load_lock held
	void LoadEntriesLocked(ClientContext &context, PostgresTransaction &transaction);
	//! Must be called with load_lock held
	void ClearEntriesLocked();
	//! Returns with entry_lock held
	unique_lock<mutex> LoadEntriesForRead(ClientContext &context, PostgresTransaction &transaction);
	//! Looks up a cached entry, entry_name is set to its name in Postgres if the entry is (or was) cached. Must be
	//! called with entry_lock held
	optional_ptr<shared_ptr<CatalogEntry>> FindEntryLocked(const string &name, string &entry_name);
	//! Must be called with entry_lock held
	bool InvalidateEntryLocked(const string &name);
	//! Makes sure that the cached entry reflects everything that was committed in Postgres before the current
	//! statement has started: the entry is removed from the cache if it has changed
	void VerifyEntry(ClientContext &context, PostgresTransaction &transaction, const string &name);
	//! The same for all the entries of the set, including the ones that were created or dropped
	void VerifyEntries(ClientContext &context, PostgresTransaction &transaction);
	//! Whether nothing was committed in Postgres since the set was checked the last time
	bool SnapshotUnchanged(ClientContext &context, idx_t query_number);
	//! Loads the entries that were removed from the cache with InvalidateEntry
	void ReloadInvalidatedEntries(ClientContext &context, PostgresTransaction &transaction);

protected:
	Catalog &catalog;

private:
	mutex entry_lock;
	mutex load_lock;
	unordered_map<string, shared_ptr<CatalogEntry>> entries;
	case_insensitive_map_t<string> entry_map;
	atomic<bool> is_loaded;
	atomic<thread_id> loading_thread;
	//! Entries that were removed from the cache and may still exist in Postgres (protected by entry_lock)
	unordered_set<string> invalidated_entries;
	//! Staleness state, protected by entry_lock
	unordered_map<string, EntryStaleness> entry_staleness;
	//! The result of the custom staleness query when the entries were loaded (WHOLE_SET)
	string set_signature;
	//! Server snapshot taken before the set as a whole was checked the last time
	string set_snapshot;
	//! PostgresStalenessCheck::checked_at of the last check of the set as a whole
	idx_t set_checked_at = 0;
};

class PostgresInSchemaSet : public PostgresCatalogSet {
public:
	PostgresInSchemaSet(PostgresSchemaEntry &schema, bool is_loaded);

	optional_ptr<CatalogEntry> CreateEntry(PostgresTransaction &transaction, shared_ptr<CatalogEntry> entry) override;

protected:
	PostgresSchemaEntry &schema;
};

struct PostgresResultSlice {
	PostgresResultSlice(shared_ptr<PostgresResult> result_p, idx_t start, idx_t end)
	    : result(std::move(result_p)), start(start), end(end) {
	}

	PostgresResult &GetResult() {
		return *result;
	}

	shared_ptr<PostgresResult> result;
	idx_t start;
	idx_t end;
	//! Server snapshot at which the result was read, empty if not known
	string snapshot;
};

} // namespace duckdb
