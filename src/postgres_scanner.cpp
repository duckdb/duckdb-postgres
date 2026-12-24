#include "duckdb.hpp"
#include "duckdb/main/client_context.hpp"

#include <libpq-fe.h>

#include "dbconnector/attached.hpp"

#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/parser/parsed_data/create_table_function_info.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckdb/transaction/meta_transaction.hpp"

#include "postgres_oauth.hpp"
#include "postgres_filter_pushdown.hpp"
#include "postgres_scanner.hpp"
#include "postgres_column_check.hpp"
#include "postgres_result.hpp"
#include "postgres_binary_reader.hpp"
#include "postgres_text_reader.hpp"
#include "storage/postgres_catalog.hpp"
#include "storage/postgres_transaction.hpp"
#include "storage/postgres_table_set.hpp"

namespace duckdb {

static constexpr uint32_t POSTGRES_TID_MAX = 4294967295;

struct PostgresGlobalState;

struct PostgresLocalState : public LocalTableFunctionState {
	bool done = false;
	bool exec = false;
	bool no_connection = false;
	//! The query of the scan, "sql" is the same query or a COPY of it
	string query;
	string sql;
	vector<column_t> column_ids;
	TableFilterSet *filters;
	string col_names;
	//! Whether this scan reads using the text protocol (see PostgresBindData::text_protocol_fallback)
	bool use_text_protocol = false;
	//! Connection owned by the global state (pinned or transaction connection), if this thread uses it
	optional_ptr<PostgresConnection> global_connection;
	//! Pool connection ID of global_connection
	uint64_t global_connection_id = 0;
	idx_t batch_idx = 0;
	//! Connection of this thread, used when global_connection is not set
	PostgresPoolConnection pool_connection;
	unique_ptr<PostgresResultReader> reader;

	PostgresConnection &GetConnection();
	void ScanChunk(ClientContext &context, const PostgresBindData &bind_data, PostgresGlobalState &gstate,
	               DataChunk &output);
};

struct PostgresGlobalState : public GlobalTableFunctionState {
	explicit PostgresGlobalState(idx_t max_threads) : page_idx(0), batch_idx(0), max_threads(max_threads) {
	}

	~PostgresGlobalState();

	mutable mutex lock;
	idx_t page_idx;
	idx_t batch_idx;
	idx_t max_threads;
	unique_ptr<ColumnDataCollection> collection;
	ColumnDataScanState scan_state;
	bool used_main_thread = false;
	string snapshot;

	//! Returns the pinned connection if there is one, otherwise the connection of the current transaction
	PostgresConnection &GetConnection(ClientContext &context);
	//! Returns the pool connection ID of the connection returned by GetConnection
	uint64_t GetConnectionId(ClientContext &context);
	void SetConnectionSource(dbconnector::attached::AttachedCatalog attached_catalog, bool use_transaction,
	                         PostgresPoolConnection pinned_connection);

	bool TryOpenNewConnection(ClientContext &context, PostgresLocalState &lstate, const PostgresBindData &bind_data);
	idx_t MaxThreads() const override {
		return max_threads;
	}

private:
	dbconnector::attached::AttachedCatalog attached_catalog;
	bool use_transaction = true;
	PostgresPoolConnection pinned_connection;
};

static void PostgresGetSnapshot(ClientContext &context, const PostgresBindData &bind_data,
                                PostgresGlobalState &gstate) {
	// by default disable snapshotting
	gstate.snapshot = string();
	if (gstate.max_threads <= 1) {
		return;
	}
	// SET TRANSACTION SNAPSHOT requires REPEATABLE READ or SERIALIZABLE
	D_ASSERT(!bind_data.catalog_name.empty());
	auto attached_catalog = PostgresCatalog::Lookup(context, bind_data.catalog_name);
	auto &pg_catalog = attached_catalog.Get<PostgresCatalog>();
	if (pg_catalog.isolation_level == PostgresIsolationLevel::READ_COMMITTED) {
		return;
	}
	// reader threads can use the same snapshot
	auto &con = gstate.GetConnection(context);
	// snapshot export works on replicas since PostgreSQL 10 and on RDS/Aurora, so no recovery check is needed
	auto result = con.TryQuery(context, "SELECT pg_export_snapshot()");
	if (result) {
		gstate.snapshot = result->GetString(0, 0);
	}
}

void PostgresScanFunction::PrepareBind(PostgresVersion version, ClientContext &context, PostgresBindData &bind_data,
                                       int64_t approx_num_pages, optional_ptr<PostgresCatalog> pg_catalog) {
	// resolve the protocol before any decision that depends on it (ctid scan, max threads)
	// note that bind_data.use_text_protocol holds the value of the pg_use_text_protocol setting here
	bind_data.instance_type = version.type_v;
	if (pg_catalog) {
		// for an attached database the catalog decides. A COPY is used when the reader is neither in the text
		// protocol nor in the PLAIN_QUERY_BINARY query mode (see PostgresInitInternal and PostgresBinaryReader)
		switch (pg_catalog->GetReadProtocol(bind_data.query_mode, bind_data.use_text_protocol)) {
		case PostgresReadProtocol::COPY_BINARY:
		case PostgresReadProtocol::PLAIN_QUERY_BINARY:
			bind_data.use_text_protocol = false;
			break;
		case PostgresReadProtocol::PLAIN_QUERY_BINARY_WITH_TEXT_FALLBACK:
			bind_data.query_mode = PostgresQueryMode::PLAIN_QUERY_BINARY;
			bind_data.use_text_protocol = false;
			bind_data.text_protocol_fallback = true;
			break;
		case PostgresReadProtocol::PLAIN_QUERY_TEXT:
			bind_data.use_text_protocol = true;
			break;
		case PostgresReadProtocol::COPY_BINARY_UNSUPPORTED:
			if (!bind_data.command_only) {
				throw BinderException("Redshift does not support the binary COPY protocol (requested with the "
				                      "'COPY_BINARY' query mode or the USE_TEXT_PROTOCOL FALSE attach option), use "
				                      "query mode 'PLAIN_QUERY_BINARY' or 'PLAIN_QUERY_TEXT'");
			}
			// a command is executed as a plain query and reads no result
			bind_data.use_text_protocol = false;
			break;
		}
	} else if (version.type_v == PostgresInstanceType::REDSHIFT) {
		// no attached database (postgres_scan over a dsn) - Redshift does not support the binary COPY protocol
		bind_data.use_text_protocol = true;
	}
	Value pages_per_task;
	if (context.TryGetCurrentSetting("pg_pages_per_task", pages_per_task)) {
		bind_data.pages_per_task = UBigIntValue::Get(pages_per_task);
		if (bind_data.pages_per_task == 0) {
			bind_data.pages_per_task = PostgresBindData::DEFAULT_PAGES_PER_TASK;
		}
	}
	bool use_ctid_scan = true;
	Value pg_use_ctid_scan;
	if (context.TryGetCurrentSetting("pg_use_ctid_scan", pg_use_ctid_scan)) {
		use_ctid_scan = BooleanValue::Get(pg_use_ctid_scan);
	}
	if (bind_data.use_text_protocol) {
		// ctid scan is only supported for binary copy
		use_ctid_scan = false;
	}

	if (version.major_v < 14) {
		// Disable parallel CTID scan on older Postgres versions since it is not efficient
		// see https://github.com/duckdb/postgres_scanner/issues/186
		use_ctid_scan = false;
	}
	if (approx_num_pages < 0) {
		// negative relpages (e.g. partitioned tables) cannot use ctid scan
		use_ctid_scan = false;
	}
	if (!use_ctid_scan) {
		approx_num_pages = 0;
	}
	bind_data.SetTablePages(static_cast<idx_t>(approx_num_pages));
}

PostgresBindData::PostgresBindData(ClientContext &context, const Identifier &catalog_name_p)
    : catalog_name(catalog_name_p), query_mode(PostgresUtils::ExtractQueryMode(context)),
      use_text_protocol(PostgresUtils::ExtractUseTextProtocol(context)) {
}

void PostgresBindData::SetTablePages(idx_t approx_num_pages) {
	this->pages_approx = approx_num_pages;
	if (!read_only || use_text_protocol) {
		max_threads = 1;
	} else {
		max_threads = MaxValue<idx_t>(pages_approx / pages_per_task, 1);
	}
}

uint64_t PostgresGlobalState::GetConnectionId(ClientContext &context) {
	if (pinned_connection) {
		return pinned_connection.Id();
	}
	PostgresCatalog &catalog = attached_catalog.Get<PostgresCatalog>();
	return PostgresTransaction::Get(context, catalog).GetPoolConnectionId();
}

PostgresConnection &PostgresGlobalState::GetConnection(ClientContext &context) {
	if (pinned_connection) {
		return pinned_connection.GetConnection();
	}
	PostgresCatalog &catalog = attached_catalog.Get<PostgresCatalog>();
	auto &transaction = PostgresTransaction::Get(context, catalog);
	if (use_transaction) {
		return transaction.GetConnection(context);
	}
	return transaction.GetConnectionWithoutTransaction();
}

void PostgresGlobalState::SetConnectionSource(dbconnector::attached::AttachedCatalog attached_catalog,
                                              bool use_transaction, PostgresPoolConnection pinned_connection) {
	this->attached_catalog = std::move(attached_catalog);
	this->use_transaction = use_transaction;
	this->pinned_connection = std::move(pinned_connection);
}

static unique_ptr<FunctionData> PostgresBind(ClientContext &, TableFunctionBindInput &, vector<LogicalType> &,
                                             vector<Identifier> &) {
	throw InternalException("PostgresBind");
}

static bool ContainsCastToVarchar(const PostgresType &type) {
	if (type.info == PostgresTypeAnnotation::CAST_TO_VARCHAR) {
		return true;
	}
	for (auto &child : type.children) {
		if (ContainsCastToVarchar(child)) {
			return true;
		}
	}
	return false;
}

static bool RequiresTextProtocol(const PostgresBindData &bind_data, const vector<column_t> &column_ids) {
	for (auto column_id : column_ids) {
		if (column_id < bind_data.postgres_types.size() &&
		    bind_data.postgres_types[column_id].info == PostgresTypeAnnotation::TEXT_PROTOCOL_ONLY) {
			return true;
		}
	}
	return false;
}

static string WriteColumnNames(const PostgresBindData &bind_data, const PostgresLocalState &lstate,
                               bool &col_names_required) {
	string col_names;
	col_names_required = bind_data.names.size() != lstate.column_ids.size();
	for (idx_t i = 0; i < lstate.column_ids.size(); i++) {
		auto column_id = lstate.column_ids[i];
		if (column_id != i) {
			// the projection reorders the columns, the readers decode them in the projected order
			col_names_required = true;
		}
		if (!col_names.empty()) {
			col_names += ", ";
		}
		if (column_id == COLUMN_IDENTIFIER_ROW_ID) {
			if (bind_data.table_name.empty() || !bind_data.emit_ctid) {
				// count(*) over postgres_query
				col_names += "NULL";
			} else {
				col_names += "ctid";
			}
			col_names_required = true;
		} else if (column_id == POSTGRES_COLUMN_IDENTIFIER_TABLE_OID) {
			col_names += bind_data.table_name.empty() ? "NULL" : "tableoid::BIGINT";
			col_names_required = true;
		} else {
			col_names += PostgresUtils::WriteIdentifier(bind_data.names[column_id]);
			if (bind_data.postgres_types[column_id].info == PostgresTypeAnnotation::TEXT_PROTOCOL_ONLY &&
			    !lstate.use_text_protocol) {
				throw NotImplementedException("Error reading table \"%s\" - column \"%s\" can only be read using the "
				                              "text protocol, use pg_query_mode = 'PLAIN_QUERY_TEXT'",
				                              bind_data.table_name, bind_data.names[column_id]);
			}
			auto read_cast = PostgresColumnCheck::GetReadCast(bind_data, column_id);
			if (!read_cast.empty()) {
				col_names += read_cast;
				col_names_required = true;
			} else if (bind_data.types[column_id].id() != LogicalTypeId::LIST) {
				if (ContainsCastToVarchar(bind_data.postgres_types[column_id])) {
					throw NotImplementedException("Error reading table \"%s\" - cast to varchar not implemented for "
					                              "composite column \"%s\" (type %s)",
					                              bind_data.table_name, bind_data.names[column_id],
					                              bind_data.types[column_id].ToString());
				}
			}
		}
	}
	return col_names;
}

static void PostgresInitInternal(ClientContext &context, const PostgresBindData *bind_data_p,
                                 PostgresLocalState &lstate, idx_t task_min, idx_t task_max) {
	D_ASSERT(bind_data_p);
	D_ASSERT(task_min <= task_max);

	auto &bind_data = bind_data_p->Cast<PostgresBindData>();

	lstate.use_text_protocol = bind_data.use_text_protocol ||
	                           (bind_data.text_protocol_fallback && RequiresTextProtocol(bind_data, lstate.column_ids));
	bool col_names_required = false;
	string col_names = WriteColumnNames(bind_data, lstate, col_names_required);
	string filter_string = PostgresFilterPushdown::TransformFilters(lstate.column_ids, lstate.filters, bind_data);

	string filter;

	lstate.exec = false;
	lstate.done = false;
	if (bind_data.pages_approx > 0) {
		filter = StringUtil::Format("WHERE ctid BETWEEN '(%d,0)'::tid AND '(%d,0)'::tid", task_min, task_max);
	}
	if (!filter_string.empty()) {
		if (filter.empty()) {
			filter += "WHERE ";
		} else {
			filter += " AND ";
		}
		filter += filter_string;
	}

	string query;
	if (bind_data.table_name.empty()) {
		D_ASSERT(!bind_data.sql.empty());
		if (col_names_required) {
			query =
			    StringUtil::Format("SELECT %s FROM (%s) AS __unnamed_subquery %s", col_names, bind_data.sql, filter);
		} else if (!filter.empty()) {
			query = StringUtil::Format("%s %s", bind_data.sql, filter);
		} else {
			query = bind_data.sql;
		}
	} else {
		query = StringUtil::Format("SELECT %s FROM %s.%s %s", col_names,
		                           PostgresUtils::WriteIdentifier(bind_data.schema_name),
		                           PostgresUtils::WriteIdentifier(bind_data.table_name), filter);
	}
	if (!bind_data.limit_clause.empty()) {
		query += bind_data.limit_clause;
	}
	lstate.query = query;
	if (!(lstate.use_text_protocol || bind_data.query_mode == PostgresQueryMode::PLAIN_QUERY_BINARY)) {
		query = StringUtil::Format("COPY (%s) TO STDOUT (FORMAT \"binary\");", query);
	}
	lstate.sql = std::move(query);
}

static idx_t PostgresMaxThreads(ClientContext &context, const FunctionData *bind_data_p) {
	D_ASSERT(bind_data_p);
	auto &bind_data = bind_data_p->Cast<PostgresBindData>();
	if (bind_data.requires_materialization) {
		return 1;
	}
	return bind_data.max_threads;
}

static unique_ptr<LocalTableFunctionState> GetLocalState(ClientContext &context, TableFunctionInitInput &input,
                                                         PostgresGlobalState &gstate);

static void PostgresScanConnect(ClientContext &context, PostgresConnection &conn, const string &snapshot,
                                AccessMode access_mode, PostgresIsolationLevel isolation_level) {
	conn.Execute(context, PostgresTransaction::GetBeginTransactionQuery(isolation_level, access_mode));
	if (!snapshot.empty()) {
		D_ASSERT(isolation_level != PostgresIsolationLevel::READ_COMMITTED);
		conn.Query(context, StringUtil::Format("SET TRANSACTION SNAPSHOT '%s'", snapshot));
	}
	Value statement_timeout;
	if (context.TryGetCurrentSetting("pg_statement_timeout_millis", statement_timeout) && !statement_timeout.IsNull()) {
		conn.Execute(context, StringUtil::Format("SET statement_timeout=%u", UIntegerValue::Get(statement_timeout)));
	}
	Value idle_timeout;
	if (context.TryGetCurrentSetting("pg_idle_in_transaction_timeout_millis", idle_timeout) && !idle_timeout.IsNull()) {
		conn.Execute(context, StringUtil::Format("SET idle_in_transaction_session_timeout=%u",
		                                         UIntegerValue::Get(idle_timeout)));
	}
}

static void HandleCatalogCache(ClientContext &context, const PostgresBindData &bind_data) {
	if (!bind_data.clear_catalog_cache || bind_data.pinned_connection_id > 0) {
		return;
	}
	auto attached_catalog = PostgresCatalog::Lookup(context, bind_data.catalog_name);
	PostgresCatalog &catalog = attached_catalog.Get<PostgresCatalog>();
	catalog.ClearCache();
}

static unique_ptr<GlobalTableFunctionState> PostgresInitGlobalState(ClientContext &context,
                                                                    TableFunctionInitInput &input) {
	auto &bind_data = input.bind_data->Cast<PostgresBindData>();
	auto result = make_uniq<PostgresGlobalState>(PostgresMaxThreads(context, input.bind_data.get()));
	optional_ptr<PostgresCatalog> pg_catalog = nullptr;
	dbconnector::attached::AttachedCatalog attached_catalog;
	D_ASSERT(!bind_data.catalog_name.empty());
	attached_catalog = PostgresCatalog::Lookup(context, bind_data.catalog_name);
	pg_catalog = &attached_catalog.Get<PostgresCatalog>();

	PostgresPoolConnection pinned_connection;
	unique_lock<mutex> transaction_connection_lock;
	if (bind_data.pinned_connection_id > 0) {
		pinned_connection = pg_catalog->GetConnectionPool().UnpinConnection(bind_data.pinned_connection_id);
	} else {
		// the scans of a statement share the connection of the transaction, and DuckDB can initialize them in
		// parallel (e.g. the scans in different recursive CTEs) - a materializing scan reads its whole COPY here
		transaction_connection_lock = PostgresTransaction::Get(context, *pg_catalog).LockConnection();
	}
	result->SetConnectionSource(std::move(attached_catalog), bind_data.use_transaction, std::move(pinned_connection));
	PostgresConnection &con = result->GetConnection(context);

	// the statement prepared in bind is only offered to the reader that uses the global connection, close it if
	// there is no such reader. If it was prepared on another connection, that session is already gone.
	auto &prepared_statement = bind_data.prepared_statement;
	if (prepared_statement && !prepared_statement->IsDestroyed() &&
	    prepared_statement->GetPoolConnectionId() == result->GetConnectionId(context) &&
	    (bind_data.command_only || !bind_data.can_use_main_thread)) {
		prepared_statement->Destroy(con);
	}

	for (const string &query : bind_data.preliminary_queries) {
		con.Execute(context, query);
	}

	if (bind_data.command_only) {
		// A command (no result columns). Execute it here — at execution time, so EXPLAIN does not
		// fire it — and hand back a rowcount result through the materialized-collection
		// fast path (PostgresScan returns gstate.collection directly, and GetLocalState short-circuits
		// when a collection is present, so no postgres scan connection is opened).
		unique_ptr<PostgresResult> pg_res = con.Query(context, bind_data.sql, bind_data.params);
		HandleCatalogCache(context, bind_data);
		vector<LogicalType> rowcount_types {LogicalType::BIGINT};
		auto materialized = make_uniq<ColumnDataCollection>(Allocator::Get(context), rowcount_types);
		DataChunk rowcount_chunk;
		rowcount_chunk.Initialize(Allocator::Get(context), rowcount_types);
		rowcount_chunk.SetChildCardinality(1);
		int64_t *vec_data = FlatVector::GetDataMutable<int64_t>(rowcount_chunk.data[0]);
		vec_data[0] = pg_res->AffectedRows();
		ColumnDataAppendState append_state;
		materialized->InitializeAppend(append_state);
		materialized->Append(append_state, rowcount_chunk);
		result->collection = std::move(materialized);
		result->collection->InitializeScan(result->scan_state);
		return std::move(result);
	}

	if (bind_data.requires_materialization) {
		// if requires_materialization is enabled we scan and materialize the table in its entirety up-front
		vector<LogicalType> types;
		for (auto column_id : input.column_ids) {
			types.push_back(IsVirtualColumn(column_id) ? LogicalType::BIGINT : bind_data.types[column_id]);
		}
		// the collection is allocated by the buffer manager: it is subject to the memory limit and can be spilled
		// to disk
		auto materialized = make_uniq<ColumnDataCollection>(BufferManager::GetBufferManager(context), types);
		DataChunk scan_chunk;
		scan_chunk.Initialize(Allocator::Get(context), types);

		auto local_state = GetLocalState(context, input, *result);
		auto &lstate = local_state->Cast<PostgresLocalState>();
		ColumnDataAppendState append_state;
		materialized->InitializeAppend(append_state);
		while (true) {
			// the result is read in the initialization of the scan, the executor does not check for interrupts here
			context.InterruptCheck();
			scan_chunk.Reset();
			lstate.ScanChunk(context, bind_data, *result, scan_chunk);
			if (scan_chunk.size() == 0) {
				break;
			}
			materialized->Append(append_state, scan_chunk);
		}
		result->collection = std::move(materialized);
		result->collection->InitializeScan(result->scan_state);
	} else {
		// we create a transaction here, and get the snapshot id to enable transaction-safe parallelism
		PostgresGetSnapshot(context, bind_data, *result);
	}
	return std::move(result);
}

static bool PostgresParallelStateNext(ClientContext &context, const FunctionData *bind_data_p,
                                      PostgresLocalState &lstate, PostgresGlobalState &gstate) {
	D_ASSERT(bind_data_p);
	auto bind_data = (const PostgresBindData *)bind_data_p;

	lock_guard<mutex> parallel_lock(gstate.lock);
	lstate.batch_idx = gstate.batch_idx++;
	if (gstate.page_idx < bind_data->pages_approx) {
		auto page_max = gstate.page_idx + bind_data->pages_per_task;
		if (page_max >= bind_data->pages_approx || page_max > POSTGRES_TID_MAX) {
			// the relpages entry is not the real max, so make the last task bigger
			page_max = POSTGRES_TID_MAX;
		}

		PostgresInitInternal(context, bind_data, lstate, gstate.page_idx, page_max);
		gstate.page_idx = page_max;
		return true;
	}
	lstate.done = true;
	return false;
}

bool PostgresGlobalState::TryOpenNewConnection(ClientContext &context, PostgresLocalState &lstate,
                                               const PostgresBindData &bind_data) {
	optional_ptr<PostgresCatalog> pg_catalog = nullptr;
	dbconnector::attached::AttachedCatalog attached_catalog;
	D_ASSERT(!bind_data.catalog_name.empty());
	attached_catalog = PostgresCatalog::Lookup(context, bind_data.catalog_name);
	pg_catalog = &attached_catalog.Get<PostgresCatalog>();
	{
		lock_guard<mutex> parallel_lock(lock);
		if (!used_main_thread) {
			if (bind_data.can_use_main_thread) {
				lstate.global_connection = &GetConnection(context);
				lstate.global_connection_id = GetConnectionId(context);
			} else {
				// we cannot use the main thread but we haven't initiated ANY scan yet
				// we HAVE to open a new connection
				{
					auto oauth_token_holder = SetThreadLocalOAuthTokenFromSessionOption(context.GetContext());
					lstate.pool_connection = pg_catalog->GetConnectionPool().ForceAcquire();
				}
				// unlike the main-thread connection this one is not in a transaction yet, so we pin it to
				// the snapshot to prevent reads at its own instant
				PostgresScanConnect(context, lstate.GetConnection(), snapshot, pg_catalog->access_mode,
				                    pg_catalog->isolation_level);
			}
			used_main_thread = true;
			return true;
		}
	}

	{
		auto oauth_token_holder = SetThreadLocalOAuthTokenFromSessionOption(context.GetContext());
		if (!pg_catalog->GetConnectionPool().TryGetConnection(lstate.pool_connection)) {
			return false;
		}
	}
	PostgresScanConnect(context, lstate.GetConnection(), snapshot, pg_catalog->access_mode,
	                    pg_catalog->isolation_level);
	return true;
}

static unique_ptr<LocalTableFunctionState> GetLocalState(ClientContext &context, TableFunctionInitInput &input,
                                                         PostgresGlobalState &gstate) {
	auto &bind_data = (PostgresBindData &)*input.bind_data;

	auto local_state = make_uniq<PostgresLocalState>();
	if (gstate.collection) {
		return std::move(local_state);
	}
	local_state->column_ids = input.column_ids;

	local_state->filters = input.filters.get();
	if (!gstate.TryOpenNewConnection(context, *local_state, bind_data)) {
		// if the connection pool is exhausted we bail-out
		local_state->no_connection = true;
		return std::move(local_state);
	}
	if (bind_data.pages_approx == 0 || bind_data.requires_materialization) {
		PostgresInitInternal(context, &bind_data, *local_state, 0, POSTGRES_TID_MAX);
		lock_guard<mutex> parallel_lock(gstate.lock);
		gstate.page_idx = POSTGRES_TID_MAX;
	} else if (!PostgresParallelStateNext(context, input.bind_data.get(), *local_state, gstate)) {
		local_state->done = true;
	}
	return std::move(local_state);
}

PostgresGlobalState::~PostgresGlobalState() {
	if (pinned_connection) {
		try {
			// attached_catalog keeps the pool of the connection alive
			pinned_connection.PinBack();
		} catch (...) {
			// suppress
		}
	}
}

static unique_ptr<LocalTableFunctionState> PostgresInitLocalState(ExecutionContext &context,
                                                                  TableFunctionInitInput &input,
                                                                  GlobalTableFunctionState *global_state) {
	auto &gstate = global_state->Cast<PostgresGlobalState>();
	return GetLocalState(context.client, input, gstate);
}

PostgresConnection &PostgresLocalState::GetConnection() {
	if (global_connection) {
		return *global_connection;
	}
	if (pool_connection) {
		return pool_connection.GetConnection();
	}
	throw InternalException("PostgresLocalState::GetConnection - no connection available");
}

void PostgresLocalState::ScanChunk(ClientContext &context, const PostgresBindData &bind_data,
                                   PostgresGlobalState &gstate, DataChunk &output) {
	idx_t output_offset = 0;
	if (!reader) {
		bool copy = !use_text_protocol && bind_data.query_mode != PostgresQueryMode::PLAIN_QUERY_BINARY;
		if (copy && bind_data.check_column_types) {
			// the data has no types, the results of plain queries are checked when they are read. Every connection
			// of the scan runs its own transaction and has to do this once
			if (!bind_data.table_name.empty()) {
				PostgresColumnCheck::DescribeTable(context, GetConnection(), bind_data, column_ids);
			} else if (bind_data.bind_transaction != MetaTransaction::Get(context).global_transaction_id) {
				PostgresColumnCheck::DescribeQuery(context, GetConnection(), bind_data, column_ids, query);
			}
		}
		// the statement prepared in bind can only be reused on the connection it was prepared on
		optional_ptr<PostgresPreparedStatement> prepared_statement;
		if (global_connection && bind_data.prepared_statement &&
		    bind_data.prepared_statement->GetPoolConnectionId() == global_connection_id) {
			prepared_statement = bind_data.prepared_statement.get();
		}
		if (use_text_protocol) {
			reader = make_uniq<PostgresTextReader>(context, GetConnection(), column_ids, bind_data, prepared_statement);
		} else {
			reader =
			    make_uniq<PostgresBinaryReader>(context, GetConnection(), column_ids, bind_data, prepared_statement);
		}
	}
	while (true) {
		if (done && !PostgresParallelStateNext(context, &bind_data, *this, gstate)) {
			no_connection = true;
			return;
		}
		if (!exec) {
			try {
				reader->BeginCopy(context, sql);
			} catch (std::exception &ex) {
				PostgresColumnCheck::ThrowTypeError(bind_data.table_name, ex);
				throw;
			}
			exec = true;
			HandleCatalogCache(context, bind_data);
		}
		auto read_result = reader->Read(output);
		if (read_result == PostgresReadResult::FINISHED) {
			done = true;
			continue;
		}
		if (output.size() == STANDARD_VECTOR_SIZE) {
			return;
		}
	}
}

static void PostgresScan(ClientContext &context, TableFunctionInput &data, DataChunk &output) {
	auto &bind_data = data.bind_data->Cast<PostgresBindData>();
	auto &gstate = data.global_state->Cast<PostgresGlobalState>();

	if (gstate.collection) {
		bool scan_happened = gstate.collection->Scan(gstate.scan_state, output);
		if (!scan_happened) {
			output.SetChildCardinality(0);
		}
		return;
	}
	auto &local_state = data.local_state->Cast<PostgresLocalState>();
	if (local_state.no_connection) {
		// Release the PostgreSQL connection early so it is not held
		// idle during post-scan processing (joins, aggregations, etc.)
		local_state.reader.reset();
		local_state.global_connection = nullptr;
		local_state.pool_connection = PostgresPoolConnection();
		return;
	}
	local_state.ScanChunk(context, bind_data, gstate, output);
}

static OperatorPartitionData PostgresGetPartitionData(ClientContext &context, TableFunctionGetPartitionInput &input) {
	if (input.partition_info.RequiresPartitionColumns()) {
		throw InternalException("PostgresScan::GetPartitionData: partition columns not supported");
	}
	auto &bind_data = input.bind_data->Cast<PostgresBindData>();
	auto &local_state = input.local_state->Cast<PostgresLocalState>();
	return OperatorPartitionData(local_state.batch_idx);
}

static InsertionOrderPreservingMap<string> PostgresScanToString(TableFunctionToStringInput &input) {
	D_ASSERT(input.bind_data);
	InsertionOrderPreservingMap<string> result;
	auto &bind_data = input.bind_data->Cast<PostgresBindData>();
	result["Table"] = bind_data.table_name;
	return result;
}

unique_ptr<NodeStatistics> PostgresScanCardinality(ClientContext &context, const FunctionData *bind_data_p) {
	auto &bind_data = bind_data_p->Cast<PostgresBindData>();
	// see https://www.postgresql.org/docs/current/storage-page-layout.html
	// pages are 8KB
	// every page has ~24 bytes of overhead
	constexpr static idx_t PAGE_METADATA_SIZE = 23;
	constexpr static idx_t POSTGRES_PAGE_SIZE = 8192 - PAGE_METADATA_SIZE;
	// every row has ~23 bytes of overhead in the header
	constexpr static idx_t ROW_META_DATA_SIZE = 23;
	// for simplicity we assume every column is 8 bytes on average
	auto row_size = ROW_META_DATA_SIZE + bind_data.types.size() * 8;
	auto rows_per_page = MaxValue<idx_t>(1, POSTGRES_PAGE_SIZE / row_size);
	auto estimated_cardinality = bind_data.pages_approx * rows_per_page;
	return make_uniq<NodeStatistics>(estimated_cardinality);
}

double PostgresScanProgress(ClientContext &context, const FunctionData *bind_data_p,
                            const GlobalTableFunctionState *global_state) {
	auto &bind_data = bind_data_p->Cast<PostgresBindData>();
	auto &gstate = global_state->Cast<PostgresGlobalState>();

	lock_guard<mutex> parallel_lock(gstate.lock);
	double progress = 100 * double(gstate.page_idx) / double(bind_data.pages_approx);
	return MinValue<double>(100, progress);
}

static void PostgresScanSerialize(Serializer &serializer, const optional_ptr<const FunctionData> bind_data_p,
                                  const BoundTableFunction &function) {
	throw NotImplementedException("PostgresScanSerialize");
}

static unique_ptr<FunctionData> PostgresScanDeserialize(Deserializer &deserializer, BoundTableFunction &function) {
	throw NotImplementedException("PostgresScanDeserialize");
}

static optional_ptr<TableCatalogEntry> PostgresGetTableEntry(optional_ptr<const FunctionData> bind_data_p) {
	auto &bdata = bind_data_p->Cast<PostgresBindData>();
	shared_ptr<ClientContext> ctx = bdata.context_ptr.lock();
	if (!ctx) { // cannot fail in known scenarios
		return nullptr;
	}
	auto attached_table = PostgresTableEntry::Lookup(*ctx, bdata.qualified_table_name);
	return attached_table.Get<PostgresTableEntry>();
}

PostgresScanFunction::PostgresScanFunction()
    : TableFunction("postgres_scan",
                    FunctionSignature()
                        .AddPositionalOnly("dsn", LogicalType::VARCHAR)
                        .AddPositionalOnly("schema_name", LogicalType::VARCHAR)
                        .AddPositionalOnly("table_name", LogicalType::VARCHAR),
                    PostgresScan, PostgresBind, PostgresInitGlobalState, PostgresInitLocalState) {
	to_string = PostgresScanToString;
	serialize = PostgresScanSerialize;
	deserialize = PostgresScanDeserialize;
	get_partition_data = PostgresGetPartitionData;
	cardinality = PostgresScanCardinality;
	table_scan_progress = PostgresScanProgress;
	get_table_entry = PostgresGetTableEntry;
	projection_pushdown = true;
	global_initialization = TableFunctionInitialization::INITIALIZE_ON_SCHEDULE;
}

} // namespace duckdb
