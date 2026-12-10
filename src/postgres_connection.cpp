#include "postgres_connection.hpp"

#include "duckdb/storage/table_storage_info.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parser/column_list.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/helper.hpp"

#include "postgres_logging.hpp"
#include "postgres_prepared_statement.hpp"

namespace duckdb {

static bool debug_postgres_print_queries = false;

PostgresConnection::PostgresConnection(PGconn *connection_p) : connection(connection_p) {
}

PostgresConnection::~PostgresConnection() {
	Close();
}

PostgresConnection::PostgresConnection(PostgresConnection &&other) noexcept {
	lock_guard<mutex> guard(other.connection_lock);
	std::swap(connection, other.connection);
	std::swap(dsn, other.dsn);
	std::swap(active_stream, other.active_stream);
	std::swap(last_stream, other.last_stream);
}

PostgresConnection &PostgresConnection::operator=(PostgresConnection &&other) noexcept {
	if (this == &other) {
		return *this;
	}
	std::lock(connection_lock, other.connection_lock);
	lock_guard<mutex> guard(connection_lock, std::adopt_lock);
	lock_guard<mutex> other_guard(other.connection_lock, std::adopt_lock);
	std::swap(connection, other.connection);
	std::swap(dsn, other.dsn);
	std::swap(active_stream, other.active_stream);
	std::swap(last_stream, other.last_stream);
	return *this;
}

PostgresConnection PostgresConnection::Open(const string &dsn, const string &attach_path) {
	PostgresConnection result;
	result.connection = PostgresUtils::PGConnect(dsn, attach_path);
	result.dsn = dsn;
	return result;
}

static bool ResultHasError(PGresult *result) {
	if (!result) {
		return true;
	}
	switch (PQresultStatus(result)) {
	case PGRES_COMMAND_OK:
	case PGRES_TUPLES_OK:
		return false;
	default:
		return true;
	}
}

static int64_t CurrentTimeMillis() {
	return std::chrono::time_point_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now())
	    .time_since_epoch()
	    .count();
}

//! Reads and discards the results that were not read from the connection, like PQexec does before it sends a command
static void DiscardPendingResults(PGconn *conn) {
	while (true) {
		PGresult *res = PQgetResult(conn);
		if (!res) {
			return;
		}
		auto status = PQresultStatus(res);
		PQclear(res);
		switch (status) {
		case PGRES_COPY_OUT: {
			char *buffer = nullptr;
			int len;
			while ((len = PQgetCopyData(conn, &buffer, 0)) > 0) {
				PQfreemem(buffer);
			}
			if (len != -1) {
				return;
			}
			break;
		}
		case PGRES_COPY_IN:
			if (PQputCopyEnd(conn, "COPY terminated by a new command") < 0) {
				return;
			}
			break;
		case PGRES_COPY_BOTH:
			return;
		default:
			break;
		}
		if (PQstatus(conn) == CONNECTION_BAD) {
			return;
		}
	}
}

void PostgresConnection::DiscardActiveStreamInternal() {
	if (active_stream == 0) {
		return;
	}
	active_stream = 0;
	if (connection) {
		DiscardPendingResults(connection);
	}
}

void PostgresConnection::DiscardActiveStream() {
	lock_guard<mutex> guard(connection_lock);
	DiscardActiveStreamInternal();
}

unique_ptr<PostgresResultStream> PostgresConnection::BeginStream(int sent, string error_prefix) {
	PGconn *conn = GetConn();
	if (!sent) {
		throw Exception(PostgresUtils::GetErrorInfo(nullptr), ExceptionType::INVALID,
		                error_prefix + PostgresUtils::GetErrorMessage(nullptr, conn));
	}
	// without this mode libpq reads the whole result into its own memory before it returns the first row
	if (!PQsetChunkedRowsMode(conn, NumericCast<int>(STANDARD_VECTOR_SIZE))) {
		string error = PQerrorMessage(conn);
		DiscardPendingResults(conn);
		throw InternalException("Failed to read the Postgres query result in chunks: %s", error);
	}
	active_stream = ++last_stream;
	return make_uniq<PostgresResultStream>(*this, active_stream, std::move(error_prefix));
}

void PostgresConnection::ReadFirstChunk(optional_ptr<ClientContext> context, const string &query, int64_t start_time,
                                        PostgresResultStream &stream) {
	try {
		stream.first_chunk = stream.Fetch();
	} catch (...) {
		if (context) {
			DUCKDB_LOG(*context, PostgresQueryLogType, query, CurrentTimeMillis() - start_time);
		}
		throw;
	}
	if (context) {
		DUCKDB_LOG(*context, PostgresQueryLogType, query, CurrentTimeMillis() - start_time);
	}
}

unique_ptr<PostgresResultStream> PostgresConnection::QueryStream(optional_ptr<ClientContext> context,
                                                                 const string &query, const PostgresParameters &params,
                                                                 int format) {
	if (PostgresConnection::DebugPrintQueries()) {
		Printer::Print(query + "\n");
	}
	int64_t start_time = CurrentTimeMillis();

	unique_ptr<PostgresResultStream> stream;
	{
		lock_guard<mutex> guard(connection_lock);
		PGconn *conn = GetConn();
		// unlike PQexec, the functions that only send a command fail if the previous result was not read to the end
		active_stream = 0;
		DiscardPendingResults(conn);
		int sent;
		if (params.Empty() && format == 0) {
			sent = PQsendQuery(conn, query.c_str());
		} else {
			sent = PQsendQueryParams(conn, query.c_str(), params.Count(), params.Types(), params.Values(),
			                         params.Lengths(), params.Formats(), format);
		}
		stream = BeginStream(sent, "Failed to execute query: ");
	}
	ReadFirstChunk(context, query, start_time, *stream);
	return stream;
}

unique_ptr<PostgresResultStream> PostgresConnection::QueryStmtStream(optional_ptr<ClientContext> context,
                                                                     const PostgresPreparedStatement &stmt,
                                                                     const PostgresParameters &params, int format) {
	auto &query = stmt.GetQuery();
	if (PostgresConnection::DebugPrintQueries()) {
		Printer::Print(query + "\n");
	}
	int64_t start_time = CurrentTimeMillis();

	unique_ptr<PostgresResultStream> stream;
	{
		lock_guard<mutex> guard(connection_lock);
		PGconn *conn = GetConn();
		active_stream = 0;
		DiscardPendingResults(conn);
		int sent = PQsendQueryPrepared(conn, stmt.GetName().c_str(), params.Count(), params.Values(), params.Lengths(),
		                               params.Formats(), format);
		stream = BeginStream(sent, StringUtil::Format("Failed to execute prepared statement \"%s\": ", stmt.GetName()));
	}
	ReadFirstChunk(context, query, start_time, *stream);
	return stream;
}

PostgresResultStream::PostgresResultStream(PostgresConnection &con_p, idx_t id_p, string error_prefix_p)
    : con(con_p), id(id_p), error_prefix(std::move(error_prefix_p)) {
}

PostgresResultStream::~PostgresResultStream() {
	if (finished) {
		return;
	}
	try {
		lock_guard<mutex> guard(con.connection_lock);
		if (con.active_stream == id) {
			con.DiscardActiveStreamInternal();
		}
	} catch (...) {
		// suppress
	}
}

unique_ptr<PostgresResult> PostgresResultStream::Next() {
	if (first_chunk) {
		return std::move(first_chunk);
	}
	if (finished) {
		return nullptr;
	}
	return Fetch();
}

unique_ptr<PostgresResult> PostgresResultStream::Fetch() {
	lock_guard<mutex> guard(con.connection_lock);
	if (con.active_stream != id) {
		// the remaining rows were discarded, the result must not be reported as complete
		finished = true;
		throw IOException("Postgres query result was not read to the end: another command was run on the same "
		                  "connection while the result was being read");
	}
	PGconn *conn = con.GetConn();
	while (true) {
		PGresult *res = PQgetResult(conn);
		if (!res) {
			finished = true;
			con.active_stream = 0;
			return nullptr;
		}
		auto result = make_uniq<PostgresResult>(res);
		switch (PQresultStatus(res)) {
		case PGRES_TUPLES_CHUNK:
		case PGRES_TUPLES_OK:
			// the rows are followed by an empty PGRES_TUPLES_OK result, that is followed by NULL
			if (result->Count() > 0) {
				return result;
			}
			break;
		case PGRES_COMMAND_OK:
			break;
		default: {
			string message = error_prefix + PostgresUtils::GetErrorMessage(res, conn);
			auto error_info = PostgresUtils::GetErrorInfo(res);
			result.reset();
			finished = true;
			con.DiscardActiveStreamInternal();
			throw Exception(error_info, ExceptionType::INVALID, message);
		}
		}
	}
}

PGresult *PostgresConnection::PQExecute(optional_ptr<ClientContext> context, const string &query,
                                        const PostgresParameters &params, int format) {
	if (PostgresConnection::DebugPrintQueries()) {
		Printer::Print(query + "\n");
	}
	DiscardActiveStreamInternal();
	int64_t start_time = std::chrono::time_point_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now())
	                         .time_since_epoch()
	                         .count();

	PGconn *conn = GetConn();
	PGresult *res = nullptr;

	if (params.Empty() && format == 0) {
		res = PQexec(GetConn(), query.c_str());
	} else {
		// Unlike PQexec, PQexecParams allows at most one SQL command in the given string.
		res = PQexecParams(conn, query.c_str(), params.Count(), params.Types(), params.Values(), params.Lengths(),
		                   params.Formats(), format);
	}

	int64_t end_time = std::chrono::time_point_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now())
	                       .time_since_epoch()
	                       .count();
	if (context) {
		DUCKDB_LOG(*context, PostgresQueryLogType, query, end_time - start_time);
	}
	return res;
}

unique_ptr<PostgresResult> PostgresConnection::TryQuery(optional_ptr<ClientContext> context, const string &query,
                                                        optional_ptr<string> error_message,
                                                        const PostgresParameters &params, int format,
                                                        optional_ptr<unordered_map<string, string>> error_info) {
	lock_guard<mutex> guard(connection_lock);
	auto result = PQExecute(context, query.c_str(), params, format);

	if (ResultHasError(result)) {
		if (error_message) {
			auto error = PostgresUtils::GetErrorMessage(result, GetConn());
			// the query is not part of the message - it can contain the values of filters and parameters,
			// pg_debug_show_queries shows it
			*error_message = "Failed to execute query: " + string(error);
		}
		if (error_info) {
			*error_info = PostgresUtils::GetErrorInfo(result);
		}
		PQclear(result);
		return nullptr;
	}
	return make_uniq<PostgresResult>(result);
}

unique_ptr<PostgresResult> PostgresConnection::Query(optional_ptr<ClientContext> context, const string &query,
                                                     const PostgresParameters &params, int format) {
	string error_msg;
	unordered_map<string, string> error_info;
	auto result = TryQuery(context, query, &error_msg, params, format, &error_info);
	if (!result) {
		throw Exception(error_info, ExceptionType::INVALID, error_msg);
	}
	return result;
}

unique_ptr<PostgresResult> PostgresConnection::QueryStmt(optional_ptr<ClientContext> context,
                                                         const PostgresPreparedStatement &stmt,
                                                         const PostgresParameters &params, int format) {
	auto &query = stmt.GetQuery();
	if (PostgresConnection::DebugPrintQueries()) {
		Printer::Print(query + "\n");
	}
	int64_t start_time = std::chrono::time_point_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now())
	                         .time_since_epoch()
	                         .count();

	lock_guard<mutex> guard(connection_lock);
	DiscardActiveStreamInternal();
	PGconn *conn = GetConn();
	PGresult *result = PQexecPrepared(conn, stmt.GetName().c_str(), params.Count(), params.Values(), params.Lengths(),
	                                  params.Formats(), format);

	int64_t end_time = std::chrono::time_point_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now())
	                       .time_since_epoch()
	                       .count();
	if (context) {
		DUCKDB_LOG(*context, PostgresQueryLogType, query, end_time - start_time);
	}

	if (ResultHasError(result)) {
		auto error = PostgresUtils::GetErrorMessage(result, conn);
		auto error_message =
		    StringUtil::Format("Failed to execute prepared statement \"%s\": %s", stmt.GetName(), string(error));
		auto error_info = PostgresUtils::GetErrorInfo(result);
		PQclear(result);
		throw Exception(error_info, ExceptionType::INVALID, error_message);
	}
	return make_uniq<PostgresResult>(result);
}

void PostgresConnection::Execute(optional_ptr<ClientContext> context, const string &query,
                                 const PostgresParameters &params, int format) {
	Query(context, query, params, format);
}

vector<unique_ptr<PostgresResult>> PostgresConnection::ExecuteQueries(ClientContext &context, const string &queries) {
	if (PostgresConnection::DebugPrintQueries()) {
		Printer::Print(queries + "\n");
	}
	int64_t start_time = std::chrono::time_point_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now())
	                         .time_since_epoch()
	                         .count();
	lock_guard<mutex> guard(connection_lock);
	DiscardActiveStreamInternal();
	auto res = PQsendQuery(GetConn(), queries.c_str());
	if (res == 0) {
		throw std::runtime_error("Failed to execute query: " + string(PQerrorMessage(GetConn())));
	}
	vector<unique_ptr<PostgresResult>> results;
	string error_message;
	unordered_map<string, string> error_info;
	while (true) {
		auto res = PQgetResult(GetConn());
		if (!res) {
			break;
		}
		auto result = make_uniq<PostgresResult>(res);
		if (ResultHasError(res)) {
			if (error_message.empty()) {
				error_message = "Failed to execute query: " + PostgresUtils::GetErrorMessage(res, GetConn());
				error_info = PostgresUtils::GetErrorInfo(res);
			}
			continue;
		}
		if (PQresultStatus(res) != PGRES_TUPLES_OK) {
			continue;
		}
		results.push_back(std::move(result));
	}
	if (!error_message.empty()) {
		throw Exception(error_info, ExceptionType::INVALID, error_message);
	}
	int64_t end_time = std::chrono::time_point_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now())
	                       .time_since_epoch()
	                       .count();
	DUCKDB_LOG(context, PostgresQueryLogType, queries, end_time - start_time);
	return results;
}

PostgresVersion PostgresConnection::GetPostgresVersion(ClientContext &context) {
	auto result = TryQuery(context, "SELECT version(), (SELECT COUNT(*) FROM pg_settings WHERE name LIKE 'rds%')");
	if (!result) {
		PostgresVersion version;
		version.type_v = PostgresInstanceType::UNKNOWN;
		return version;
	}
	auto pg_version_string = result->GetString(0, 0);
	auto version = PostgresUtils::ExtractPostgresVersion(pg_version_string);
	if (result->GetInt64(0, 1) > 0) {
		version.type_v = PostgresInstanceType::AURORA;
	}
	if (StringUtil::Contains(pg_version_string, "Redshift")) {
		version.type_v = PostgresInstanceType::REDSHIFT;
	}
	return version;
}

bool PostgresConnection::IsOpen() {
	return connection != nullptr;
}

void PostgresConnection::Close() {
	lock_guard<mutex> guard(connection_lock);
	if (!connection) {
		return;
	}
	PQfinish(connection);
	connection = nullptr;
	active_stream = 0;
}

bool PostgresConnection::PingServer(const std::string &health_check_query) {
	lock_guard<mutex> guard(connection_lock);
	return PingServerInternal(health_check_query);
}

bool PostgresConnection::PingServerInternal(const std::string &health_check_query) {
	if (!IsOpen()) {
		return false;
	}
	DiscardActiveStreamInternal();
	PGconn *conn = GetConn();
	if (PQstatus(conn) != CONNECTION_OK) {
		return false;
	}
	if (health_check_query.empty()) {
		return true;
	}
	PGresult *res = PQexec(conn, health_check_query.c_str());
	PostgresResult res_holder(res);
	return PQresultStatus(res) == PGRES_TUPLES_OK;
}

bool PostgresConnection::IsAliveNoRoundTrip() {
	lock_guard<mutex> guard(connection_lock);
	if (!IsOpen()) {
		return false;
	}
	PGconn *conn = GetConn();
	if (PQstatus(conn) != CONNECTION_OK) {
		return false;
	}
	// PQconsumeInput does not block, it fails (and sets CONNECTION_BAD) when it reads EOF from the server. Before
	// closing the connection the server sends an error message (for example, on pg_terminate_backend), the call that
	// reads it succeeds and only the next one reads the EOF, so it is called a few times. On the idle connection that
	// is alive every call is a single non-blocking read that returns no data
	for (idx_t i = 0; i < 3; i++) {
		if (!PQconsumeInput(conn)) {
			return false;
		}
	}
	return PQstatus(conn) == CONNECTION_OK;
}

void PostgresConnection::Reset(const std::string &health_check_query) {
	lock_guard<mutex> guard(connection_lock);
	if (!IsOpen()) {
		throw InternalException("Cannot reset a connection that is not open");
	}
	DiscardActiveStreamInternal();
	PGconn *conn = GetConn();
	auto tx_status = PQtransactionStatus(conn);
	if (tx_status == PQTRANS_INTRANS || tx_status == PQTRANS_INERROR) {
		PGresult *res = PQexec(conn, "ROLLBACK");
		PostgresResult res_holder(res);
	}
	{
		PGresult *res = PQexec(conn, "DISCARD ALL");
		PostgresResult res_holder(res);
		if (PQresultStatus(res) == PGRES_COMMAND_OK) {
			return;
		}
	}
	PQreset(conn);
	if (!PingServerInternal(health_check_query)) {
		throw InternalException("Connection reset failure");
	}
}

vector<IndexInfo> PostgresConnection::GetIndexInfo(const string &table_name) {
	return vector<IndexInfo>();
}

void PostgresConnection::DebugSetPrintQueries(bool print) {
	debug_postgres_print_queries = print;
}

bool PostgresConnection::DebugPrintQueries() {
	return debug_postgres_print_queries;
}

} // namespace duckdb
