#include "postgres_connection.hpp"

#include "duckdb/storage/table_storage_info.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parser/column_list.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/common/types/uuid.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/helper.hpp"

#include <openssl/ssl.h>

#include "postgres_logging.hpp"
#include "postgres_prepared_statement.hpp"

namespace duckdb {

static bool debug_postgres_print_queries = false;

//! How long a wait for the server lasts before the interrupt of the query is checked again
static constexpr pg_usec_time_t WAIT_INTERVAL_MICROS = 100 * 1000;
//! How long it can take to send a cancel request and to get the response of the server to it before the connection
//! is closed
static constexpr pg_usec_time_t CANCEL_TIMEOUT_MICROS = 5 * 1000 * 1000;
//! How many rows of COPY data are discarded between the checks of the interrupt of the query
static constexpr idx_t DISCARD_CHECK_INTERVAL_ROWS = 1024;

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
	std::swap(stream_cancelled, other.stream_cancelled);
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
	std::swap(stream_cancelled, other.stream_cancelled);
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

//! Logs the query with the time it took since start_time, also when it has failed or was interrupted
static void LogQuery(optional_ptr<ClientContext> context, const string &query, int64_t start_time) {
	if (context) {
		DUCKDB_LOG(*context, PostgresQueryLogType, query, CurrentTimeMillis() - start_time);
	}
}

//===--------------------------------------------------------------------===//
// Waiting for the server, interrupts
//===--------------------------------------------------------------------===//
//! Whether the query of the client context is interrupted or has run out of time
static bool IsInterrupted(optional_ptr<ClientContext> context) {
	if (!context) {
		return false;
	}
	try {
		context->BlockingInterruptCheck();
	} catch (...) {
		return true;
	}
	return false;
}

//! Whether the TLS layer holds data that was read from the socket and was not passed to libpq yet. Only libpq 19+
//! takes all of it when it reads the input, with the older versions a wait for the socket can miss the data that
//! was already received
static bool TransportHasPendingData(PGconn *conn) {
	auto ssl = static_cast<SSL *>(PQsslStruct(conn, "OpenSSL"));
	return ssl && SSL_pending(ssl) > 0;
}

enum class CancelRequestResult { SENT, FAILED, TIMED_OUT };

//! Sends the cancel request over a separate connection (encrypted when the connection of the command is) without
//! blocking in libpq: a server or a network that does not respond must not hold the interrupted query for longer
//! than the deadline
static CancelRequestResult SendCancelRequestNonBlocking(PGconn *conn, pg_usec_time_t deadline) {
	PGcancelConn *cancel_conn = PQcancelCreate(conn);
	if (!cancel_conn) {
		return CancelRequestResult::FAILED;
	}
	auto result = CancelRequestResult::FAILED;
	if (PQcancelStart(cancel_conn)) {
		// the first wait is for the socket to become writable, see the description of PQcancelPoll
		auto polling_status = PGRES_POLLING_WRITING;
		while (true) {
			auto now = PQgetCurrentTimeUSec();
			if (now > deadline) {
				result = CancelRequestResult::TIMED_OUT;
				break;
			}
			// the socket can change between the calls of PQcancelPoll
			PQsocketPoll(PQcancelSocket(cancel_conn), polling_status == PGRES_POLLING_READING,
			             polling_status == PGRES_POLLING_WRITING, MinValue(deadline, now + WAIT_INTERVAL_MICROS));
			polling_status = PQcancelPoll(cancel_conn);
			if (polling_status == PGRES_POLLING_OK) {
				// the server has processed the request and has closed the connection
				result = CancelRequestResult::SENT;
				break;
			}
			if (polling_status == PGRES_POLLING_FAILED) {
				break;
			}
		}
	}
	PQcancelFinish(cancel_conn);
	return result;
}

//! Sends the request to cancel the command that runs on the connection. The command (if it is still running) then
//! fails with the "canceling statement due to user request" error.
//!
//! The request is not tied to a command: the server cancels whatever the connection runs when the request arrives.
//! This function returns after the server has processed the request, and the results of the command are read to
//! the end before the connection runs the next one, so on a direct connection a late request finds the connection
//! idle and is ignored. A pooler forwards the request on its own schedule, there a late request can in theory
//! cancel the next command of the connection
static bool SendCancelRequest(PGconn *conn, pg_usec_time_t deadline) {
	switch (SendCancelRequestNonBlocking(conn, deadline)) {
	case CancelRequestResult::SENT:
		return true;
	case CancelRequestResult::TIMED_OUT:
		// the server does not respond, do not wait for it again
		return false;
	default:
		break;
	}
	// the request without the encryption, for the servers and the poolers that only accept that one. libpq can
	// only send it with a blocking call, it is used when the request above was rejected - so something does respond
	PGcancel *cancel = PQgetCancel(conn);
	if (!cancel) {
		return false;
	}
	char error_buffer[256];
	bool sent = PQcancel(cancel, error_buffer, sizeof(error_buffer));
	PQfreeCancel(cancel);
	return sent;
}

void PostgresConnection::CloseInternal() {
	if (!connection) {
		return;
	}
	PQfinish(connection);
	connection = nullptr;
	active_stream = 0;
	stream_cancelled = false;
}

void PostgresConnection::ThrowInterrupted(optional_ptr<ClientContext> context) {
	if (context) {
		// throws the error of the interrupt or of the timeout
		context->BlockingInterruptCheck();
	}
	throw InterruptException();
}

bool PostgresConnection::HasActiveCommand() {
	return connection && PQtransactionStatus(connection) == PQTRANS_ACTIVE;
}

bool PostgresConnection::RequestCancel(WaitState &state) {
	state.cancelled = true;
	// the same deadline covers the request and the wait for the results of the cancelled command
	state.cancel_deadline = PQgetCurrentTimeUSec() + CANCEL_TIMEOUT_MICROS;
	if (!SendCancelRequest(connection, state.cancel_deadline)) {
		// the command cannot be stopped and its results can take any time to arrive
		CloseInternal();
		return false;
	}
	return true;
}

bool PostgresConnection::CheckWait(WaitState &state) {
	if (!state.cancelled) {
		if (IsInterrupted(state.context)) {
			return RequestCancel(state);
		}
		return true;
	}
	if (PQgetCurrentTimeUSec() > state.cancel_deadline) {
		// the server did not respond to the cancel request
		CloseInternal();
		return false;
	}
	return true;
}

bool PostgresConnection::WaitStep(WaitState &state, bool for_write) {
	if (!CheckWait(state)) {
		return false;
	}
	PGconn *conn = connection;
	if (for_write || !TransportHasPendingData(conn)) {
		// the errors are ignored here: a broken connection is reported by the libpq call that follows the wait
		PQsocketPoll(PQsocket(conn), 1, for_write ? 1 : 0, PQgetCurrentTimeUSec() + WAIT_INTERVAL_MICROS);
	}
	PQconsumeInput(conn);
	return true;
}

bool PostgresConnection::WaitForResult(WaitState &state) {
	// PQisBusy returns false when the connection is broken, PQgetResult returns the error then
	while (connection && PQisBusy(connection)) {
		if (!WaitStep(state)) {
			return false;
		}
	}
	return connection != nullptr;
}

PGresult *PostgresConnection::GetResult(optional_ptr<ClientContext> context) {
	WaitState state(context);
	bool is_open = WaitForResult(state);
	if (state.cancelled) {
		if (is_open) {
			DiscardResults(state);
		}
		ThrowInterrupted(context);
	}
	return PQgetResult(GetConn());
}

PGresult *PostgresConnection::GetLastResult(optional_ptr<ClientContext> context) {
	PGresult *last_result = nullptr;
	try {
		while (true) {
			PGresult *result = GetResult(context);
			if (!result) {
				break;
			}
			// the errors of the command accumulate in the connection, the last result has all of them
			PQclear(last_result);
			last_result = result;
			auto status = PQresultStatus(last_result);
			if (status == PGRES_COPY_IN || status == PGRES_COPY_OUT || status == PGRES_COPY_BOTH) {
				break;
			}
			if (PQstatus(GetConn()) == CONNECTION_BAD) {
				break;
			}
		}
	} catch (...) {
		PQclear(last_result);
		throw;
	}
	return last_result;
}

void PostgresConnection::DiscardResults(WaitState &state) {
	active_stream = 0;
	while (connection) {
		PGconn *conn = connection;
		// a server that sends the results faster than they are discarded never makes this function wait
		if (!CheckWait(state) || !WaitForResult(state)) {
			return;
		}
		PGresult *result = PQgetResult(conn);
		if (!result) {
			break;
		}
		auto status = PQresultStatus(result);
		PQclear(result);
		switch (status) {
		case PGRES_COPY_OUT: {
			idx_t rows = 0;
			while (true) {
				char *buffer = nullptr;
				int len = PQgetCopyData(conn, &buffer, 1);
				if (len > 0) {
					PQfreemem(buffer);
					if (++rows % DISCARD_CHECK_INTERVAL_ROWS == 0 && !CheckWait(state)) {
						return;
					}
					continue;
				}
				if (len == -1) {
					// end of the data, the result of the COPY follows
					break;
				}
				if (len < 0 || PQstatus(conn) != CONNECTION_OK) {
					CloseInternal();
					return;
				}
				if (!WaitStep(state)) {
					return;
				}
			}
			break;
		}
		case PGRES_COPY_IN: {
			// 0 is returned when the end of the data cannot be queued (in the nonblocking mode only): the next
			// PQgetResult returns PGRES_COPY_IN again then and this is retried
			if (PQputCopyEnd(conn, "COPY terminated") < 0) {
				CloseInternal();
				return;
			}
			int flushed;
			while ((flushed = PQflush(conn)) > 0) {
				if (!WaitStep(state, true)) {
					return;
				}
			}
			if (flushed < 0) {
				CloseInternal();
				return;
			}
			break;
		}
		case PGRES_COPY_BOTH:
			CloseInternal();
			return;
		default:
			break;
		}
		if (PQstatus(conn) == CONNECTION_BAD) {
			break;
		}
	}
	if (connection && PQisnonblocking(connection) && PQsetnonblocking(connection, 0) != 0) {
		CloseInternal();
	}
}

void PostgresConnection::PrepareForCommand(optional_ptr<ClientContext> context) {
	// the reader of the stream (if there is one) fails when it reads from it again
	active_stream = 0;
	PGconn *conn = GetConn();
	if (HasActiveCommand()) {
		// unlike PQexec, the functions that only send a command fail if the previous results were not read to the
		// end. The command that returns them is not cancelled: that would fail the transaction it runs in
		WaitState state(context);
		DiscardResults(state);
		if (state.cancelled) {
			ThrowInterrupted(context);
		}
		conn = GetConn();
	}
	if (PQisnonblocking(conn)) {
		PQsetnonblocking(conn, 0);
	}
	if (PQtransactionStatus(conn) == PQTRANS_IDLE) {
		// the connection is not in a transaction (a pinned connection, for example): there is no transaction that
		// the cancelled command has failed
		stream_cancelled = false;
	}
}

void PostgresConnection::DiscardActiveCommand() {
	lock_guard<mutex> guard(connection_lock);
	active_stream = 0;
	if (HasActiveCommand()) {
		WaitState state(nullptr);
		DiscardResults(state);
	}
}

void PostgresConnection::CancelActiveCommand() {
	lock_guard<mutex> guard(connection_lock);
	active_stream = 0;
	if (HasActiveCommand()) {
		WaitState state(nullptr);
		if (RequestCancel(state)) {
			DiscardResults(state);
		}
	}
}

void PostgresConnection::AbortStream(optional_ptr<ClientContext> context, idx_t stream_id) {
	try {
		lock_guard<mutex> guard(connection_lock);
		if (!connection || active_stream != stream_id) {
			return;
		}
		WaitState state(context);
		DiscardResults(state);
		if (state.cancelled) {
			// no error is thrown here, the transaction of the command cannot be committed anymore
			stream_cancelled = true;
		}
	} catch (...) {
		// suppress
	}
}

bool PostgresConnection::ResetStreamCancelled() {
	lock_guard<mutex> guard(connection_lock);
	bool result = stream_cancelled;
	stream_cancelled = false;
	return result;
}

//===--------------------------------------------------------------------===//
// Result streams
//===--------------------------------------------------------------------===//
unique_ptr<PostgresResultStream> PostgresConnection::BeginStream(optional_ptr<ClientContext> context, int sent,
                                                                 string error_prefix) {
	PGconn *conn = GetConn();
	if (!sent) {
		throw Exception(PostgresUtils::GetErrorInfo(nullptr), ExceptionType::INVALID,
		                error_prefix + PostgresUtils::GetErrorMessage(nullptr, conn));
	}
	// without this mode libpq reads the whole result into its own memory before it returns the first row
	if (!PQsetChunkedRowsMode(conn, NumericCast<int>(STANDARD_VECTOR_SIZE))) {
		string error = PQerrorMessage(conn);
		WaitState state(nullptr);
		DiscardResults(state);
		throw InternalException("Failed to read the Postgres query result in chunks: %s", error);
	}
	active_stream = ++last_stream;
	return make_uniq<PostgresResultStream>(*this, context, active_stream, std::move(error_prefix));
}

void PostgresConnection::ReadFirstChunk(optional_ptr<ClientContext> context, const string &query, int64_t start_time,
                                        PostgresResultStream &stream) {
	try {
		stream.first_chunk = stream.Fetch();
	} catch (...) {
		LogQuery(context, query, start_time);
		throw;
	}
	LogQuery(context, query, start_time);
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
		PrepareForCommand(context);
		PGconn *conn = GetConn();
		int sent;
		if (params.Empty() && format == 0) {
			sent = PQsendQuery(conn, query.c_str());
		} else {
			sent = PQsendQueryParams(conn, query.c_str(), params.Count(), params.Types(), params.Values(),
			                         params.Lengths(), params.Formats(), format);
		}
		stream = BeginStream(context, sent, "Failed to execute query: ");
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
		PrepareForCommand(context);
		PGconn *conn = GetConn();
		int sent = PQsendQueryPrepared(conn, stmt.GetName().c_str(), params.Count(), params.Values(), params.Lengths(),
		                               params.Formats(), format);
		stream = BeginStream(context, sent,
		                     StringUtil::Format("Failed to execute prepared statement \"%s\": ", stmt.GetName()));
	}
	ReadFirstChunk(context, query, start_time, *stream);
	return stream;
}

PostgresResultStream::PostgresResultStream(PostgresConnection &con_p, optional_ptr<ClientContext> context_p, idx_t id_p,
                                           string error_prefix_p)
    : con(con_p), context(context_p), id(id_p), error_prefix(std::move(error_prefix_p)) {
}

PostgresResultStream::~PostgresResultStream() {
	if (finished) {
		return;
	}
	con.AbortStream(context, id);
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
	while (true) {
		PGresult *res;
		try {
			res = con.GetResult(context);
		} catch (...) {
			finished = true;
			throw;
		}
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
			string message = error_prefix + PostgresUtils::GetErrorMessage(res, con.GetConn());
			auto error_info = PostgresUtils::GetErrorInfo(res);
			result.reset();
			finished = true;
			PostgresConnection::WaitState state(context);
			con.DiscardResults(state);
			throw Exception(error_info, ExceptionType::INVALID, message);
		}
		}
	}
}

//===--------------------------------------------------------------------===//
// Commands
//===--------------------------------------------------------------------===//
PGresult *PostgresConnection::PQExecute(optional_ptr<ClientContext> context, const string &query,
                                        const PostgresParameters &params, int format, bool interruptible) {
	if (PostgresConnection::DebugPrintQueries()) {
		Printer::Print(query + "\n");
	}
	// the context is also used to log the query
	optional_ptr<ClientContext> wait_context = interruptible ? context : nullptr;
	PrepareForCommand(wait_context);
	int64_t start_time = CurrentTimeMillis();

	PGconn *conn = GetConn();
	int sent;
	if (params.Empty() && format == 0) {
		sent = PQsendQuery(conn, query.c_str());
	} else {
		// Unlike PQsendQuery, PQsendQueryParams allows at most one SQL command in the given string.
		sent = PQsendQueryParams(conn, query.c_str(), params.Count(), params.Types(), params.Values(), params.Lengths(),
		                         params.Formats(), format);
	}
	// the error of a command that was not sent is the error of the connection
	PGresult *res;
	try {
		res = sent ? GetLastResult(wait_context) : nullptr;
	} catch (...) {
		LogQuery(context, query, start_time);
		throw;
	}
	LogQuery(context, query, start_time);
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

unique_ptr<PostgresResult> PostgresConnection::QueryNoInterrupt(optional_ptr<ClientContext> context,
                                                                const string &query) {
	lock_guard<mutex> guard(connection_lock);
	PGresult *result = PQExecute(context, query, PostgresParameters(), 0, false);
	if (ResultHasError(result)) {
		string error_message = "Failed to execute query: " + PostgresUtils::GetErrorMessage(result, GetConn());
		auto error_info = PostgresUtils::GetErrorInfo(result);
		PQclear(result);
		throw Exception(error_info, ExceptionType::INVALID, error_message);
	}
	return make_uniq<PostgresResult>(result);
}

unique_ptr<PostgresResult> PostgresConnection::QueryStmt(optional_ptr<ClientContext> context,
                                                         const PostgresPreparedStatement &stmt,
                                                         const PostgresParameters &params, int format) {
	auto &query = stmt.GetQuery();
	if (PostgresConnection::DebugPrintQueries()) {
		Printer::Print(query + "\n");
	}
	int64_t start_time = CurrentTimeMillis();

	lock_guard<mutex> guard(connection_lock);
	PrepareForCommand(context);
	PGconn *conn = GetConn();
	int sent = PQsendQueryPrepared(conn, stmt.GetName().c_str(), params.Count(), params.Values(), params.Lengths(),
	                               params.Formats(), format);
	PGresult *result;
	try {
		result = sent ? GetLastResult(context) : nullptr;
	} catch (...) {
		LogQuery(context, query, start_time);
		throw;
	}
	LogQuery(context, query, start_time);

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
	int64_t start_time = CurrentTimeMillis();
	lock_guard<mutex> guard(connection_lock);
	PrepareForCommand(context);
	auto res = PQsendQuery(GetConn(), queries.c_str());
	if (res == 0) {
		throw std::runtime_error("Failed to execute query: " + string(PQerrorMessage(GetConn())));
	}
	vector<unique_ptr<PostgresResult>> results;
	string error_message;
	unordered_map<string, string> error_info;
	while (true) {
		PGresult *res;
		try {
			res = GetResult(context);
		} catch (...) {
			LogQuery(context, queries, start_time);
			throw;
		}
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
	LogQuery(context, queries, start_time);
	return results;
}

//===--------------------------------------------------------------------===//
// Prepared statements
//===--------------------------------------------------------------------===//
PGresult *PostgresConnection::Prepare(ClientContext &context, const string &stmt_name, const string &sql) {
	lock_guard<mutex> guard(connection_lock);
	PrepareForCommand(context);
	if (!PQsendPrepare(GetConn(), stmt_name.c_str(), sql.c_str(), 0, nullptr)) {
		return nullptr;
	}
	try {
		return GetLastResult(context);
	} catch (...) {
		// the query was interrupted. If the server has prepared the statement before the cancel request arrived,
		// the statement exists and nothing is going to close it: its result was discarded. Closing a statement
		// that does not exist is not an error
		if (connection && !stmt_name.empty()) {
			PostgresResult close_result(PQclosePrepared(connection, stmt_name.c_str()));
		}
		throw;
	}
}

PGresult *PostgresConnection::DescribePrepared(ClientContext &context, const string &stmt_name) {
	lock_guard<mutex> guard(connection_lock);
	PrepareForCommand(context);
	if (!PQsendDescribePrepared(GetConn(), stmt_name.c_str())) {
		return nullptr;
	}
	return GetLastResult(context);
}

void PostgresConnection::PrepareAndDescribe(ClientContext &context, vector<PostgresDescribeCommand> &commands) {
	if (PostgresConnection::DebugPrintQueries()) {
		for (auto &command : commands) {
			Printer::Print("PREPARE " + (command.name.empty() ? "<unnamed>" : command.name) + ": " + command.sql +
			               "\n");
		}
	}
	if (PipelinePrepareAndDescribe(context, commands)) {
		return;
	}
	for (auto &command : commands) {
		command.prepare_result = make_uniq<PostgresResult>(Prepare(context, command.name, command.sql));
		if (PQresultStatus(command.prepare_result->res) != PGRES_COMMAND_OK) {
			return;
		}
		command.describe_result = make_uniq<PostgresResult>(DescribePrepared(context, command.name));
	}
}

bool PostgresConnection::PipelinePrepareAndDescribe(ClientContext &context, vector<PostgresDescribeCommand> &commands) {
	lock_guard<mutex> guard(connection_lock);
	PrepareForCommand(context);
	PGconn *conn = GetConn();
	if (!PQenterPipelineMode(conn)) {
		return false;
	}

	for (auto &command : commands) {
		if (!PQsendPrepare(conn, command.name.c_str(), command.sql.c_str(), 0, nullptr) ||
		    !PQsendDescribePrepared(conn, command.name.c_str())) {
			break;
		}
	}

	// end with a Sync even if a command could not be queued, so the results can be read up to it and the pipeline
	// left. A missing result is reported as the error of the Parse or the Describe
	bool sent = PQpipelineSync(conn);
	// read up to the synchronization point: each command's results end with a NULL. If a Parse fails, the commands
	// after it report PGRES_PIPELINE_ABORTED. When the query of the client context is interrupted, the cancel
	// request is sent and the results are still read up to the synchronization point (the Parse can wait for a lock)
	WaitState state(context);
	bool synced = false;
	idx_t result_index = 0;
	bool has_result = false;
	while (sent && WaitForResult(state) && PQstatus(conn) == CONNECTION_OK) {
		PGresult *res = PQgetResult(conn);
		if (!res) {
			if (!has_result) {
				// nothing left to read, do not wait for results that will not come
				break;
			}
			result_index++;
			has_result = false;
			continue;
		}
		auto result = make_uniq<PostgresResult>(res);
		if (PQresultStatus(res) == PGRES_PIPELINE_SYNC) {
			synced = true;
			break;
		}
		has_result = true;
		if (result_index / 2 >= commands.size()) {
			continue;
		}
		// the Parse and the Describe of each statement
		auto &command = commands[result_index / 2];
		auto &target = result_index % 2 == 0 ? command.prepare_result : command.describe_result;
		if (!target) {
			target = std::move(result);
		}
	}

	if (!connection || !synced || !PQexitPipelineMode(conn) || state.cancelled) {
		// the results are incomplete and the connection is broken: report its error. A connection that is still in
		// pipeline mode fails every further query, so it is never used as if nothing happened, and the pool
		// resets it when it is returned
		for (auto &command : commands) {
			command.prepare_result.reset();
			command.describe_result.reset();
		}
	}
	if (state.cancelled) {
		if (connection && PQpipelineStatus(connection) == PQ_PIPELINE_OFF) {
			// a named statement that was prepared before the cancel request arrived is not closed by anyone else
			for (auto &command : commands) {
				if (!command.name.empty()) {
					PostgresResult close_result(PQclosePrepared(connection, command.name.c_str()));
				}
			}
		}
		ThrowInterrupted(context);
	}
	return true;
}

//===--------------------------------------------------------------------===//
// COPY ... FROM STDIN
//===--------------------------------------------------------------------===//
void PostgresConnection::FlushOutput(optional_ptr<ClientContext> context) {
	PGconn *conn = GetConn();
	WaitState state(context);
	int flushed;
	// the server stops reading the data when the COPY waits for a lock, this wait can be interrupted
	while ((flushed = PQflush(conn)) > 0) {
		bool is_open = WaitStep(state, true);
		if (state.cancelled) {
			if (is_open) {
				DiscardResults(state);
			}
			ThrowInterrupted(context);
		}
	}
	if (flushed < 0) {
		throw IOException("Failed to send COPY data to Postgres: %s", string(PQerrorMessage(conn)));
	}
}

void PostgresConnection::ThrowCopyError(optional_ptr<ClientContext> context) {
	PGconn *conn = GetConn();
	string libpq_error = PQerrorMessage(conn);
	if (PQisnonblocking(conn)) {
		PQsetnonblocking(conn, 0);
	}
	// when a row of the data fails the COPY ends on the server before all the data is sent, the error is the
	// result of the COPY then
	PostgresResult pg_res(GetLastResult(context));
	auto result = pg_res.res;
	if (result && PQresultStatus(result) == PGRES_FATAL_ERROR) {
		auto error = PostgresUtils::GetErrorMessage(result, GetConn());
		throw Exception(PostgresUtils::GetErrorInfo(result), ExceptionType::INVALID,
		                "Failed to copy data: " + string(error));
	}
	throw InternalException("Error during COPY: %s", libpq_error);
}

void PostgresConnection::CopyData(ClientContext &context, data_ptr_t buffer, idx_t size) {
	lock_guard<mutex> guard(connection_lock);
	PGconn *conn = GetConn();
	// in the nonblocking mode libpq does not wait for the server to read the data: it queues what the socket does
	// not accept. The queue is sent below with a wait that can be interrupted
	if (PQsetnonblocking(conn, 1) != 0) {
		ThrowCopyError(context);
	}
	if (PQputCopyData(conn, const_char_ptr_cast(buffer), int(size)) != 1) {
		ThrowCopyError(context);
	}
	FlushOutput(context);
	if (PQsetnonblocking(conn, 0) != 0) {
		ThrowCopyError(context);
	}
}

void PostgresConnection::FinishCopy(ClientContext &context) {
	lock_guard<mutex> guard(connection_lock);
	PGconn *conn = GetConn();
	if (PQsetnonblocking(conn, 1) != 0) {
		ThrowCopyError(context);
	}
	if (PQputCopyEnd(conn, nullptr) != 1) {
		ThrowCopyError(context);
	}
	FlushOutput(context);
	if (PQsetnonblocking(conn, 0) != 0) {
		ThrowCopyError(context);
	}
	// fetch the query result to check for errors
	PostgresResult pg_res(GetLastResult(context));
	auto result = pg_res.res;
	if (!result || PQresultStatus(result) != PGRES_COMMAND_OK) {
		auto error = PostgresUtils::GetErrorMessage(result, GetConn());
		throw Exception(PostgresUtils::GetErrorInfo(result), ExceptionType::INVALID,
		                "Failed to copy data: " + string(error));
	}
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
	CloseInternal();
}

bool PostgresConnection::PingServer(const std::string &health_check_query) {
	lock_guard<mutex> guard(connection_lock);
	return PingServerInternal(health_check_query);
}

bool PostgresConnection::PingServerInternal(const std::string &health_check_query) {
	if (!IsOpen()) {
		return false;
	}
	active_stream = 0;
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
	active_stream = 0;
	stream_cancelled = false;
	if (HasActiveCommand()) {
		// the results of the command that was not read to the end are not needed, do not wait for all of them
		WaitState state(nullptr);
		if (RequestCancel(state)) {
			DiscardResults(state);
		}
		if (!IsOpen()) {
			throw IOException("Cannot reset a connection: the command that runs on it cannot be cancelled");
		}
	}
	PGconn *conn = GetConn();
	if (PQisnonblocking(conn)) {
		PQsetnonblocking(conn, 0);
	}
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
