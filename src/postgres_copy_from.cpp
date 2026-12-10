#include "postgres_connection.hpp"
#include "duckdb/main/client_context.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// COPY ... TO STDOUT
//===--------------------------------------------------------------------===//
idx_t PostgresConnection::BeginCopyFrom(ClientContext &context, const string &query) {
	lock_guard<mutex> guard(connection_lock);
	PostgresResult pg_res(PQExecute(context, query.c_str()));
	auto result = pg_res.res;
	if (!result || PQresultStatus(result) != PGRES_COPY_OUT) {
		auto error = PostgresUtils::GetErrorMessage(result, GetConn());
		throw Exception(PostgresUtils::GetErrorInfo(result), ExceptionType::INVALID,
		                "Failed to prepare COPY: " + string(error));
	}
	active_stream = ++last_stream;
	return active_stream;
}

bool PostgresConnection::ReadCopyData(ClientContext &context, idx_t stream_id, data_ptr_t &buffer, idx_t &size) {
	lock_guard<mutex> guard(connection_lock);
	if (active_stream != stream_id) {
		// the remaining data was discarded, the result must not be reported as complete
		throw IOException("Postgres COPY data was not read to the end: another command was run on the same "
		                  "connection while the data was being read");
	}
	PGconn *conn = GetConn();
	char *out_buffer = nullptr;
	// the rows that are already received are returned without waiting, the wait for the next ones can be interrupted
	int len;
	WaitState state(context);
	while ((len = PQgetCopyData(conn, &out_buffer, 1)) == 0) {
		if (PQstatus(conn) != CONNECTION_OK) {
			len = -2;
			break;
		}
		bool is_open = WaitStep(state);
		if (state.cancelled) {
			if (is_open) {
				DiscardResults(state);
			}
			ThrowInterrupted(context);
		}
	}
	if (len == -1) {
		// end of the data, read the result of the COPY
		while (true) {
			PostgresResult pg_res(GetResult(context));
			auto final_result = pg_res.res;
			if (!final_result) {
				break;
			}
			if (PQresultStatus(final_result) != PGRES_COMMAND_OK) {
				auto error_info = PostgresUtils::GetErrorInfo(final_result);
				auto error = PostgresUtils::GetErrorMessage(final_result, conn);
				WaitState discard_state(context);
				DiscardResults(discard_state);
				throw IOException(error_info, "Failed to fetch header for COPY: %s", error);
			}
		}
		active_stream = 0;
		return false;
	}
	if (len < 0) {
		throw IOException("Unable to read binary COPY data from Postgres: %s", string(PQerrorMessage(conn)));
	}
	buffer = data_ptr_cast(out_buffer);
	size = NumericCast<idx_t>(len);
	return true;
}

} // namespace duckdb
