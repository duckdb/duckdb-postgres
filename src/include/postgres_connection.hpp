//===----------------------------------------------------------------------===//
//                         DuckDB
//
// postgres_connection.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "postgres_utils.hpp"
#include "duckdb/main/client_context.hpp"
#include "postgres_parameters.hpp"
#include "postgres_result.hpp"
#include "duckdb/common/shared_ptr.hpp"

namespace duckdb {
class PostgresBinaryWriter;
class PostgresTextWriter;
struct PostgresBinaryReader;
class PostgresSchemaEntry;
class PostgresTableEntry;
class PostgresStatement;
class PostgresResult;
class PostgresPreparedStatement;
class PostgresResultStream;
struct IndexInfo;

class PostgresConnection {
public:
	explicit PostgresConnection(PGconn *connection = nullptr);
	~PostgresConnection();
	// disable copy constructors
	PostgresConnection(const PostgresConnection &other) = delete;
	PostgresConnection &operator=(const PostgresConnection &) = delete;
	//! enable move constructors
	PostgresConnection(PostgresConnection &&other) noexcept;
	PostgresConnection &operator=(PostgresConnection &&) noexcept;

public:
	static PostgresConnection Open(const string &dsn, const string &attach_path);
	void Execute(optional_ptr<ClientContext> context, const string &query,
	             const PostgresParameters &params = PostgresParameters(), int format = 0);
	unique_ptr<PostgresResult> TryQuery(optional_ptr<ClientContext> context, const string &query,
	                                    optional_ptr<string> error_message = nullptr,
	                                    const PostgresParameters &params = PostgresParameters(), int format = 0,
	                                    optional_ptr<unordered_map<string, string>> error_info = nullptr);
	unique_ptr<PostgresResult> Query(optional_ptr<ClientContext> context, const string &query,
	                                 const PostgresParameters &params = PostgresParameters(), int format = 0);
	//! Executes a statement that was prepared on this connection
	unique_ptr<PostgresResult> QueryStmt(optional_ptr<ClientContext> context, const PostgresPreparedStatement &stmt,
	                                     const PostgresParameters &params = PostgresParameters(), int format = 0);

	//! Runs the query and returns its result as a stream of row chunks (libpq chunked rows mode), so the client
	//! library holds a single chunk of rows at a time instead of the whole result. The connection cannot run other
	//! commands until the stream is read to the end or destroyed
	unique_ptr<PostgresResultStream> QueryStream(optional_ptr<ClientContext> context, const string &query,
	                                             const PostgresParameters &params = PostgresParameters(),
	                                             int format = 0);
	//! Same as QueryStream, executes a statement that was prepared on this connection
	unique_ptr<PostgresResultStream> QueryStmtStream(optional_ptr<ClientContext> context,
	                                                 const PostgresPreparedStatement &stmt,
	                                                 const PostgresParameters &params = PostgresParameters(),
	                                                 int format = 0);
	//! Reads and discards the remaining rows of the result stream that is active on this connection (if any), must
	//! be called before calling libpq functions that run a command on the result of GetConn()
	void DiscardActiveStream();

	//! Submits a set of queries to be executed in the connection.
	vector<unique_ptr<PostgresResult>> ExecuteQueries(ClientContext &context, const string &queries);

	PostgresVersion GetPostgresVersion(ClientContext &context);

	vector<IndexInfo> GetIndexInfo(const string &table_name);

	void BeginCopyTo(ClientContext &context, PostgresCopyState &state, PostgresCopyFormat format,
	                 const string &schema_name, const string &table_name, const vector<string> &column_names);
	void CopyData(data_ptr_t buffer, idx_t size);
	void CopyData(PostgresBinaryWriter &writer);
	void CopyData(PostgresTextWriter &writer);
	void CopyChunk(ClientContext &context, PostgresCopyState &state, DataChunk &chunk, DataChunk &varchar_chunk);
	void FinishCopyTo(PostgresCopyState &state);

	void BeginCopyFrom(ClientContext &context, const string &query, ExecStatusType expected_result);

	bool IsOpen();
	void Close();
	bool PingServer(const std::string &health_check_query);
	//! Checks the connection without a round trip to the server: reads (without blocking) the data that is
	//! already received, that detects the connection closed by the server (for example a terminated backend)
	bool IsAliveNoRoundTrip();
	void Reset(const std::string &health_check_query);

	string GetDSN() {
		return dsn;
	}

	//! Locks the connection, must be held when calling libpq functions on the result of GetConn()
	unique_lock<mutex> Lock() {
		return unique_lock<mutex>(connection_lock);
	}
	PGconn *GetConn() {
		if (!connection) {
			throw InternalException("PostgresConnection::GetConn - no connection available");
		}
		return connection;
	}

	static void DebugSetPrintQueries(bool print);
	static bool DebugPrintQueries();

private:
	friend class PostgresResultStream;

	//! Requires connection_lock to be held
	void DiscardActiveStreamInternal();
	//! Registers the result stream of the command that was just sent, sent is the return code of the libpq send
	//! function. Requires connection_lock to be held
	unique_ptr<PostgresResultStream> BeginStream(int sent, string error_prefix);
	//! Reads the first chunk of rows of the stream, so the errors of the query are reported by the function that
	//! runs it, and logs the query: the logged time is the time the server took to return the first chunk
	void ReadFirstChunk(optional_ptr<ClientContext> context, const string &query, int64_t start_time,
	                    PostgresResultStream &stream);
	//! Requires connection_lock to be held
	PGresult *PQExecute(optional_ptr<ClientContext> context, const string &query,
	                    const PostgresParameters &params = PostgresParameters(), int format = 0);
	//! Requires connection_lock to be held
	bool PingServerInternal(const std::string &health_check_query);

	PGconn *connection = nullptr;
	mutex connection_lock;
	string dsn;
	//! Identifier of the result stream that is being read from this connection, 0 if there is none
	idx_t active_stream = 0;
	//! Identifier of the last result stream started on this connection
	idx_t last_stream = 0;
};

//! Result of a query that is read from the server in chunks of rows, see PostgresConnection::QueryStream.
//! Must not outlive the connection. The remaining rows are read and discarded when the stream is destroyed before
//! it is read to the end
class PostgresResultStream {
public:
	PostgresResultStream(PostgresConnection &con, idx_t id, string error_prefix);
	~PostgresResultStream();
	PostgresResultStream(const PostgresResultStream &) = delete;
	PostgresResultStream &operator=(const PostgresResultStream &) = delete;

public:
	//! Returns the next chunk of rows (at most STANDARD_VECTOR_SIZE and at least one row), nullptr when there are
	//! no more rows. Throws if the query has failed or if another command was run on the connection
	unique_ptr<PostgresResult> Next();

private:
	friend class PostgresConnection;

	unique_ptr<PostgresResult> Fetch();

	PostgresConnection &con;
	idx_t id;
	//! Prefix of the message of the error thrown when the query fails
	string error_prefix;
	//! The first chunk is read when the stream is created, so the query errors are reported right away
	unique_ptr<PostgresResult> first_chunk;
	bool finished = false;
};

} // namespace duckdb
