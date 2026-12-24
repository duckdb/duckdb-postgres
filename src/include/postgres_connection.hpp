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

//! Connection to a Postgres server.
//!
//! The functions that take a client context wait for the server without blocking in libpq: the wait is stopped when
//! the query of the client context is interrupted (ClientContext::Interrupt or max_execution_time). The command
//! that runs on the server is then cancelled with a cancel request, the rest of its results is discarded (so the
//! connection can be used again) and an InterruptException is thrown. If the server does not confirm the
//! cancellation in time, the connection is closed.
//! A statement that is parsed and described, see PostgresConnection::PrepareAndDescribe
struct PostgresDescribeCommand {
	PostgresDescribeCommand(string name_p, string sql_p) : name(std::move(name_p)), sql(std::move(sql_p)) {
	}

	//! Empty for the unnamed statement
	string name;
	string sql;
	unique_ptr<PostgresResult> prepare_result;
	unique_ptr<PostgresResult> describe_result;
};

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
	//! Runs a command that is not cancelled when the query of the client context is interrupted, for the commands
	//! that end a transaction: DuckDB rolls back the transaction of an interrupted query while the client context
	//! still reports the interrupt, and a commit must not be left in an unknown state. The results that were not
	//! read from the connection are discarded first without cancelling the command that returns them
	unique_ptr<PostgresResult> QueryNoInterrupt(optional_ptr<ClientContext> context, const string &query);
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

	//! Prepares a statement, returns the result of the Parse (NULL if it could not be sent)
	PGresult *Prepare(ClientContext &context, const string &stmt_name, const string &sql);
	//! Describes a prepared statement, returns the result of the Describe (NULL if it could not be sent)
	PGresult *DescribePrepared(ClientContext &context, const string &stmt_name);
	//! Parses and describes the statements. They are sent behind a single Sync, in libpq pipeline mode: one round
	//! trip, where Prepare and DescribePrepared take one each for every statement. When the connection cannot enter
	//! pipeline mode they are sent one by one. The results are stored in the commands (NULL or an error when a
	//! statement has failed, the ones after it are not executed), the connection has left pipeline mode.
	void PrepareAndDescribe(ClientContext &context, vector<PostgresDescribeCommand> &commands);

	//! Reads and discards the results of the command that was not read to the end on this connection (if any),
	//! without cancelling it. Must be called before calling libpq functions that run a command on the result of
	//! GetConn()
	void DiscardActiveCommand();
	//! Cancels the command that was not read to the end on this connection (if any) and discards its results
	void CancelActiveCommand();
	//! Discards the rest of the result stream (the rows of QueryStream or the data of BeginCopyFrom) if it is still
	//! being read from this connection. The command is not cancelled (that would fail the transaction it runs in)
	//! unless the query of the client context is interrupted. Does not throw
	void AbortStream(optional_ptr<ClientContext> context, idx_t stream_id);
	//! Whether AbortStream has cancelled a command since the last call of this function. AbortStream does not
	//! throw, so nothing else reports that the transaction of the cancelled command has failed on the server
	bool ResetStreamCancelled();

	//! Submits a set of queries to be executed in the connection.
	vector<unique_ptr<PostgresResult>> ExecuteQueries(ClientContext &context, const string &queries);

	PostgresVersion GetPostgresVersion(ClientContext &context);

	vector<IndexInfo> GetIndexInfo(const string &table_name);

	void BeginCopyTo(ClientContext &context, PostgresCopyState &state, PostgresCopyFormat format,
	                 const string &schema_name, const string &table_name, const vector<string> &column_names);
	void CopyData(ClientContext &context, data_ptr_t buffer, idx_t size);
	void CopyData(ClientContext &context, PostgresBinaryWriter &writer);
	void CopyData(ClientContext &context, PostgresTextWriter &writer);
	void CopyChunk(ClientContext &context, PostgresCopyState &state, DataChunk &chunk, DataChunk &varchar_chunk);
	void FinishCopyTo(ClientContext &context, PostgresCopyState &state);
	//! Ends the data of the COPY ... FROM STDIN and checks its result
	void FinishCopy(ClientContext &context);

	//! Starts a COPY ... TO STDOUT, returns the identifier of the stream of the COPY data: it is read with
	//! ReadCopyData. The connection cannot run other commands until the data is read to the end or AbortStream
	//! is called
	idx_t BeginCopyFrom(ClientContext &context, const string &query);
	//! Reads the next row of the COPY data, the buffer must be freed with PQfreemem. Returns false at the end of the
	//! data, throws if the COPY has failed or if another command was run on the connection
	bool ReadCopyData(ClientContext &context, idx_t stream_id, data_ptr_t &buffer, idx_t &size);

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
			throw IOException("Postgres connection is closed");
		}
		return connection;
	}

	static void DebugSetPrintQueries(bool print);
	static bool DebugPrintQueries();

private:
	friend class PostgresResultStream;

	//! State of a wait for the server
	struct WaitState {
		explicit WaitState(optional_ptr<ClientContext> context_p) : context(context_p) {
		}
		//! The wait is stopped when the query of this client context is interrupted, the wait cannot be stopped if
		//! it is not set
		optional_ptr<ClientContext> context;
		//! Whether the cancel request was sent
		bool cancelled = false;
		//! When the cancel request was sent: the time to close the connection if the server does not respond
		pg_usec_time_t cancel_deadline = 0;
	};

	// all the functions below require connection_lock to be held

	//! Brings the connection to the state where it can run a command: discards the results that were not read
	//! from it (the command is cancelled only if the query of the client context is interrupted)
	void PrepareForCommand(optional_ptr<ClientContext> context);
	//! Returns false, having sent nothing, if the connection cannot enter pipeline mode
	bool PipelinePrepareAndDescribe(ClientContext &context, vector<PostgresDescribeCommand> &commands);
	//! Whether a command was sent to the server and its results were not read to the end
	bool HasActiveCommand();
	//! Checks the wait: sends the cancel request (once) when the query of the client context of the state is
	//! interrupted, closes the connection if the server did not respond to the request in time. Returns false if
	//! the connection was closed
	bool CheckWait(WaitState &state);
	//! Waits for the server for a short time (or until the socket is ready), then reads the input that is
	//! available. Does what CheckWait does first. Returns false if the connection was closed
	bool WaitStep(WaitState &state, bool for_write = false);
	//! Waits until PQgetResult does not block. Returns false if the connection was closed
	bool WaitForResult(WaitState &state);
	//! PQgetResult that can be interrupted: the command is cancelled and an InterruptException is thrown
	PGresult *GetResult(optional_ptr<ClientContext> context);
	//! Reads the results of the command that was sent like PQexec does: returns the last one (it has the errors of all
	//! of them), stops at the result that starts a COPY
	PGresult *GetLastResult(optional_ptr<ClientContext> context);
	//! Reads and discards everything that the server returns for the command that was sent, ends its COPY
	void DiscardResults(WaitState &state);
	//! Sends the cancel request for the command that runs on this connection. Closes the connection and returns
	//! false if the request cannot be sent
	bool RequestCancel(WaitState &state);
	//! Sends the queued output to the server
	void FlushOutput(optional_ptr<ClientContext> context);
	//! Throws the error of the COPY ... FROM STDIN that cannot take more data
	[[noreturn]] void ThrowCopyError(optional_ptr<ClientContext> context);
	[[noreturn]] void ThrowInterrupted(optional_ptr<ClientContext> context);
	void CloseInternal();

	//! Registers the result stream of the command that was just sent, sent is the return code of the libpq send
	//! function
	unique_ptr<PostgresResultStream> BeginStream(optional_ptr<ClientContext> context, int sent, string error_prefix);
	PGresult *PQExecute(optional_ptr<ClientContext> context, const string &query,
	                    const PostgresParameters &params = PostgresParameters(), int format = 0,
	                    bool interruptible = true);
	bool PingServerInternal(const std::string &health_check_query);

	// the function below must be called without connection_lock held

	//! Reads the first chunk of rows of the stream, so the errors of the query are reported by the function that
	//! runs it, and logs the query: the logged time is the time the server took to return the first chunk
	void ReadFirstChunk(optional_ptr<ClientContext> context, const string &query, int64_t start_time,
	                    PostgresResultStream &stream);

	PGconn *connection = nullptr;
	mutex connection_lock;
	string dsn;
	//! Identifier of the result stream (rows of a query or COPY data) that is being read from this connection, 0 if
	//! there is none
	idx_t active_stream = 0;
	//! Identifier of the last result stream started on this connection
	idx_t last_stream = 0;
	//! Whether AbortStream has cancelled a command, see ResetStreamCancelled
	bool stream_cancelled = false;
};

//! Result of a query that is read from the server in chunks of rows, see PostgresConnection::QueryStream.
//! Must not outlive the connection and the client context. The remaining rows are read and discarded when the stream
//! is destroyed before it is read to the end
class PostgresResultStream {
public:
	PostgresResultStream(PostgresConnection &con, optional_ptr<ClientContext> context, idx_t id, string error_prefix);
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
	//! The reads of the stream are stopped when the query of this client context is interrupted
	optional_ptr<ClientContext> context;
	idx_t id;
	//! Prefix of the message of the error thrown when the query fails
	string error_prefix;
	//! The first chunk is read when the stream is created, so the query errors are reported right away
	unique_ptr<PostgresResult> first_chunk;
	bool finished = false;
};

} // namespace duckdb
