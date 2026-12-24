//===----------------------------------------------------------------------===//
//                         DuckDB
//
// postgres_result_reader.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/common/types/interval.hpp"
#include "postgres_conversion.hpp"
#include "postgres_utils.hpp"
#include "postgres_result.hpp"

namespace duckdb {
class PostgresConnection;
class PostgresPreparedStatement;
class PostgresResultStream;
struct PostgresBindData;

enum class PostgresReadResult { FINISHED, HAVE_MORE_TUPLES };

struct PostgresResultReader {
	explicit PostgresResultReader(ClientContext &context, PostgresConnection &con_p, const vector<column_t> &column_ids,
	                              const PostgresBindData &bind_data,
	                              optional_ptr<PostgresPreparedStatement> prepared_statement_p = nullptr);
	//! Discards the rows that were not read from the server and closes the statement prepared in bind
	virtual ~PostgresResultReader();

	PostgresConnection &GetConn() {
		return con;
	}

public:
	virtual void BeginCopy(ClientContext &context, const string &sql) = 0;
	virtual PostgresReadResult Read(DataChunk &result) = 0;

protected:
	//! Runs the query, executing the statement prepared in bind instead if it was not used yet and the query matches.
	//! The result is not read into the memory as a whole, it is read from the server in chunks of rows with
	//! NextResultChunk, the connection cannot run other commands until all rows are read
	void BeginStream(ClientContext &context, const string &sql, int format);
	//! Makes 'result' the next chunk of rows of the query started with BeginStream and resets 'row_offset', returns
	//! false when there are no more rows
	bool NextResultChunk();
	//! Closes the statement prepared in bind if this reader has it and it was not closed yet
	void DestroyPreparedStatement();

protected:
	//! The client context of the scan: the waits for the server are stopped when its query is interrupted
	ClientContext &context;
	PostgresConnection &con;
	const vector<column_t> &column_ids;
	const PostgresBindData &bind_data;
	//! Statement prepared on con, executed instead of the query if the query matches it
	optional_ptr<PostgresPreparedStatement> prepared_statement;
	//! Result of the query started with BeginStream, set until all its rows are read
	unique_ptr<PostgresResultStream> stream;
	//! Current chunk of rows of the stream
	unique_ptr<PostgresResult> result;
	//! Next row to read in the current chunk
	idx_t row_offset = 0;
	//! The types of the columns have to be compared with the ones of the scan before the first row is read
	bool check_types = false;
	bool text_format = false;
};

} // namespace duckdb
