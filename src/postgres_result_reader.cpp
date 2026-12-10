#include "postgres_result_reader.hpp"

#include "postgres_connection.hpp"
#include "postgres_prepared_statement.hpp"
#include "postgres_scanner.hpp"

namespace duckdb {

PostgresResultReader::PostgresResultReader(PostgresConnection &con_p, const vector<column_t> &column_ids,
                                           const PostgresBindData &bind_data,
                                           optional_ptr<PostgresPreparedStatement> prepared_statement_p)
    : con(con_p), column_ids(column_ids), bind_data(bind_data), prepared_statement(prepared_statement_p) {
}

PostgresResultReader::~PostgresResultReader() {
	if (!stream) {
		return;
	}
	// the scan was stopped before the end of the result
	stream.reset();
	try {
		DestroyPreparedStatement();
	} catch (...) {
		// suppress
	}
}

void PostgresResultReader::BeginStream(ClientContext &context, const string &sql, int format) {
	stream.reset();
	result.reset();
	row_offset = 0;
	// the unnamed statement may have been replaced since bind (by a preliminary query, for example), never execute it
	if (prepared_statement && !prepared_statement->IsDestroyed() && !prepared_statement->IsUnnamed() &&
	    prepared_statement->GetQuery() == sql) {
		// the statement is closed after the last row is read, the connection cannot run commands before that
		stream = con.QueryStmtStream(context, *prepared_statement, bind_data.params, format);
		return;
	}
	// the query was modified, the statement will not be used
	DestroyPreparedStatement();
	stream = con.QueryStream(context, sql, bind_data.params, format);
}

bool PostgresResultReader::NextResultChunk() {
	result.reset();
	row_offset = 0;
	if (!stream) {
		return false;
	}
	result = stream->Next();
	if (result) {
		return true;
	}
	stream.reset();
	DestroyPreparedStatement();
	return false;
}

void PostgresResultReader::DestroyPreparedStatement() {
	if (prepared_statement && !prepared_statement->IsDestroyed()) {
		prepared_statement->Destroy(con);
	}
}

} // namespace duckdb
