//===----------------------------------------------------------------------===//
//                         DuckDB
//
// postgres_utils.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include <mutex>

#include "duckdb.hpp"
#include "duckdb/main/client_context.hpp"
#include <libpq-fe.h>
#include "postgres_version.hpp"
#include "duckdb/main/secret/secret_manager.hpp"

namespace duckdb {
class PostgresCatalog;
class PostgresSchemaEntry;
class PostgresTransaction;

enum class PostgresQueryMode { AUTO, COPY_BINARY, PLAIN_QUERY_BINARY, PLAIN_QUERY_TEXT };

//! How a scan of an attached database reads its result, resolved by PostgresCatalog::GetReadProtocol
enum class PostgresReadProtocol {
	//! COPY (...) TO STDOUT (FORMAT "binary")
	COPY_BINARY,
	//! a plain query with results in the binary format
	PLAIN_QUERY_BINARY,
	//! a plain query with results in the binary format, scans that read a column that can only be read with the
	//! text protocol use the text format (Redshift, which does not support the binary COPY protocol)
	PLAIN_QUERY_BINARY_WITH_TEXT_FALLBACK,
	//! a plain query with results in the text format
	PLAIN_QUERY_TEXT,
	//! the binary COPY protocol was requested, but the server does not support it (Redshift)
	COPY_BINARY_UNSUPPORTED
};

struct PostgresTypeData {
	int64_t type_modifier = 0;
	string type_name;
	string type_schema;
	idx_t array_dimensions = 0;
	//! The server the type comes from - some type names (e.g. "geometry") have server-specific semantics
	PostgresInstanceType instance_type = PostgresInstanceType::POSTGRES;
};

struct PostgresTypeConfig {
	bool array_as_varchar = false;
	bool numeric_as_varchar = false;
	bool numeric_nan_as_null = false;

	static PostgresTypeConfig FromContext(optional_ptr<ClientContext> context);
};

enum class PostgresTypeAnnotation {
	STANDARD,
	CAST_TO_VARCHAR,
	NUMERIC_AS_DOUBLE,
	CTID,
	JSONB,
	FIXED_LENGTH_CHAR,
	GEOM_POINT,
	GEOM_LINE,
	GEOM_LINE_SEGMENT,
	GEOM_BOX,
	GEOM_PATH,
	GEOM_POLYGON,
	GEOM_CIRCLE,
	//! hex encoded binary data without the "\\x" prefix (Redshift VARBYTE)
	HEX_BLOB,
	//! Redshift INTERVAL YEAR TO MONTH - the binary format is the number of months (int32)
	INTERVAL_YEAR_TO_MONTH,
	//! Redshift INTERVAL DAY TO SECOND - the binary format is the number of microseconds (int64)
	INTERVAL_DAY_TO_SECOND,
	//! Redshift HLLSKETCH - can only be read using the text protocol
	TEXT_PROTOCOL_ONLY
};

struct PostgresType {
	idx_t oid = 0;
	PostgresTypeAnnotation info = PostgresTypeAnnotation::STANDARD;
	vector<PostgresType> children;
};

//! The type of a table column within Postgres (pg_attribute), as it was when the table was loaded into the catalog
struct PostgresColumnType {
	//! 0 if not known: the table was created by DuckDB, or loaded from the information_schema, or it is a Redshift
	//! late-binding view
	idx_t oid = 0;
	int64_t type_modifier = -1;
};

//! The virtual column "tableoid" of an attached table that has partitions or inheritance children: the OID of the
//! table that stores the row, read as a BIGINT. It is the second part of the row id of such a table: a ctid is the
//! position of a row in one table, while these tables return the rows of several tables
static constexpr column_t POSTGRES_COLUMN_IDENTIFIER_TABLE_OID = UINT64_C(9223372036854775808);

enum class PostgresCopyFormat { AUTO = 0, BINARY = 1, TEXT = 2 };

struct PostgresCopyState {
	PostgresCopyFormat format = PostgresCopyFormat::AUTO;
	bool has_null_byte_replacement = false;
	string null_byte_replacement;

	void Initialize(ClientContext &context);
};

enum class PostgresIsolationLevel { READ_COMMITTED, REPEATABLE_READ, SERIALIZABLE };

enum class PostgresConnectCheck { THROW_ON_CONNECTION_BAD, RETURN_ON_CONNECTION_BAD };

class PostgresUtils {
public:
	static PGconn *PGConnect(const string &dsn, const string &attach_path);
	//! The error message of a failed result (or of the connection if there is no result) - without the excerpt
	//! of the query that libpq adds for errors with a position, as the query can contain the values of filters
	static string GetErrorMessage(PGresult *result, PGconn *conn);
	//! The extra_info of the exception for a failed result - its SQLSTATE, if the server sent one
	static unordered_map<string, string> GetErrorInfo(PGresult *result);

	static bool UseInformationSchemaIntrospection(optional_ptr<ClientContext> context);
	static bool StalenessQueryEnabled(ClientContext &context);
	static string GetCustomStalenessQuery(ClientContext &context);
	static string DataTypeToTypeName(const string &data_type);
	static LogicalType ToPostgresType(const LogicalType &input);
	static LogicalType TypeToLogicalType(optional_ptr<PostgresTransaction> transaction,
	                                     optional_ptr<PostgresSchemaEntry> schema,
	                                     const PostgresTypeConfig &type_config, const PostgresTypeData &input,
	                                     PostgresType &postgres_type);
	//! Whether the values of a column that Postgres describes as "described" are read correctly by a scan that was
	//! bound with the other arguments: the type of the column when the table was loaded, and what it was mapped to
	static bool ColumnTypeMatches(PostgresInstanceType instance_type, const PostgresTypeConfig &type_config,
	                              const PostgresColumnType &described, const PostgresColumnType &expected,
	                              const LogicalType &expected_type, const PostgresType &expected_postgres_type);
	static string TypeToString(const LogicalType &input);
	static string PostgresOidToName(uint32_t oid);
	//! Maps the OIDs of the Redshift-specific types to the type names, returns an empty string for other OIDs
	static string RedshiftOidToName(uint32_t oid);
	static uint32_t ToPostgresOid(const LogicalType &input);
	static uint32_t TypeNameToPostgresOid(const string &type_name);
	static bool SupportedPostgresOid(const LogicalType &input);
	static LogicalType RemoveAlias(const LogicalType &type);
	static PostgresType CreateEmptyPostgresType(const LogicalType &type);
	static string QuotePostgresIdentifier(const string &text);

	static PostgresVersion ExtractPostgresVersion(const string &version);

	static string WriteLiteral(const string &identifier);
	static string WriteLiteralsCommaSeparated(const vector<string> &literals);
	static string WriteIdentifier(const string &identifier);

	static PostgresQueryMode ExtractQueryMode(ClientContext &ctx);
	static PostgresQueryMode ExtractQueryMode(Value &value);
	//! The value of the pg_use_text_protocol setting
	static bool ExtractUseTextProtocol(ClientContext &ctx);
	static PostgresCatalog &GetCatalogByName(ClientContext &context, const std::string &name);

	static void DeduplicateColumns(vector<Identifier> &names);

private:
	static mutex libpq_init_lock;
	static bool libpq_connect_succeeded_at_least_once;

	static PGconn *PGConnectInternal(const string &dsn, const string &attach_path, PostgresConnectCheck check);

	static string EscapeQuotes(const string &text, char quote);
	static string WriteQuoted(const string &text, char quote);
};

} // namespace duckdb
