#include "storage/postgres_copy_database.hpp"

#include "duckdb.hpp"
#include "duckdb/catalog/catalog_entry/index_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/sequence_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/type_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/view_catalog_entry.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/execution/index/unbound_index.hpp"
#include "duckdb/execution/operator/persistent/physical_export.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/main/query_result.hpp"
#include "duckdb/parser/constraints/list.hpp"
#include "duckdb/parser/expression/list.hpp"
#include "duckdb/parser/parsed_data/create_index_info.hpp"
#include "duckdb/parser/parsed_data/create_schema_info.hpp"
#include "duckdb/parser/parsed_data/create_sequence_info.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "duckdb/parser/parsed_data/create_type_info.hpp"
#include "duckdb/parser/parsed_data/create_view_info.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/query_node/insert_query_node.hpp"
#include "duckdb/parser/query_node/recursive_cte_node.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/result_modifier.hpp"
#include "duckdb/parser/statement/copy_database_statement.hpp"
#include "duckdb/parser/statement/create_statement.hpp"
#include "duckdb/parser/statement/insert_statement.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"
#include "duckdb/parser/tableref/emptytableref.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression_binder/constant_binder.hpp"
#include "duckdb/planner/operator/logical_dummy_scan.hpp"
#include "duckdb/planner/operator/logical_expression_get.hpp"
#include "duckdb/planner/operator/logical_extension_operator.hpp"
#include "duckdb/planner/operator_extension.hpp"
#include "duckdb/planner/parsed_data/bound_create_table_info.hpp"
#include "duckdb/planner/planner_extension.hpp"
#include "duckdb/storage/data_table.hpp"
#include "duckdb/storage/table/data_table_info.hpp"
#include "duckdb/transaction/duck_transaction.hpp"

#include "postgres_connection.hpp"
#include "postgres_result.hpp"
#include "postgres_sql_translator.hpp"
#include "postgres_sql_writer.hpp"
#include "postgres_utils.hpp"
#include "storage/postgres_capabilities.hpp"
#include "storage/postgres_catalog.hpp"
#include "storage/postgres_schema_entry.hpp"
#include "storage/postgres_table_entry.hpp"
#include "storage/postgres_transaction.hpp"

namespace duckdb {

static bool IsPostgresCatalog(Catalog &catalog) {
	return catalog.GetCatalogType() == "postgres";
}

//! The schemas in which the server keeps its own objects
static bool IsSystemSchema(const string &name) {
	return StringUtil::StartsWith(name, "pg_") || name == "information_schema";
}

//! The first line of an error that is about a single object - errors that are not are thrown again
static string GetSkipReason(const std::exception &ex) {
	ErrorData error(ex);
	switch (error.Type()) {
	case ExceptionType::BINDER:
	case ExceptionType::CATALOG:
	case ExceptionType::PARSER:
	case ExceptionType::SYNTAX:
	case ExceptionType::NOT_IMPLEMENTED:
	case ExceptionType::INVALID_INPUT:
	case ExceptionType::CONVERSION:
	case ExceptionType::OUT_OF_RANGE:
	case ExceptionType::MISMATCH_TYPE:
	case ExceptionType::INVALID_TYPE:
	case ExceptionType::EXPRESSION:
	case ExceptionType::EXECUTOR:
		break;
	default:
		error.Throw();
	}
	auto &message = error.RawMessage();
	return message.substr(0, message.find('\n'));
}

//! Whether an error of the server is not about the statement: all other statements would fail as well
static bool IsServerError(const string &sqlstate) {
	if (sqlstate.size() < 2 || sqlstate == "42501" || sqlstate == "55P03") {
		// a lost connection, a missing privilege, a lock that is not available
		return true;
	}
	// connection exception, invalid transaction state, transaction rollback, insufficient resources, operator
	// intervention, system error, internal error
	static const unordered_set<string> SERVER_ERROR_CLASSES = {"08", "25", "40", "53", "57", "58", "XX"};
	return SERVER_ERROR_CLASSES.count(sqlstate.substr(0, 2)) > 0;
}

//===--------------------------------------------------------------------===//
// Warnings
//===--------------------------------------------------------------------===//
class CopyDatabaseReport {
public:
	CopyDatabaseReport(ClientContext &context, bool enabled) : context(context), enabled(enabled) {
	}

	void Warn(const string &message) {
		if (enabled) {
			DUCKDB_LOG_WARNING(context, "COPY FROM DATABASE: " + message);
		}
	}
	void WarnSkipped(const string &type, const string &name, const string &reason) {
		Warn(StringUtil::Format("skipped %s \"%s\": %s", type, name, reason));
	}

private:
	ClientContext &context;
	const bool enabled;
};

//===--------------------------------------------------------------------===//
// Queries
//===--------------------------------------------------------------------===//
//! Visits all parts of a query, including the ones of its subqueries
class QueryVisitor {
public:
	std::function<void(ParsedExpression &)> on_expression = [](ParsedExpression &) {
	};
	std::function<void(TableRef &)> on_table_ref = [](TableRef &) {
	};
	std::function<void(QueryNode &)> on_node = [](QueryNode &) {
	};

	void Visit(QueryNode &node) {
		std::function<void(unique_ptr<ParsedExpression> &)> visit_expression = [&](unique_ptr<ParsedExpression> &expr) {
			Visit(*expr);
		};
		ParsedExpressionIterator::EnumerateAllQueryNodeChildren(node, visit_expression, on_table_ref, on_node);
	}

	void Visit(ParsedExpression &expr) {
		on_expression(expr);
		if (expr.GetExpressionClass() == ExpressionClass::SUBQUERY) {
			auto &subquery = expr.Cast<SubqueryExpression>();
			Visit(*subquery.SubqueryMutable()->node);
		}
		std::function<void(ParsedExpression &)> visit_child = [&](ParsedExpression &child) {
			Visit(child);
		};
		ParsedExpressionIterator::EnumerateChildren(expr, visit_child);
	}
};

//! Binds a query in a schema, sets the reason if it uses an object of another database. DuckDB also looks up names in
//! the current database: a name that is missing in the database of the query can resolve to an unrelated object.
static vector<Identifier> CheckReferences(ClientContext &context, Catalog &catalog,
                                          const vector<Identifier> &schema_path, const SelectStatement &query,
                                          string &reason) {
	auto binder = Binder::CreateBinder(context);
	binder->SetSearchPath(catalog, schema_path);
	binder->SetCatalogLookupCallback([&](CatalogEntry &entry) {
		auto &entry_catalog = entry.ParentCatalog();
		if (entry_catalog.IsSystemCatalog() || entry.internal || !reason.empty()) {
			// the built-in types are found in the first database of the search path
			return;
		}
		if (&entry_catalog == &catalog) {
			if (entry.type == CatalogType::MACRO_ENTRY || entry.type == CatalogType::TABLE_MACRO_ENTRY) {
				reason = StringUtil::Format("it uses the macro \"%s\"", entry.name.GetIdentifierName());
			}
			return;
		}
		reason = StringUtil::Format("it references \"%s\" in another database, \"%s\"", entry.name.GetIdentifierName(),
		                            entry_catalog.GetName().GetIdentifierName());
	});
	auto copy = query.Copy();
	return binder->Bind(*copy).names;
}

static void VerifyReferences(ClientContext &context, Catalog &catalog, const vector<Identifier> &schema_path,
                             vector<unique_ptr<ParsedExpression>> expressions, unique_ptr<TableRef> table) {
	auto node = make_uniq<SelectNode>();
	node->select_list = std::move(expressions);
	node->from_table = table ? std::move(table) : make_uniq<EmptyTableRef>();
	SelectStatement query;
	query.node = std::move(node);
	string reason;
	CheckReferences(context, catalog, schema_path, query, reason);
	if (!reason.empty()) {
		throw BinderException(reason);
	}
}

//! References to the columns of the only table, without the name of the table
static unique_ptr<ParsedExpression> UnqualifyColumns(const ParsedExpression &expr) {
	auto result = expr.Copy();
	ParsedExpressionIterator::VisitExpressionMutable<ColumnRefExpression>(*result, [](ColumnRefExpression &column) {
		auto &names = column.ColumnNamesMutable();
		names.erase(names.begin(), names.end() - 1);
	});
	return result;
}

//===--------------------------------------------------------------------===//
// Source Objects (DuckDB)
//===--------------------------------------------------------------------===//
template <class T>
struct CopyEntry {
	CopyEntry(T &entry, string schema_p, string label_p)
	    : entry(entry), schema(std::move(schema_p)), label(std::move(label_p)) {
	}

	T &entry;
	//! The Postgres schema into which the entry is copied
	string schema;
	//! The name in warnings
	string label;

	const string &Name() const {
		return entry.name.GetIdentifierName();
	}
};

//! Collects the objects of a DuckDB database (or of another attached database) that can be copied to Postgres
class CopyToPostgresSource {
public:
	CopyToPostgresSource(ClientContext &context, Catalog &source, PostgresCatalog &target, bool report_p)
	    : context(context), source(source), target(target), report(context, report_p) {
		auto default_schema = source.GetDefaultSchema();
		main_schema = default_schema ? *default_schema : Identifier::DefaultSchema();
		for (auto &entry : PhysicalExport::GetNaiveExportOrder(context, source)) {
			Collect(entry.get());
		}
		// the main schema and the schema with the name of the default schema are copied to the same Postgres schema
		unordered_set<string> relations;
		for (auto &table : tables) {
			CheckUnique(relations, "table", table.schema, table.Name());
		}
		for (auto &view : views) {
			CheckUnique(relations, "view", view.schema, view.Name());
		}
		// sequences and types have separate names in DuckDB, but not in Postgres. The tables take precedence
		RemoveNameConflicts(relations, "sequence", sequences);
		RemoveNameConflicts(relations, "type", types);
	}

	ClientContext &context;
	Catalog &source;
	PostgresCatalog &target;
	CopyDatabaseReport report;

	//! In the order of their foreign keys: a referenced table is before the tables that refer to it
	vector<CopyEntry<TableCatalogEntry>> tables;
	vector<CopyEntry<ViewCatalogEntry>> views;
	vector<CopyEntry<IndexCatalogEntry>> indexes;
	vector<CopyEntry<SequenceCatalogEntry>> sequences;
	vector<CopyEntry<TypeCatalogEntry>> types;
	//! The Postgres schemas, including the empty ones
	vector<string> schemas;

public:
	bool IsMainSchema(const vector<Identifier> &schema_path) const {
		return schema_path.size() == 1 && schema_path[0] == main_schema;
	}

	//! The Postgres schema of a schema, returns false and sets the reason if it is not copied
	bool TryGetSchema(const vector<Identifier> &schema_path, string &schema, string &reason) const {
		if (schema_path.size() != 1) {
			reason = "Postgres does not have nested schemas, its objects are not copied";
			return false;
		}
		if (IsMainSchema(schema_path)) {
			schema = target.GetDefaultSchema()->GetIdentifierName();
			return true;
		}
		schema = schema_path[0].GetIdentifierName();
		if (IsSystemSchema(schema)) {
			reason = "Postgres reserves this name for its system schemas, its objects are not copied";
			return false;
		}
		if (!target.IncludesSchema(schema)) {
			reason = "the target database is attached with a list of schemas without this one, its objects are not "
			         "copied";
			return false;
		}
		return true;
	}

private:
	static string GetKey(const string &schema, const string &name) {
		return PostgresUtils::WriteIdentifier(schema) + "." + PostgresUtils::WriteIdentifier(name);
	}

	static void CheckUnique(unordered_set<string> &names, const string &type, const string &schema,
	                        const string &name) {
		if (!names.insert(GetKey(schema, name)).second) {
			// the views and the foreign keys that use one of the objects would get the other one
			throw CatalogException("Cannot copy %s \"%s\": two schemas are copied to the Postgres schema \"%s\", and "
			                       "both have an object with this name",
			                       type, name, schema);
		}
	}

	template <class T>
	void RemoveNameConflicts(unordered_set<string> &names, const string &type, vector<CopyEntry<T>> &entries) {
		vector<CopyEntry<T>> result;
		for (auto &entry : entries) {
			if (names.insert(GetKey(entry.schema, entry.Name())).second) {
				result.push_back(entry);
				continue;
			}
			report.WarnSkipped(type, entry.label, "the Postgres schema has another object with this name");
		}
		// the entries have references
		entries.clear();
		for (auto &entry : result) {
			entries.push_back(entry);
		}
	}

	void Collect(CatalogEntry &entry) {
		auto &name = entry.name.GetIdentifierName();
		string schema;
		string reason;
		if (entry.type == CatalogType::SCHEMA_ENTRY) {
			auto schema_path = entry.Cast<SchemaCatalogEntry>().GetSchemaPath();
			if (IsMainSchema(schema_path)) {
				// always exists, and can be empty
				return;
			}
			if (!TryGetSchema(schema_path, schema, reason)) {
				report.WarnSkipped("schema", name, reason);
				return;
			}
			schemas.push_back(std::move(schema));
			return;
		}
		auto schema_path = entry.ParentSchema().GetSchemaPath();
		auto label = IsMainSchema(schema_path) ? name : schema_path.back().GetIdentifierName() + "." + name;
		if (!TryGetSchema(schema_path, schema, reason)) {
			// reported with the schema
			return;
		}
		switch (entry.type) {
		case CatalogType::TABLE_ENTRY: {
			auto &table = entry.Cast<TableCatalogEntry>();
			tables.emplace_back(table, std::move(schema), std::move(label));
			table.ScanTriggers(source.GetCatalogTransaction(context), [&](CatalogEntry &trigger) {
				report.WarnSkipped("trigger", trigger.name.GetIdentifierName(), "DuckDB triggers cannot be copied");
			});
			break;
		}
		case CatalogType::VIEW_ENTRY:
			views.emplace_back(entry.Cast<ViewCatalogEntry>(), std::move(schema), std::move(label));
			break;
		case CatalogType::INDEX_ENTRY:
			indexes.emplace_back(entry.Cast<IndexCatalogEntry>(), std::move(schema), std::move(label));
			break;
		case CatalogType::SEQUENCE_ENTRY:
			sequences.emplace_back(entry.Cast<SequenceCatalogEntry>(), std::move(schema), std::move(label));
			break;
		case CatalogType::TYPE_ENTRY:
			types.emplace_back(entry.Cast<TypeCatalogEntry>(), std::move(schema), std::move(label));
			break;
		case CatalogType::MACRO_ENTRY:
		case CatalogType::TABLE_MACRO_ENTRY:
			report.WarnSkipped("macro", label, "DuckDB macros cannot be copied");
			break;
		default:
			report.WarnSkipped(StringUtil::Lower(CatalogTypeToString(entry.type)), label,
			                   "it cannot be stored in Postgres");
			break;
		}
	}

private:
	Identifier main_schema;
};

//===--------------------------------------------------------------------===//
// Types (DuckDB to Postgres)
//===--------------------------------------------------------------------===//
//! A user-defined type that was created in Postgres. The columns of DuckDB do not have the name of their type, so it is
//! found by its values or fields
struct CreatedType {
	LogicalType type;
	string schema;
	string sql;
};

class PostgresTypeMapper {
public:
	vector<CreatedType> created_types;
	bool has_geometry = false;

public:
	//! The type of a column in Postgres, sets the reason if the values are copied as text
	string GetType(const LogicalType &type, const string &schema, string &text_reason) const {
		switch (type.id()) {
		case LogicalTypeId::BOOLEAN:
			return "BOOLEAN";
		case LogicalTypeId::TINYINT:
		case LogicalTypeId::UTINYINT:
		case LogicalTypeId::SMALLINT:
			return "SMALLINT";
		case LogicalTypeId::USMALLINT:
		case LogicalTypeId::INTEGER:
			return "INTEGER";
		case LogicalTypeId::UINTEGER:
		case LogicalTypeId::BIGINT:
			return "BIGINT";
		case LogicalTypeId::UBIGINT:
			return "NUMERIC(20, 0)";
		case LogicalTypeId::HUGEINT:
		case LogicalTypeId::UHUGEINT:
			return "NUMERIC(39, 0)";
		case LogicalTypeId::BIGNUM:
			return "NUMERIC";
		case LogicalTypeId::DECIMAL:
			return StringUtil::Format("NUMERIC(%d, %d)", DecimalType::GetWidth(type), DecimalType::GetScale(type));
		case LogicalTypeId::FLOAT:
			return "REAL";
		case LogicalTypeId::DOUBLE:
			return "DOUBLE PRECISION";
		case LogicalTypeId::VARCHAR:
			return type.IsJSONType() ? "JSON" : "TEXT";
		case LogicalTypeId::BLOB:
			return "BYTEA";
		case LogicalTypeId::BIT:
			return "BIT VARYING";
		case LogicalTypeId::UUID:
			return "UUID";
		case LogicalTypeId::DATE:
			return "DATE";
		case LogicalTypeId::TIME:
		case LogicalTypeId::TIME_NS:
			return "TIME";
		case LogicalTypeId::TIME_TZ:
			return "TIMETZ";
		case LogicalTypeId::TIMESTAMP_SEC:
		case LogicalTypeId::TIMESTAMP_MS:
		case LogicalTypeId::TIMESTAMP:
		case LogicalTypeId::TIMESTAMP_NS:
			return "TIMESTAMP";
		case LogicalTypeId::TIMESTAMP_TZ:
		case LogicalTypeId::TIMESTAMP_TZ_NS:
			return "TIMESTAMPTZ";
		case LogicalTypeId::INTERVAL:
			return "INTERVAL";
		case LogicalTypeId::GEOMETRY:
			if (has_geometry) {
				auto result = PostgresUtils::TypeToString(type);
				return StringUtil::StartsWith(result, "geometry(") ? result : "GEOMETRY";
			}
			text_reason = "the PostGIS extension is not available";
			return "TEXT";
		case LogicalTypeId::LIST:
			return GetType(ListType::GetChildType(type), schema, text_reason) + "[]";
		case LogicalTypeId::ARRAY:
			return GetType(ArrayType::GetChildType(type), schema, text_reason) + "[]";
		case LogicalTypeId::ENUM:
		case LogicalTypeId::STRUCT: {
			auto user_type = FindType(type, schema);
			if (user_type) {
				return user_type->sql;
			}
			text_reason = type.id() == LogicalTypeId::ENUM ? "no copied ENUM type has the same values"
			                                               : "no copied STRUCT type has the same fields";
			return "TEXT";
		}
		default:
			text_reason = StringUtil::Format("Postgres does not have the type %s", LogicalTypeIdToString(type.id()));
			return "TEXT";
		}
	}

	//! Writes a value of a column, an empty string if there is no literal for it
	string WriteValue(const Value &value, const string &schema) const {
		if (value.IsNull()) {
			return "NULL";
		}
		string text_reason;
		auto &type = value.type();
		auto type_sql = GetType(type, schema, text_reason);
		string result;
		switch (type.id()) {
		case LogicalTypeId::LIST:
		case LogicalTypeId::ARRAY: {
			auto &children =
			    type.id() == LogicalTypeId::LIST ? ListValue::GetChildren(value) : ArrayValue::GetChildren(value);
			for (auto &child : children) {
				result += (result.empty() ? "" : ", ") + WriteValue(child, schema);
			}
			return "ARRAY[" + result + "]::" + type_sql;
		}
		case LogicalTypeId::STRUCT:
			if (text_reason.empty()) {
				for (auto &child : StructValue::GetChildren(value)) {
					result += (result.empty() ? "" : ", ") + WriteValue(child, schema);
				}
				return "ROW(" + result + ")::" + type_sql;
			}
			break;
		case LogicalTypeId::BLOB: {
			static constexpr const char *HEX_TABLE = "0123456789abcdef";
			result = "\\x";
			for (auto c : StringValue::Get(value)) {
				auto byte = static_cast<unsigned char>(c);
				result += HEX_TABLE[byte >> 4];
				result += HEX_TABLE[byte & 0x0F];
			}
			return PostgresUtils::WriteLiteral(result) + "::BYTEA";
		}
		default:
			break;
		}
		return PostgresUtils::WriteLiteral(value.ToString()) + "::" + type_sql;
	}

private:
	optional_ptr<const CreatedType> FindType(const LogicalType &type, const string &schema) const {
		optional_ptr<const CreatedType> result;
		for (auto &created : created_types) {
			if (created.type != type) {
				continue;
			}
			if (created.schema == schema) {
				return created;
			}
			if (!result) {
				result = created;
			}
		}
		return result;
	}
};

//! The type in which the values of a column are sent to Postgres. The columns are read with a type that can lose
//! digits: NUMERIC(39, 0) as DOUBLE. The values of these are sent as text.
static LogicalType GetTransferType(const LogicalType &type, const PostgresType &postgres_type) {
	switch (postgres_type.info) {
	case PostgresTypeAnnotation::NUMERIC_AS_DOUBLE:
	case PostgresTypeAnnotation::CAST_TO_VARCHAR:
		return LogicalType::VARCHAR;
	default:
		break;
	}
	if (type.id() == LogicalTypeId::LIST && postgres_type.children.size() == 1) {
		return LogicalType::LIST(GetTransferType(ListType::GetChildType(type), postgres_type.children[0]));
	}
	if (type.id() == LogicalTypeId::STRUCT && postgres_type.children.size() == StructType::GetChildCount(type)) {
		child_list_t<LogicalType> children;
		for (idx_t i = 0; i < postgres_type.children.size(); i++) {
			children.emplace_back(StructType::GetChildName(type, i),
			                      GetTransferType(StructType::GetChildType(type, i), postgres_type.children[i]));
		}
		return LogicalType::STRUCT(std::move(children));
	}
	return type;
}

//===--------------------------------------------------------------------===//
// Expressions (DuckDB to Postgres)
//===--------------------------------------------------------------------===//
//! The kinds of values for which Postgres computes the same results as DuckDB
enum class PortableKind : uint8_t { NOT_PORTABLE, NULL_VALUE, BOOLEAN, INTEGER, NUMBER, TEXT, TIMESTAMP };

//! Writes the conditions and values for which Postgres computes exactly what DuckDB does. Postgres also accepts
//! expressions that it computes differently, e.g. it truncates the result of a division of integers.
class PortableExpressionWriter {
public:
	PortableExpressionWriter(ClientContext &context, const ColumnList &columns) : context(context), columns(columns) {
	}

	//! Writes a condition, returns false if it is not portable
	bool TryWriteCondition(const ParsedExpression &expr, string &sql) const {
		switch (expr.GetExpressionClass()) {
		case ExpressionClass::CONJUNCTION: {
			auto separator = expr.GetExpressionType() == ExpressionType::CONJUNCTION_AND ? " AND " : " OR ";
			string result;
			for (auto &child : expr.Cast<ConjunctionExpression>().GetChildren()) {
				string child_sql;
				if (!TryWriteCondition(*child, child_sql)) {
					return false;
				}
				result += (result.empty() ? "" : separator) + child_sql;
			}
			sql = "(" + result + ")";
			return true;
		}
		case ExpressionClass::COMPARISON: {
			auto &comparison = expr.Cast<ComparisonExpression>();
			string op;
			bool is_ordering = true;
			switch (expr.GetExpressionType()) {
			case ExpressionType::COMPARE_EQUAL:
				op = " = ";
				is_ordering = false;
				break;
			case ExpressionType::COMPARE_NOTEQUAL:
				op = " <> ";
				is_ordering = false;
				break;
			case ExpressionType::COMPARE_LESSTHAN:
				op = " < ";
				break;
			case ExpressionType::COMPARE_GREATERTHAN:
				op = " > ";
				break;
			case ExpressionType::COMPARE_LESSTHANOREQUALTO:
				op = " <= ";
				break;
			case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
				op = " >= ";
				break;
			default:
				return false;
			}
			vector<string> operands;
			if (!TryWriteOperands({comparison.Left(), comparison.Right()}, is_ordering, operands)) {
				return false;
			}
			sql = "(" + operands[0] + op + operands[1] + ")";
			return true;
		}
		case ExpressionClass::BETWEEN: {
			auto &between = expr.Cast<BetweenExpression>();
			vector<string> operands;
			if (!TryWriteOperands({between.Input(), between.LowerBound(), between.UpperBound()}, true, operands)) {
				return false;
			}
			sql = "(" + operands[0] + " BETWEEN " + operands[1] + " AND " + operands[2] + ")";
			return true;
		}
		case ExpressionClass::OPERATOR:
			return TryWriteOperator(expr.Cast<OperatorExpression>(), sql);
		case ExpressionClass::FUNCTION: {
			// a LIKE with a constant pattern: DuckDB does not have an escape character by default
			auto &function = expr.Cast<FunctionExpression>();
			auto &name = function.FunctionName().GetIdentifierName();
			auto &arguments = function.GetArguments();
			if ((name != "~~" && name != "!~~") || arguments.size() != 2) {
				return false;
			}
			auto &pattern = arguments[1].GetExpression();
			string value_sql, pattern_sql;
			if (Write(arguments[0].GetExpression(), value_sql) != PortableKind::TEXT ||
			    pattern.GetExpressionClass() != ExpressionClass::CONSTANT ||
			    Write(pattern, pattern_sql) != PortableKind::TEXT) {
				return false;
			}
			sql = "(" + value_sql + (name == "~~" ? " LIKE " : " NOT LIKE ") + pattern_sql + " ESCAPE '')";
			return true;
		}
		default:
			return Write(expr, sql) == PortableKind::BOOLEAN;
		}
	}

	//! Writes a value, returns NOT_PORTABLE unless Postgres computes the same value
	PortableKind Write(const ParsedExpression &expr, string &sql) const {
		switch (expr.GetExpressionClass()) {
		case ExpressionClass::COLUMN_REF: {
			auto &name = expr.Cast<ColumnRefExpression>().GetColumnName();
			if (!columns.ColumnExists(name)) {
				return PortableKind::NOT_PORTABLE;
			}
			auto &column = columns.GetColumn(name);
			sql = PostgresUtils::WriteIdentifier(column.Name().GetIdentifierName());
			return GetTypeKind(column.Type());
		}
		case ExpressionClass::CONSTANT:
			return WriteConstant(expr.Cast<ConstantExpression>().GetLiteral().ToValue(), sql);
		case ExpressionClass::CAST: {
			// e.g. DATE '2020-01-02', which is evaluated before it is written
			auto &cast = expr.Cast<CastExpression>();
			if (cast.IsTryCast() || cast.Child().GetExpressionClass() != ExpressionClass::CONSTANT) {
				return PortableKind::NOT_PORTABLE;
			}
			auto type = PostgresCapabilities::ResolveType(cast.TargetType());
			auto value = cast.Child().Cast<ConstantExpression>().GetLiteral().ToValue();
			if (type.id() == LogicalTypeId::INVALID) {
				return PortableKind::NOT_PORTABLE;
			}
			auto result = value.TryCastAs(context, type);
			return result ? WriteConstant(*result, sql) : PortableKind::NOT_PORTABLE;
		}
		case ExpressionClass::FUNCTION: {
			auto &function = expr.Cast<FunctionExpression>();
			auto &name = function.FunctionName().GetIdentifierName();
			auto &arguments = function.GetArguments();
			if ((name == "length" || name == "len" || name == "strlen") && arguments.size() == 1) {
				string argument;
				if (Write(arguments[0].GetExpression(), argument) != PortableKind::TEXT) {
					return PortableKind::NOT_PORTABLE;
				}
				sql = (name == "strlen" ? "octet_length(" : "length(") + argument + ")";
				return PortableKind::INTEGER;
			}
			if ((name != "+" && name != "-" && name != "*") || arguments.empty() || arguments.size() > 2) {
				return PortableKind::NOT_PORTABLE;
			}
			vector<string> operands;
			for (auto &argument : arguments) {
				string operand;
				if (Write(argument.GetExpression(), operand) != PortableKind::INTEGER) {
					return PortableKind::NOT_PORTABLE;
				}
				operands.push_back(std::move(operand));
			}
			sql = operands.size() == 1 ? "(" + name + " " + operands[0] + ")"
			                           : "(" + operands[0] + " " + name + " " + operands[1] + ")";
			return PortableKind::INTEGER;
		}
		default:
			return PortableKind::NOT_PORTABLE;
		}
	}

private:
	static PortableKind GetTypeKind(const LogicalType &type) {
		switch (type.id()) {
		case LogicalTypeId::BOOLEAN:
			return PortableKind::BOOLEAN;
		case LogicalTypeId::TINYINT:
		case LogicalTypeId::SMALLINT:
		case LogicalTypeId::INTEGER:
		case LogicalTypeId::BIGINT:
			return PortableKind::INTEGER;
		case LogicalTypeId::UTINYINT:
		case LogicalTypeId::USMALLINT:
		case LogicalTypeId::UINTEGER:
		case LogicalTypeId::UBIGINT:
		case LogicalTypeId::HUGEINT:
			// arithmetics overflow at other values
		case LogicalTypeId::DECIMAL:
		case LogicalTypeId::DOUBLE:
			return PortableKind::NUMBER;
		case LogicalTypeId::DATE:
		case LogicalTypeId::TIMESTAMP:
			return PortableKind::TIMESTAMP;
		case LogicalTypeId::VARCHAR:
			// a collation of the column is not copied
			return type.IsJSONType() || !StringType::GetCollation(type).empty() ? PortableKind::NOT_PORTABLE
			                                                                    : PortableKind::TEXT;
		default:
			return PortableKind::NOT_PORTABLE;
		}
	}

	static PortableKind WriteConstant(const Value &value, string &sql) {
		if (value.IsNull()) {
			sql = "NULL";
			return PortableKind::NULL_VALUE;
		}
		auto kind = GetTypeKind(value.type());
		switch (kind) {
		case PortableKind::BOOLEAN:
			sql = value.ToString();
			break;
		case PortableKind::INTEGER:
			sql = value.ToString();
			if (sql[0] == '-') {
				sql = "(" + sql + ")";
			}
			break;
		case PortableKind::NUMBER:
			sql = PostgresUtils::WriteLiteral(value.ToString()) +
			      (value.type().id() == LogicalTypeId::DOUBLE ? "::DOUBLE PRECISION" : "::NUMERIC");
			break;
		case PortableKind::TIMESTAMP:
			if (value.type().id() == LogicalTypeId::DATE ? !Value::IsFinite(value.GetValue<date_t>())
			                                             : !Value::IsFinite(value.GetValue<timestamp_t>())) {
				return PortableKind::NOT_PORTABLE;
			}
			sql = PostgresUtils::WriteLiteral(value.ToString()) + "::" + value.type().ToString();
			break;
		case PortableKind::TEXT:
			sql = PostgresUtils::WriteLiteral(value.ToString()) + "::TEXT";
			break;
		default:
			break;
		}
		return kind;
	}

	//! Writes values that are compared: these must have types that both databases compare in the same way
	bool TryWriteOperands(const vector<const_reference<ParsedExpression>> &operands, bool is_ordering,
	                      vector<string> &result) const {
		auto common_kind = PortableKind::NULL_VALUE;
		for (auto &operand : operands) {
			string sql;
			auto kind = Write(operand.get(), sql);
			if (kind == PortableKind::NOT_PORTABLE) {
				return false;
			}
			if (kind == PortableKind::INTEGER) {
				kind = PortableKind::NUMBER;
			}
			if (kind == PortableKind::TEXT && is_ordering) {
				// DuckDB compares the bytes
				sql = "(" + sql + " COLLATE \"C\")";
			}
			result.push_back(std::move(sql));
			if (kind == PortableKind::NULL_VALUE) {
				continue;
			}
			if (common_kind != PortableKind::NULL_VALUE && common_kind != kind) {
				return false;
			}
			common_kind = kind;
		}
		return true;
	}

	bool TryWriteOperator(const OperatorExpression &expr, string &sql) const {
		auto &children = expr.GetChildren();
		switch (expr.GetExpressionType()) {
		case ExpressionType::OPERATOR_NOT: {
			string child_sql;
			if (!TryWriteCondition(*children[0], child_sql)) {
				return false;
			}
			sql = "(NOT " + child_sql + ")";
			return true;
		}
		case ExpressionType::OPERATOR_IS_NULL:
		case ExpressionType::OPERATOR_IS_NOT_NULL: {
			if (children[0]->GetExpressionClass() != ExpressionClass::COLUMN_REF) {
				return false;
			}
			auto &name = children[0]->Cast<ColumnRefExpression>().GetColumnName();
			if (!columns.ColumnExists(name) || columns.GetColumn(name).Type().id() == LogicalTypeId::STRUCT) {
				// a composite value IS NULL in Postgres when all of its fields are
				return false;
			}
			sql = "(" + PostgresUtils::WriteIdentifier(columns.GetColumn(name).Name().GetIdentifierName()) +
			      (expr.GetExpressionType() == ExpressionType::OPERATOR_IS_NULL ? " IS NULL)" : " IS NOT NULL)");
			return true;
		}
		case ExpressionType::COMPARE_IN:
		case ExpressionType::COMPARE_NOT_IN: {
			vector<const_reference<ParsedExpression>> operands;
			for (auto &child : children) {
				operands.push_back(*child);
			}
			vector<string> values;
			if (operands.size() < 2 || !TryWriteOperands(operands, false, values)) {
				return false;
			}
			auto input = values[0];
			values.erase(values.begin());
			sql = "(" + input + (expr.GetExpressionType() == ExpressionType::COMPARE_IN ? " IN (" : " NOT IN (") +
			      StringUtil::Join(values, ", ") + "))";
			return true;
		}
		default:
			return false;
		}
	}

private:
	ClientContext &context;
	const ColumnList &columns;
};

//===--------------------------------------------------------------------===//
// Copy into Postgres
//===--------------------------------------------------------------------===//
class CopySchemaToPostgres {
public:
	CopySchemaToPostgres(ClientContext &context, CopyToPostgresSource &source)
	    : context(context), source(source), report(source.report), target(source.target),
	      connection(PostgresTransaction::Get(context, target).GetConnection(context)),
	      capabilities(target.GetCapabilities(context, connection)) {
	}

	void Copy() {
		// DDL statements are part of the transaction in Postgres: nothing remains if there is an error
		CheckNames();
		for (auto &schema : missing_schemas) {
			connection.Execute(context, "CREATE SCHEMA " + PostgresUtils::WriteIdentifier(schema));
		}
		CopyTypes();
		for (auto &sequence : source.sequences) {
			CopySequence(sequence);
		}
		for (auto &table : source.tables) {
			CopyTable(table);
		}
		for (auto &index : source.indexes) {
			CopyIndex(index);
		}
		// Postgres chooses the names of the constraints: after the indexes, which have names
		for (auto &constraint : constraints) {
			AddConstraint(constraint);
		}
		for (auto &constraint : foreign_keys) {
			AddConstraint(constraint);
		}
		// the tables are read as Postgres has created them
		target.ClearCache();
		CopyViews();
		target.ClearCache();
	}

private:
	//! A constraint that is added after all tables are created
	struct PendingConstraint {
		string table_label;
		//! The name of the referenced table, empty if there is none
		string referenced_table;
		string description;
		string sql;
	};

	//! Longer names are truncated by Postgres
	static bool IsNameTooLong(const string &name) {
		static constexpr idx_t MAX_NAME_LENGTH = 63;
		return name.size() > MAX_NAME_LENGTH;
	}
	static string WriteName(const string &schema, const string &name) {
		return PostgresUtils::WriteIdentifier(schema) + "." + PostgresUtils::WriteIdentifier(name);
	}
	static string WriteColumns(const vector<string> &columns) {
		string result;
		for (auto &column : columns) {
			result += (result.empty() ? "" : ", ") + PostgresUtils::WriteIdentifier(column);
		}
		return "(" + result + ")";
	}

	//! Runs a statement, returns false if Postgres does not accept it. The transaction can be used in both cases
	bool TryExecute(const string &sql, string &reason) {
		static const string ERROR_PREFIX = "ERROR:";
		unordered_map<string, string> error_info;
		string message;
		// not sent with the statement: Postgres does not execute any of the statements if there is a syntax error
		connection.Execute(context, "SAVEPOINT duckdb_copy_database");
		auto result = connection.TryQuery(context, sql + ";\nRELEASE SAVEPOINT duckdb_copy_database", message,
		                                  PostgresParameters(), 0, error_info);
		if (result) {
			return true;
		}
		auto sqlstate = error_info.find("sqlstate");
		if (sqlstate == error_info.end() || IsServerError(sqlstate->second)) {
			throw IOException("Failed to run query: %s", message);
		}
		connection.Execute(context, "ROLLBACK TO SAVEPOINT duckdb_copy_database;\n"
		                            "RELEASE SAVEPOINT duckdb_copy_database");
		auto error_start = message.find(ERROR_PREFIX);
		if (error_start != string::npos) {
			message = message.substr(error_start + ERROR_PREFIX.size());
		}
		reason = message.substr(0, message.find('\n'));
		StringUtil::Trim(reason);
		return false;
	}

	void WriteComment(const string &object, const Value &comment, const string &description) {
		if (comment.IsNull() || comment.ToString().empty()) {
			return;
		}
		string reason;
		if (!TryExecute("COMMENT ON " + object + " IS " + PostgresUtils::WriteLiteral(comment.ToString()), reason)) {
			report.Warn(StringUtil::Format("%s is copied without its comment: %s", description, reason));
		}
	}

	void CheckNames() {
		unordered_set<string> schemas;
		auto result = connection.Query(context, "SELECT nspname FROM pg_catalog.pg_namespace");
		for (idx_t row = 0; row < result->Count(); row++) {
			schemas.insert(result->GetString(row, 0));
		}
		auto add_schema = [&](const string &schema) {
			if (schemas.insert(schema).second) {
				missing_schemas.push_back(schema);
			}
		};
		for (auto &schema : source.schemas) {
			add_schema(schema);
		}
		for (auto &table : source.tables) {
			add_schema(table.schema);
		}
		for (auto &view : source.views) {
			add_schema(view.schema);
		}
		for (auto &sequence : source.sequences) {
			add_schema(sequence.schema);
		}
		for (auto &type : source.types) {
			add_schema(type.schema);
		}
		unordered_set<string> existing;
		result = connection.Query(
		    context, "SELECT n.nspname, c.relname FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON "
		             "n.oid = c.relnamespace WHERE n.nspname <> 'information_schema' AND n.nspname !~ '^pg_' "
		             "UNION SELECT n.nspname, t.typname FROM pg_catalog.pg_type t JOIN pg_catalog.pg_namespace n ON "
		             "n.oid = t.typnamespace WHERE n.nspname <> 'information_schema' AND n.nspname !~ '^pg_'");
		for (idx_t row = 0; row < result->Count(); row++) {
			existing.insert(WriteName(result->GetString(row, 0), result->GetString(row, 1)));
		}
		for (auto &table : source.tables) {
			CheckName(existing, "table", table.schema, table.Name());
		}
		for (auto &view : source.views) {
			CheckName(existing, "view", view.schema, view.Name());
		}
		for (auto &sequence : source.sequences) {
			CheckName(existing, "sequence", sequence.schema, sequence.Name());
		}
		for (auto &type : source.types) {
			CheckName(existing, "type", type.schema, type.Name());
		}
		result = connection.Query(context, "SELECT to_regtype('geometry') IS NOT NULL");
		types.has_geometry = result->GetBool(0, 0);
	}

	static void CheckName(const unordered_set<string> &existing, const string &type, const string &schema,
	                      const string &name) {
		if (existing.count(WriteName(schema, name)) > 0) {
			throw CatalogException("Cannot copy %s \"%s\": the target Postgres schema \"%s\" has an object with this "
			                       "name",
			                       type, name, schema);
		}
	}

	//===--------------------------------------------------------------------===//
	// Types and Sequences
	//===--------------------------------------------------------------------===//
	static bool ContainsType(const LogicalType &type, const LogicalType &other) {
		switch (type.id()) {
		case LogicalTypeId::STRUCT:
			for (auto &child : StructType::GetChildTypes(type)) {
				if (child.second == other || ContainsType(child.second, other)) {
					return true;
				}
			}
			return false;
		case LogicalTypeId::LIST:
			return ListType::GetChildType(type) == other || ContainsType(ListType::GetChildType(type), other);
		case LogicalTypeId::ARRAY:
			return ArrayType::GetChildType(type) == other || ContainsType(ArrayType::GetChildType(type), other);
		default:
			return false;
		}
	}

	//! Copies a type after the types that it uses
	void CopyTypes() {
		vector<const_reference<CopyEntry<TypeCatalogEntry>>> pending;
		for (auto &type : source.types) {
			pending.push_back(type);
		}
		while (!pending.empty()) {
			for (idx_t i = 0; i < pending.size(); i++) {
				auto &type = pending[i].get().entry.user_type;
				bool uses_pending_type = false;
				for (auto &other : pending) {
					uses_pending_type = uses_pending_type || ContainsType(type, other.get().entry.user_type);
				}
				if (uses_pending_type) {
					continue;
				}
				CopyType(pending[i].get());
				pending.erase_at(i);
				break;
			}
		}
	}

	void CopyType(const CopyEntry<TypeCatalogEntry> &entry) {
		auto &type = entry.entry.user_type;
		string reason;
		auto name = WriteName(entry.schema, entry.Name());
		string sql = "CREATE TYPE " + name + " AS ";
		if (IsNameTooLong(entry.Name())) {
			report.WarnSkipped("type", entry.label, "its name is too long");
			return;
		}
		switch (type.id()) {
		case LogicalTypeId::ENUM: {
			vector<string> values;
			for (idx_t i = 0; i < EnumType::GetSize(type); i++) {
				values.push_back(EnumType::GetString(type, i).GetString());
			}
			sql += "ENUM (" + PostgresUtils::WriteLiteralsCommaSeparated(values) + ")";
			break;
		}
		case LogicalTypeId::STRUCT: {
			string fields;
			for (idx_t i = 0; i < StructType::GetChildCount(type); i++) {
				string text_reason;
				auto &field_name = StructType::GetChildName(type, i).GetIdentifierName();
				if (field_name.empty() || IsNameTooLong(field_name)) {
					report.WarnSkipped("type", entry.label, "a field does not have a name that Postgres supports");
					return;
				}
				fields += (fields.empty() ? "" : ", ") + PostgresUtils::WriteIdentifier(field_name) + " " +
				          types.GetType(StructType::GetChildType(type, i), entry.schema, text_reason);
				if (!text_reason.empty()) {
					report.Warn(StringUtil::Format("field \"%s\" of type \"%s\" is copied as TEXT: %s", field_name,
					                               entry.label, text_reason));
				}
			}
			sql += "(" + fields + ")";
			break;
		}
		default:
			report.WarnSkipped("type", entry.label,
			                   StringUtil::Format("it is an alias, its columns are copied with the type %s",
			                                      LogicalTypeIdToString(type.id())));
			return;
		}
		if (!TryExecute(sql, reason)) {
			report.WarnSkipped("type", entry.label, reason);
			return;
		}
		CreatedType created;
		created.type = type;
		created.schema = entry.schema;
		created.sql = name;
		types.created_types.push_back(std::move(created));
		WriteComment("TYPE " + name, entry.entry.comment, StringUtil::Format("type \"%s\"", entry.label));
	}

	void CopySequence(const CopyEntry<SequenceCatalogEntry> &entry) {
		auto data = entry.entry.GetData();
		auto name = WriteName(entry.schema, entry.Name());
		if (IsNameTooLong(entry.Name())) {
			report.WarnSkipped("sequence", entry.label, "its name is too long");
			return;
		}
		auto start = data.start_value;
		if (start < data.min_value || start > data.max_value) {
			// the counter of a sequence without more values
			start = data.increment > 0 ? data.min_value : data.max_value;
		}
		auto sql =
		    StringUtil::Format("CREATE SEQUENCE %s INCREMENT BY %lld MINVALUE %lld MAXVALUE %lld START WITH %lld%s",
		                       name, data.increment, data.min_value, data.max_value, start, data.cycle ? " CYCLE" : "");
		string reason;
		if (!TryExecute(sql, reason)) {
			report.WarnSkipped("sequence", entry.label, reason);
			return;
		}
		auto literal = PostgresUtils::WriteLiteral(name) + "::regclass";
		if (data.last_value) {
			connection.Execute(context, StringUtil::Format("SELECT pg_catalog.setval(%s, %lld, true)", literal,
			                                               data.last_value.value()));
		} else if (data.counter != start && data.counter >= data.min_value && data.counter <= data.max_value) {
			connection.Execute(context,
			                   StringUtil::Format("SELECT pg_catalog.setval(%s, %lld, false)", literal, data.counter));
		}
		sequences.insert(name);
		WriteComment("SEQUENCE " + name, entry.entry.comment, StringUtil::Format("sequence \"%s\"", entry.label));
	}

	//===--------------------------------------------------------------------===//
	// Tables
	//===--------------------------------------------------------------------===//
	static vector<string> GetUniqueColumns(const UniqueConstraint &constraint, const ColumnList &columns) {
		if (constraint.HasIndex()) {
			return {columns.GetColumn(constraint.GetIndex()).Name().GetIdentifierName()};
		}
		// as the columns of the table write them: the case is significant in Postgres
		return GetColumnNames(constraint.GetColumnNames(), columns);
	}

	static vector<string> GetColumnNames(const vector<Identifier> &names, const ColumnList &columns) {
		vector<string> result;
		for (auto &name : names) {
			result.push_back(columns.ColumnExists(name) ? columns.GetColumn(name).Name().GetIdentifierName()
			                                            : name.GetIdentifierName());
		}
		return result;
	}

	static bool IsReferencingKey(const ForeignKeyConstraint &constraint) {
		// the other type is the referenced side, which the referencing table creates
		return constraint.info.type != ForeignKeyType::FK_TYPE_PRIMARY_KEY_TABLE;
	}

	optional_ptr<const CopyEntry<TableCatalogEntry>> FindTable(const string &schema, const Identifier &name) {
		for (auto &table : source.tables) {
			if (table.schema == schema && table.entry.name == name) {
				return table;
			}
		}
		return nullptr;
	}

	//! Writes the default value of a column, sets the reason if it is not copied
	string WriteDefault(const ColumnDefinition &column, SchemaCatalogEntry &table_schema, const string &schema,
	                    string &reason) {
		auto &default_value = column.DefaultValue();
		auto type_id = column.Type().id();
		auto function = StringUtil::Lower(StringUtil::Replace(default_value.ToString(), "()", ""));
		bool is_timestamp = type_id == LogicalTypeId::TIMESTAMP || type_id == LogicalTypeId::TIMESTAMP_TZ ||
		                    type_id == LogicalTypeId::TIMESTAMP_SEC || type_id == LogicalTypeId::TIMESTAMP_MS ||
		                    type_id == LogicalTypeId::TIMESTAMP_NS;
		if (is_timestamp && (function == "current_timestamp" || function == "now" ||
		                     function == "get_current_timestamp" || function == "transaction_timestamp")) {
			return "CURRENT_TIMESTAMP";
		}
		if (type_id == LogicalTypeId::DATE && (function == "current_date" || function == "today")) {
			return "CURRENT_DATE";
		}
		if (type_id == LogicalTypeId::UUID &&
		    (function == "uuid" || function == "gen_random_uuid" || function == "uuidv4") &&
		    target.GetPostgresVersion() >= PostgresVersion(13, 0)) {
			return "gen_random_uuid()";
		}
		string sequence;
		if (TryGetSequence(default_value, table_schema, sequence, reason)) {
			return reason.empty() ? StringUtil::Format("nextval(%s::regclass)", PostgresUtils::WriteLiteral(sequence))
			                      : string();
		}
		Value value;
		try {
			auto binder = Binder::CreateBinder(context);
			ConstantBinder constant_binder(*binder, context, "DEFAULT value");
			constant_binder.target_type = column.Type();
			auto bound = constant_binder.Bind(default_value);
			// functions that depend on the query or the session (e.g. now()) are constants after binding, but
			// require a rebind
			if (!bound->IsFoldable() || !bound->IsConsistent() ||
			    binder->GetStatementProperties().always_require_rebind) {
				reason = StringUtil::Format("%s is not a constant", default_value.ToString());
				return string();
			}
			value = ExpressionExecutor::EvaluateScalar(context, *bound).CastAs(context, column.Type());
		} catch (std::exception &ex) {
			reason = GetSkipReason(ex);
			return string();
		}
		return value.IsNull() ? string() : types.WriteValue(value, schema);
	}

	//! Whether this is nextval('sequence'), sets the reason if the sequence is not copied
	bool TryGetSequence(const ParsedExpression &expr, SchemaCatalogEntry &table_schema, string &result,
	                    string &reason) {
		if (expr.GetExpressionClass() == ExpressionClass::CAST) {
			// binding the table adds a cast to the type of the column
			return TryGetSequence(expr.Cast<CastExpression>().Child(), table_schema, result, reason);
		}
		if (expr.GetExpressionClass() != ExpressionClass::FUNCTION) {
			return false;
		}
		auto &function = expr.Cast<FunctionExpression>();
		if (function.FunctionName() != Identifier("nextval") || function.GetArguments().size() != 1) {
			return false;
		}
		auto &argument = function.GetArguments()[0].GetExpression();
		if (argument.GetExpressionClass() != ExpressionClass::CONSTANT) {
			return false;
		}
		auto text = argument.Cast<ConstantExpression>().GetLiteral().ToValue().ToString();
		auto name = QualifiedName::Parse(text);
		for (auto &entry : source.sequences) {
			auto &schema = entry.entry.ParentSchema();
			bool same_schema = name.Schema().empty() || name.Schema() == source.source.GetName()
			                       ? &schema == &table_schema || source.IsMainSchema(schema.GetSchemaPath())
			                       : schema.name == name.Schema();
			if (entry.entry.name != name.Name() || !same_schema) {
				continue;
			}
			auto key = WriteName(entry.schema, entry.Name());
			if (sequences.count(key) == 0) {
				continue;
			}
			result = std::move(key);
			if (&schema == &table_schema) {
				return true;
			}
		}
		if (result.empty()) {
			reason = StringUtil::Format("the sequence \"%s\" is not copied", text);
		}
		return true;
	}

	void CopyTable(const CopyEntry<TableCatalogEntry> &table) {
		auto &name = table.Name();
		auto table_name = WriteName(table.schema, name);
		auto &columns = table.entry.GetColumns();
		if (IsNameTooLong(name)) {
			report.WarnSkipped("table", table.label, "its name is too long");
			return;
		}
		logical_index_set_t not_null_columns;
		vector<PendingConstraint> table_constraints, table_foreign_keys;
		vector<string> warnings;
		auto alter_sql = "ALTER TABLE " + table_name + " ADD ";
		for (auto &constraint : table.entry.GetConstraints()) {
			PendingConstraint pending;
			pending.table_label = table.label;
			pending.description = constraint->ToString();
			switch (constraint->type) {
			case ConstraintType::NOT_NULL:
				not_null_columns.insert(constraint->Cast<NotNullConstraint>().index);
				break;
			case ConstraintType::UNIQUE: {
				auto &unique = constraint->Cast<UniqueConstraint>();
				pending.description = (unique.IsPrimaryKey() ? "PRIMARY KEY" : "UNIQUE") +
				                      WriteColumns(GetUniqueColumns(unique, columns));
				pending.sql = alter_sql + pending.description;
				table_constraints.push_back(std::move(pending));
				break;
			}
			case ConstraintType::CHECK: {
				PortableExpressionWriter writer(context, columns);
				string condition;
				if (!writer.TryWriteCondition(*constraint->Cast<CheckConstraint>().expression, condition)) {
					warnings.push_back(GetConstraintWarning(pending, "Postgres can evaluate it differently"));
					break;
				}
				pending.sql = alter_sql + "CHECK (" + condition + ")";
				table_constraints.push_back(std::move(pending));
				break;
			}
			case ConstraintType::FOREIGN_KEY: {
				auto &foreign_key = constraint->Cast<ForeignKeyConstraint>();
				if (!IsReferencingKey(foreign_key)) {
					break;
				}
				auto referenced = FindTable(table.schema, foreign_key.info.table);
				if (!referenced) {
					warnings.push_back(GetConstraintWarning(pending, "the referenced table is not copied"));
					break;
				}
				pending.referenced_table = WriteName(referenced->schema, referenced->Name());
				pending.sql = alter_sql + "FOREIGN KEY " +
				              WriteColumns(GetColumnNames(foreign_key.fk_columns, columns)) + " REFERENCES " +
				              pending.referenced_table + " " +
				              WriteColumns(GetColumnNames(foreign_key.pk_columns, referenced->entry.GetColumns()));
				table_foreign_keys.push_back(std::move(pending));
				break;
			}
			default:
				warnings.push_back(GetConstraintWarning(pending, "Postgres does not support it"));
				break;
			}
		}

		string column_sql;
		for (auto &column : columns.Logical()) {
			auto &column_name = column.Name().GetIdentifierName();
			auto description = StringUtil::Format("column \"%s\" of table \"%s\"", column_name, table.label);
			if (column_name.empty() || IsNameTooLong(column_name)) {
				report.WarnSkipped("table", table.label,
				                   StringUtil::Format("the name of the column \"%s\" is too long", column_name));
				return;
			}
			string text_reason;
			column_sql += (column_sql.empty() ? "" : ", ") + PostgresUtils::WriteIdentifier(column_name) + " " +
			              types.GetType(column.Type(), table.schema, text_reason);
			if (not_null_columns.count(column.Logical()) > 0) {
				column_sql += " NOT NULL";
			}
			if (!text_reason.empty()) {
				warnings.push_back(description + " is copied as TEXT: " + text_reason);
			}
			switch (column.Type().id()) {
			case LogicalTypeId::VARCHAR:
				if (!StringType::GetCollation(column.Type()).empty()) {
					warnings.push_back(description + " is copied without its collation");
				}
				break;
			case LogicalTypeId::TIME_NS:
			case LogicalTypeId::TIMESTAMP_NS:
			case LogicalTypeId::TIMESTAMP_TZ_NS:
				warnings.push_back(description + " is copied with a precision of microseconds");
				break;
			default:
				break;
			}
			if (column.Generated()) {
				// Postgres can compute other values than DuckDB
				warnings.push_back(StringUtil::Format(
				    "generated column \"%s\" of table \"%s\" is copied as a regular column", column_name, table.label));
			}
		}
		string reason;
		if (!TryExecute("CREATE TABLE " + table_name + " (" + column_sql + ")", reason)) {
			report.WarnSkipped("table", table.label, reason);
			return;
		}
		created.insert(table_name);
		for (auto &warning : warnings) {
			report.Warn(warning);
		}
		WriteComment("TABLE " + table_name, table.entry.comment, StringUtil::Format("table \"%s\"", table.label));
		for (auto &column : columns.Logical()) {
			auto &column_name = column.Name().GetIdentifierName();
			auto description = StringUtil::Format("column \"%s\" of table \"%s\"", column_name, table.label);
			WriteComment("COLUMN " + table_name + "." + PostgresUtils::WriteIdentifier(column_name), column.Comment(),
			             description);
			if (column.Generated() || !column.HasDefaultValue()) {
				continue;
			}
			auto default_value = WriteDefault(column, table.entry.ParentSchema(), table.schema, reason = string());
			if (reason.empty() && !default_value.empty()) {
				TryExecute("ALTER TABLE " + table_name + " ALTER COLUMN " +
				               PostgresUtils::WriteIdentifier(column_name) + " SET DEFAULT " + default_value,
				           reason);
			}
			if (!reason.empty()) {
				report.Warn(description + " is copied without its default value: " + reason);
			}
		}
		std::move(table_constraints.begin(), table_constraints.end(), std::back_inserter(constraints));
		std::move(table_foreign_keys.begin(), table_foreign_keys.end(), std::back_inserter(foreign_keys));
	}

	static string GetConstraintWarning(const PendingConstraint &constraint, const string &reason) {
		return StringUtil::Format("table \"%s\" is copied without the constraint %s: %s", constraint.table_label,
		                          constraint.description, reason);
	}

	void AddConstraint(const PendingConstraint &constraint) {
		if (!constraint.referenced_table.empty() && created.count(constraint.referenced_table) == 0) {
			report.Warn(GetConstraintWarning(constraint, "the referenced table is not copied"));
			return;
		}
		string reason;
		if (!TryExecute(constraint.sql, reason)) {
			report.Warn(GetConstraintWarning(constraint, reason));
		}
	}

	//===--------------------------------------------------------------------===//
	// Indexes
	//===--------------------------------------------------------------------===//
	void CopyIndex(const CopyEntry<IndexCatalogEntry> &index) {
		auto &name = index.Name();
		auto info = unique_ptr_cast<CreateInfo, CreateIndexInfo>(index.entry.GetInfo());
		if (!info->index_type.empty() && !StringUtil::CIEquals(info->index_type, "ART")) {
			report.WarnSkipped("index", index.label,
			                   StringUtil::Format("%s indexes cannot be copied", info->index_type));
			return;
		}
		if (IsNameTooLong(name)) {
			report.WarnSkipped("index", index.label, "its name is too long");
			return;
		}
		auto table = FindTable(index.schema, index.entry.GetTableName());
		if (!table || created.count(WriteName(table->schema, table->Name())) == 0) {
			report.WarnSkipped("index", index.label, "its table is not copied");
			return;
		}
		auto &columns = table->entry.GetColumns();
		PortableExpressionWriter writer(context, columns);
		string parts;
		for (auto &expr : info->parsed_expressions) {
			string part;
			if (expr->GetExpressionClass() == ExpressionClass::COLUMN_REF) {
				auto &column_name = expr->Cast<ColumnRefExpression>().GetColumnName();
				part = PostgresUtils::WriteIdentifier(columns.GetColumn(column_name).Name().GetIdentifierName());
			} else if (writer.Write(*expr, part) == PortableKind::NOT_PORTABLE) {
				// other values of the expression would make Postgres reject the rows. An error of the expression
				// would do that as well: the ones that can only have an error in Postgres are not copied
				auto text = UnqualifyColumns(*expr)->ToString();
				if (info->constraint_type == IndexConstraintType::UNIQUE || StringUtil::Contains(text, "/") ||
				    StringUtil::Contains(text, "%")) {
					report.WarnSkipped("index", index.label,
					                   StringUtil::Format("Postgres can evaluate %s differently", text));
					return;
				}
				part = text;
			}
			// expressions are written in parentheses
			parts += (parts.empty() ? "" : ", ");
			parts += expr->GetExpressionClass() == ExpressionClass::COLUMN_REF ? part : "(" + part + ")";
		}
		auto sql = StringUtil::Format(
		    "CREATE %sINDEX %s ON %s (%s)", info->constraint_type == IndexConstraintType::UNIQUE ? "UNIQUE " : "",
		    PostgresUtils::WriteIdentifier(name), WriteName(table->schema, table->Name()), parts);
		string reason;
		if (!TryExecute(sql, reason)) {
			report.WarnSkipped("index", index.label, reason);
			return;
		}
		WriteComment("INDEX " + WriteName(index.schema, name), index.entry.comment,
		             StringUtil::Format("index \"%s\"", index.label));
	}

	//===--------------------------------------------------------------------===//
	// Views
	//===--------------------------------------------------------------------===//
	struct PendingView {
		explicit PendingView(const CopyEntry<ViewCatalogEntry> &entry) : entry(entry) {
		}

		const CopyEntry<ViewCatalogEntry> &entry;
		//! With the names of the tables in Postgres
		unique_ptr<CreateViewInfo> info;
		vector<Identifier> column_names;
		//! The names of the tables and views that the view uses, as they are written in Postgres and in the view
		vector<pair<string, string>> references;
		string error;
	};

	optional_ptr<SchemaCatalogEntry> GetSourceSchema(const Identifier &name) {
		return source.source.GetSchema(context, name, OnEntryNotFound::RETURN_NULL);
	}

	optional_ptr<CatalogEntry> GetSourceTable(SchemaCatalogEntry &schema, const Identifier &name) {
		return schema.GetEntry(source.source.GetCatalogTransaction(context), CatalogType::TABLE_ENTRY, name);
	}

	//! Finds a table that a view uses, as DuckDB does: a name with two parts can start with the name of the schema or
	//! of the database, a name with one part is first looked up in the schema of the view
	optional_ptr<CatalogEntry> ResolveTable(const QualifiedName &name, SchemaCatalogEntry &view_schema) {
		auto &main_schema = source.source.GetSchema(context, *source.source.GetDefaultSchema());
		if (name.Path().size() > 3) {
			return nullptr;
		}
		if (!name.Catalog().empty() && !name.Schema().empty()) {
			auto schema = GetSourceSchema(name.Schema());
			return schema ? GetSourceTable(*schema, name.Name()) : nullptr;
		}
		if (!name.Schema().empty()) {
			auto schema = GetSourceSchema(name.Schema());
			auto entry = schema ? GetSourceTable(*schema, name.Name()) : nullptr;
			if (entry || name.Schema() != source.source.GetName()) {
				return entry;
			}
			return GetSourceTable(main_schema, name.Name());
		}
		auto entry = GetSourceTable(view_schema, name.Name());
		return entry ? entry : GetSourceTable(main_schema, name.Name());
	}

	//! Writes the names of the tables of a view as they are in Postgres
	string TranslateReferences(QueryNode &node, SchemaCatalogEntry &view_schema, PendingView &view) {
		string reason;
		case_insensitive_set_t cte_names;
		QueryVisitor cte_visitor;
		cte_visitor.on_node = [&](QueryNode &child) {
			for (auto &cte : child.cte_map.map) {
				cte_names.insert(cte.first.GetIdentifierName());
			}
		};
		cte_visitor.Visit(node);

		QueryVisitor visitor;
		visitor.on_table_ref = [&](TableRef &ref) {
			if (ref.type != TableReferenceType::BASE_TABLE || !reason.empty()) {
				return;
			}
			auto &table = ref.Cast<BaseTableRef>();
			auto name = table.GetQualifiedName();
			auto &table_name = name.Name().GetIdentifierName();
			auto entry = ResolveTable(name, view_schema);
			if (name.Schema().empty() && name.Catalog().empty() && cte_names.count(table_name) > 0) {
				if (entry) {
					reason = StringUtil::Format("\"%s\" is both a table and a common table expression", table_name);
				}
				return;
			}
			string schema;
			if (!entry || !source.TryGetSchema(entry->ParentSchema().GetSchemaPath(), schema, reason)) {
				reason = StringUtil::Format("it uses \"%s\", which is not copied", table_name);
				return;
			}
			auto &entry_name = entry->name.GetIdentifierName();
			view.references.emplace_back(WriteName(schema, entry_name), entry_name);
			table.SetQualifiedName(QualifiedName(Identifier(), Identifier(schema), entry->name));
		};
		visitor.on_expression = [&](ParsedExpression &expr) {
			if (expr.GetExpressionClass() != ExpressionClass::COLUMN_REF) {
				return;
			}
			// [database.][schema.]table.column, can be followed by the names of fields
			auto &names = expr.Cast<ColumnRefExpression>().ColumnNamesMutable();
			if (names.size() > 3 && names[0] == source.source.GetName()) {
				names.erase(names.begin());
			}
			if (names.size() > 2) {
				auto schema = GetSourceSchema(names[0]);
				if (schema && GetSourceTable(*schema, names[1])) {
					names.erase(names.begin());
				}
			}
		};
		visitor.Visit(node);
		return reason;
	}

	//! Prepares a view to be written to Postgres, returns the reason if that is not possible
	string TranslateView(ViewCatalogEntry &entry, PendingView &view) {
		view.info = unique_ptr_cast<CreateInfo, CreateViewInfo>(entry.GetInfo());
		auto &info = *view.info;
		string reason;
		try {
			view.column_names =
			    CheckReferences(context, source.source, entry.ParentSchema().GetSchemaPath(), *info.query, reason);
		} catch (std::exception &ex) {
			reason = GetSkipReason(ex);
		}
		if (!reason.empty()) {
			return reason;
		}
		for (idx_t i = 0; i < info.aliases.size() && i < view.column_names.size(); i++) {
			view.column_names[i] = info.aliases[i];
		}
		QueryResult::DeduplicateColumns(view.column_names);
		for (auto &name : view.column_names) {
			if (IsNameTooLong(name.GetIdentifierName())) {
				return StringUtil::Format("the name of the column \"%s\" is too long", name.GetIdentifierName());
			}
		}
		info.aliases = view.column_names;
		info.on_conflict = OnCreateConflict::ERROR_ON_CONFLICT;
		info.temporary = false;
		info.SetQualifiedName(QualifiedName(Identifier(), Identifier(view.entry.schema), entry.name));
		return TranslateReferences(*info.query->node, entry.ParentSchema(), view);
	}

	//! Writes the view with the semantics of DuckDB, returns false if that is not possible
	bool TryWriteView(const PendingView &view, string &sql) {
		CreateStatement statement;
		statement.info = view.info->Copy();
		// the check of a statement rejects everything that depends on the types: there is no alternative for a
		// statement that cannot be written. Here the writer can report that
		if (!capabilities.SupportsPushdown(static_cast<SQLStatement &>(statement)) && !SupportsQuery(*view.info)) {
			return false;
		}
		try {
			sql = PostgresSQLWriter::WriteStatement(context, target, statement).sql;
			return true;
		} catch (PostgresPushdownNotSupported &) {
			return false;
		} catch (std::exception &ex) {
			if (ErrorData(ex).Type() != ExceptionType::INTERNAL) {
				GetSkipReason(ex);
			}
			return false;
		}
	}

	//! Whether all parts of a query can be written
	bool SupportsQuery(CreateViewInfo &info) {
		auto query = info.query->node->Copy();
		bool result = true;
		QueryVisitor visitor;
		visitor.on_expression = [&](ParsedExpression &expr) {
			result = result && capabilities.SupportsPushdown(expr);
		};
		visitor.on_table_ref = [&](TableRef &ref) {
			result = result && capabilities.SupportsPushdown(ref);
		};
		visitor.on_node = [&](QueryNode &node) {
			result = result && capabilities.SupportsPushdown(node);
		};
		visitor.Visit(*query);
		return result;
	}

	//! Writes the SQL of DuckDB, which Postgres can evaluate differently. Sets the reason if it certainly does
	//! Replaces a type name in the SQL of a view that has another name, or another meaning, in Postgres
	static void SetPostgresTypeNames(TypeExpression &type) {
		for (auto &child : type.GetChildren()) {
			if (child->GetExpressionClass() == ExpressionClass::TYPE) {
				SetPostgresTypeNames(child->Cast<TypeExpression>());
			}
		}
		if (!type.GetCatalog().empty() || !type.GetSchema().empty()) {
			return;
		}
		string name;
		switch (TransformStringToLogicalTypeId(type.GetTypeName().GetIdentifierName())) {
		case LogicalTypeId::FLOAT:
			name = "float4";
			break;
		case LogicalTypeId::DOUBLE:
			name = "float8";
			break;
		case LogicalTypeId::BLOB:
			name = "bytea";
			break;
		case LogicalTypeId::TINYINT:
		case LogicalTypeId::UTINYINT:
			name = "int2";
			break;
		case LogicalTypeId::USMALLINT:
			name = "int4";
			break;
		case LogicalTypeId::UINTEGER:
			name = "int8";
			break;
		case LogicalTypeId::UBIGINT:
		case LogicalTypeId::HUGEINT:
		case LogicalTypeId::UHUGEINT:
			name = "numeric";
			break;
		case LogicalTypeId::TIMESTAMP:
		case LogicalTypeId::TIMESTAMP_SEC:
		case LogicalTypeId::TIMESTAMP_MS:
		case LogicalTypeId::TIMESTAMP_NS:
			name = "timestamp";
			break;
		default:
			return;
		}
		type.SetQualifiedName(QualifiedName(Identifier(std::move(name))));
	}

	string WriteViewText(const PendingView &view, string &reason) {
		static const case_insensitive_set_t UNSUPPORTED = {"//", "format", "regexp_matches", "regexp_full_match"};
		auto info = unique_ptr_cast<CreateInfo, CreateViewInfo>(view.info->Copy());
		auto &node = *info->query->node;
		auto set_null_order = [](vector<OrderByNode> &orders) {
			for (auto &order : orders) {
				if (order.null_order == OrderByNullType::ORDER_DEFAULT) {
					order.null_order = OrderByNullType::NULLS_LAST;
				}
			}
		};
		QueryVisitor visitor;
		visitor.on_node = [&](QueryNode &child) {
			for (auto &modifier : child.modifiers) {
				if (modifier->type == ResultModifierType::ORDER_MODIFIER) {
					set_null_order(modifier->Cast<OrderModifier>().orders);
				}
			}
		};
		visitor.on_expression = [&](ParsedExpression &expr) {
			if (expr.GetExpressionClass() == ExpressionClass::WINDOW) {
				set_null_order(expr.Cast<WindowExpression>().OrderByMutable());
				return;
			}
			if (expr.GetExpressionClass() == ExpressionClass::CAST) {
				SetPostgresTypeNames(expr.Cast<CastExpression>().TargetTypeMutable());
				return;
			}
			if (expr.GetExpressionClass() != ExpressionClass::FUNCTION) {
				return;
			}
			auto &function = expr.Cast<FunctionExpression>();
			auto &name = function.FunctionName().GetIdentifierName();
			if (name == "/" && function.GetArguments().size() == 2) {
				// DuckDB does not divide integers or decimals: the result is always a DOUBLE
				auto &argument = function.GetArgumentsMutable()[0].GetExpressionMutable();
				auto type = make_uniq<TypeExpression>(Identifier("float8"), vector<unique_ptr<ParsedExpression>>());
				argument = make_uniq<CastExpression>(std::move(type), std::move(argument));
				return;
			}
			if (UNSUPPORTED.count(name) > 0) {
				reason = StringUtil::Format("%s cannot be translated to Postgres", expr.ToString());
			}
			if (function.OrderBy()) {
				set_null_order(function.OrderByMutable()->orders);
			}
			if (name == "count_star" && function.GetArguments().empty()) {
				function.SetFunctionName("count");
				function.GetArgumentsMutable().emplace_back(make_uniq<StarExpression>());
			}
		};
		visitor.Visit(node);
		return "CREATE VIEW " + WriteName(view.entry.schema, view.entry.Name()) + " " +
		       WriteColumns(IdentifiersToStrings(view.column_names)) + " AS " + node.ToString();
	}

	bool TryCreateView(PendingView &view) {
		for (auto &reference : view.references) {
			if (created.count(reference.first) == 0) {
				view.error = StringUtil::Format("it uses \"%s\", which is not copied", reference.second);
				return false;
			}
		}
		auto name = WriteName(view.entry.schema, view.entry.Name());
		// some errors are only found when the view is used
		auto test_sql = ";\nSELECT * FROM " + name + " LIMIT 0";
		string sql;
		bool is_exact = TryWriteView(view, sql) && TryExecute(sql + test_sql, view.error);
		if (!is_exact) {
			string reason;
			sql = WriteViewText(view, reason);
			if (!reason.empty()) {
				view.error = reason;
				return false;
			}
			if (!TryExecute(sql + test_sql, view.error)) {
				return false;
			}
			report.Warn(StringUtil::Format("view \"%s\" is copied, but Postgres can evaluate it differently",
			                               view.entry.label));
		}
		created.insert(name);
		auto &entry = view.entry.entry;
		WriteComment("VIEW " + name, entry.comment, StringUtil::Format("view \"%s\"", view.entry.label));
		for (auto &comment : view.info->column_comments_map) {
			for (auto &column : view.column_names) {
				if (column == comment.first) {
					WriteComment("COLUMN " + name + "." + PostgresUtils::WriteIdentifier(column.GetIdentifierName()),
					             comment.second,
					             StringUtil::Format("column \"%s\" of view \"%s\"", column.GetIdentifierName(),
					                                view.entry.label));
				}
			}
		}
		return true;
	}

	void CopyViews() {
		vector<PendingView> pending;
		for (auto &entry : source.views) {
			PendingView view(entry);
			auto reason = IsNameTooLong(entry.Name()) ? "its name is too long" : TranslateView(entry.entry, view);
			if (!reason.empty()) {
				report.WarnSkipped("view", entry.label, reason);
				continue;
			}
			pending.push_back(std::move(view));
		}
		// a view can use a view that comes later: try again for as long as views are created
		bool progress = true;
		while (progress) {
			progress = false;
			vector<PendingView> failed;
			for (auto &view : pending) {
				if (TryCreateView(view)) {
					progress = true;
				} else {
					failed.push_back(std::move(view));
				}
			}
			pending.clear();
			for (auto &view : failed) {
				pending.push_back(std::move(view));
			}
		}
		for (auto &view : pending) {
			report.WarnSkipped("view", view.entry.label, view.error);
		}
	}

private:
	ClientContext &context;
	CopyToPostgresSource &source;
	CopyDatabaseReport &report;
	PostgresCatalog &target;
	PostgresConnection &connection;
	PostgresCapabilities capabilities;

	PostgresTypeMapper types;
	vector<string> missing_schemas;
	//! The names of the tables and views that were created
	unordered_set<string> created;
	unordered_set<string> sequences;
	vector<PendingConstraint> constraints;
	vector<PendingConstraint> foreign_keys;
};

//===--------------------------------------------------------------------===//
// Source Objects (Postgres)
//===--------------------------------------------------------------------===//
struct PostgresSourceTable {
	PostgresSourceTable(PostgresTableEntry &entry, string oid_p, string label_p, char kind)
	    : entry(entry), oid(std::move(oid_p)), label(std::move(label_p)), kind(kind) {
	}

	PostgresTableEntry &entry;
	string oid;
	string label;
	//! pg_class.relkind
	char kind;

	string Schema() const {
		return entry.ParentSchema().name.GetIdentifierName();
	}
};

struct PostgresSourceView {
	string oid;
	string schema;
	string name;
	string label;
};

//! Collects the objects of a Postgres database that can be copied to DuckDB, warns about the others if report is set
class CopyFromPostgresSource {
public:
	CopyFromPostgresSource(ClientContext &context, PostgresCatalog &source, bool report_p)
	    : context(context), source(source), report(context, report_p),
	      connection(PostgresTransaction::Get(context, source).GetConnection(context)) {
		for (auto &schema_ref : source.GetSchemas(context)) {
			auto &name = schema_ref.get().name.GetIdentifierName();
			if (!IsSystemSchema(name)) {
				schemas.push_back(name);
			}
		}
		std::sort(schemas.begin(), schemas.end());
		if (schemas.empty()) {
			return;
		}
		schema_list = PostgresUtils::WriteLiteralsCommaSeparated(schemas);
		CollectRelations();
	}

	ClientContext &context;
	PostgresCatalog &source;
	CopyDatabaseReport report;
	PostgresConnection &connection;

	vector<string> schemas;
	//! The names of the schemas as SQL literals
	string schema_list;
	vector<PostgresSourceTable> tables;
	vector<PostgresSourceView> views;

public:
	unique_ptr<PostgresResult> Query(const string &sql) {
		return connection.Query(context, sql);
	}

	//! A condition for the objects that do not belong to an extension
	static string NotInExtension(const string &catalog, const string &oid) {
		return StringUtil::Format("NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend ext WHERE ext.classid = "
		                          "'pg_catalog.%s'::regclass AND ext.objid = %s AND ext.deptype = 'e')",
		                          catalog, oid);
	}

private:
	void CollectRelations() {
		auto result = Query("SELECT c.oid, n.nspname, c.relname, c.relkind, "
		                    "has_schema_privilege(n.oid, 'USAGE') AND has_table_privilege(c.oid, 'SELECT'), "
		                    "c.relispopulated FROM pg_catalog.pg_class c "
		                    "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
		                    "WHERE c.relkind IN ('r', 'p', 'f', 'm', 'v') AND n.nspname IN (" +
		                    schema_list + ") AND " + NotInExtension("pg_class", "c.oid") +
		                    " ORDER BY n.nspname COLLATE \"C\", c.relname COLLATE \"C\"");
		// the names of DuckDB are not case sensitive
		case_insensitive_set_t names;
		for (idx_t row = 0; row < result->Count(); row++) {
			auto oid = result->GetString(row, 0);
			auto schema_name = result->GetString(row, 1);
			auto name = result->GetString(row, 2);
			auto kind = result->GetString(row, 3)[0];
			auto label = schema_name + "." + name;
			auto type = kind == 'v' ? "view" : "table";
			if (names.count(label) > 0) {
				report.WarnSkipped(type, label, "DuckDB cannot have two names that only differ in case");
				continue;
			}
			if (kind != 'v' && !result->GetBool(row, 4)) {
				report.WarnSkipped(type, label, "the user does not have the privilege to read it");
				continue;
			}
			if (kind != 'v' && !result->GetBool(row, 5)) {
				report.WarnSkipped("materialized view", label, "it has not been populated");
				continue;
			}
			if (kind == 'v') {
				names.insert(label);
				PostgresSourceView view;
				view.oid = std::move(oid);
				view.schema = std::move(schema_name);
				view.name = std::move(name);
				view.label = std::move(label);
				views.push_back(std::move(view));
				continue;
			}
			auto schema = source.GetSchema(context, Identifier(schema_name), OnEntryNotFound::RETURN_NULL);
			auto entry = schema ? schema->GetEntry(source.GetCatalogTransaction(context), CatalogType::TABLE_ENTRY,
			                                       Identifier(name))
			                    : nullptr;
			if (!entry || entry->type != CatalogType::TABLE_ENTRY) {
				report.WarnSkipped(type, label, "it does not have columns");
				continue;
			}
			names.insert(label);
			tables.emplace_back(entry->Cast<PostgresTableEntry>(), std::move(oid), std::move(label), kind);
		}
	}
};

//===--------------------------------------------------------------------===//
// Copy from Postgres into DuckDB
//===--------------------------------------------------------------------===//
class CopySchemaFromPostgres {
public:
	CopySchemaFromPostgres(ClientContext &context, CopyFromPostgresSource &source, Catalog &target)
	    : context(context), source(source), report(source.report), target(target),
	      version(source.source.GetPostgresVersion()) {
	}

	void Copy() {
		if (source.schemas.empty()) {
			return;
		}
		// everything is read first. Postgres writes the names of all objects with their schemas when the search path
		// is empty
		auto search_path = source.Query("SELECT current_setting('search_path')")->GetString(0, 0);
		source.Query("SELECT set_config('search_path', '', true)");
		ReadOperators();
		ReadTypes();
		ReadSequences();
		ReadColumns();
		ReadConstraints();
		ReadIndexes();
		ReadViews();
		ReportUnsupported();
		source.Query("SELECT set_config('search_path', " + PostgresUtils::WriteLiteral(search_path) + ", true)");

		for (auto &schema : source.schemas) {
			CreateSchemaInfo info;
			info.SetQualifiedName(QualifiedName(target.GetName(), Identifier(schema), Identifier()));
			info.on_conflict = OnCreateConflict::IGNORE_ON_CONFLICT;
			target.CreateSchema(context, info);
		}
		for (auto &type : types) {
			CopyType(type);
		}
		for (auto &sequence : sequences) {
			CopySequence(sequence);
		}
		for (auto &table : source.tables) {
			CopyTable(table);
		}
		for (auto &index : indexes) {
			CopyIndex(index);
		}
		CopyViews();
	}

private:
	struct TypeInfo {
		string schema;
		string name;
		Value comment;
	};
	struct SequenceData {
		string schema;
		string name;
		string label;
		Value comment;
		int64_t start = 1;
		int64_t increment = 1;
		int64_t min_value = 1;
		int64_t max_value = 1;
		bool cycle = false;
		bool has_state = false;
		int64_t last_value = 0;
		bool is_called = false;
	};
	struct ColumnInfo {
		string name;
		bool has_default = false;
		string default_value;
		string default_tree;
		//! The name of the sequence of an identity column, as SQL
		string identity_sequence;
		bool is_generated = false;
		bool is_not_null = false;
		bool has_collation = false;
		Value comment;
	};
	struct ConstraintInfo {
		string name;
		char type = 0;
		vector<string> columns;
		bool nulls_not_distinct = false;
		bool has_period = false;
	};
	struct IndexPart {
		string column_name;
		//! Set instead of the column name for an index on an expression
		string expression;
	};
	struct IndexInfo {
		string schema;
		string name;
		string label;
		string table_oid;
		string table_name;
		string method;
		bool is_unique = false;
		bool is_valid = true;
		bool is_partial = false;
		bool nulls_not_distinct = false;
		string tree;
		Value comment;
		vector<IndexPart> parts;
	};
	struct ViewInfo {
		string definition;
		string tree;
		Value comment;
		vector<string> column_names;
		vector<pair<string, Value>> column_comments;
		string error;
	};

	static Value GetComment(PostgresResult &result, idx_t row, idx_t column) {
		return result.IsNull(row, column) ? Value() : Value(result.GetString(row, column));
	}

	static string GetStringOrEmpty(PostgresResult &result, idx_t row, idx_t column) {
		return result.IsNull(row, column) ? string() : result.GetString(row, column);
	}

	QualifiedName GetTargetName(const string &schema, const string &name) {
		return QualifiedName(target.GetName(), Identifier(schema), Identifier(name));
	}

	//===--------------------------------------------------------------------===//
	// Metadata
	//===--------------------------------------------------------------------===//
	void ReadOperators() {
		auto result = source.Query(
		    "SELECT o.oid, o.oprname, COALESCE(l.typname, ''), COALESCE(r.typname, '') FROM pg_catalog.pg_operator o "
		    "LEFT JOIN pg_catalog.pg_type l ON l.oid = o.oprleft LEFT JOIN pg_catalog.pg_type r ON r.oid = o.oprright "
		    "WHERE o.oprname = '/' OR (o.oprname IN ('||', '-') AND 'jsonb'::regtype IN (o.oprleft, o.oprright)) "
		    "OR (o.oprname IN ('@>', '<@', '&&', '*', '+', '-', '=', '<>', '<', '<=', '>', '>=') "
		    "AND ('anyrange'::regtype IN (o.oprleft, o.oprright) OR 'tsvector'::regtype IN (o.oprleft, o.oprright) "
		    "OR 'inet'::regtype IN (o.oprleft, o.oprright)))");
		static const unordered_set<string> INTEGER_TYPES = {"int2", "int4", "int8"};
		for (idx_t row = 0; row < result->Count(); row++) {
			auto oid = result->GetString(row, 0);
			auto name = result->GetString(row, 1);
			auto left = result->GetString(row, 2);
			auto right = result->GetString(row, 3);
			if (name != "/") {
				operators.unsupported[oid] = StringUtil::Format("%s %s %s", left, name, right);
			} else if (INTEGER_TYPES.count(left) > 0 && INTEGER_TYPES.count(right) > 0) {
				operators.integer_divisions.insert(oid);
			} else {
				operators.other_divisions.insert(oid);
			}
		}
	}

	void ReadTypes() {
		// in the order in which they were created: a composite type can use other types
		auto result =
		    source.Query("SELECT n.nspname, t.typname, obj_description(t.oid, 'pg_type') FROM "
		                 "pg_catalog.pg_type t JOIN pg_catalog.pg_namespace n ON n.oid = t.typnamespace "
		                 "LEFT JOIN pg_catalog.pg_class c ON c.oid = t.typrelid "
		                 "WHERE (t.typtype = 'e' OR (t.typtype = 'c' AND c.relkind = 'c')) AND n.nspname IN (" +
		                 source.schema_list + ") AND " + CopyFromPostgresSource::NotInExtension("pg_type", "t.oid") +
		                 " ORDER BY t.oid");
		for (idx_t row = 0; row < result->Count(); row++) {
			TypeInfo type;
			type.schema = result->GetString(row, 0);
			type.name = result->GetString(row, 1);
			type.comment = GetComment(*result, row, 2);
			types.push_back(std::move(type));
		}
	}

	void ReadSequences() {
		auto result = source.Query(
		    "SELECT n.nspname, c.relname, s.seqstart, s.seqincrement, s.seqmin, s.seqmax, s.seqcycle, "
		    "obj_description(c.oid, 'pg_class'), has_schema_privilege(n.oid, 'USAGE') AND "
		    "has_sequence_privilege(c.oid, 'SELECT') FROM pg_catalog.pg_sequence s "
		    "JOIN pg_catalog.pg_class c ON c.oid = s.seqrelid JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
		    "WHERE n.nspname IN (" +
		    source.schema_list + ") AND " + CopyFromPostgresSource::NotInExtension("pg_class", "c.oid") +
		    " ORDER BY n.nspname COLLATE \"C\", c.relname COLLATE \"C\"");
		string state_query;
		for (idx_t row = 0; row < result->Count(); row++) {
			SequenceData sequence;
			sequence.schema = result->GetString(row, 0);
			sequence.name = result->GetString(row, 1);
			sequence.label = sequence.schema + "." + sequence.name;
			sequence.start = result->GetInt64(row, 2);
			sequence.increment = result->GetInt64(row, 3);
			sequence.min_value = result->GetInt64(row, 4);
			sequence.max_value = result->GetInt64(row, 5);
			sequence.cycle = result->GetBool(row, 6);
			sequence.comment = GetComment(*result, row, 7);
			if (result->GetBool(row, 8)) {
				state_query += StringUtil::Format(
				    "%sSELECT %d, last_value, is_called FROM %s.%s", state_query.empty() ? "" : " UNION ALL ", row,
				    PostgresUtils::WriteIdentifier(sequence.schema), PostgresUtils::WriteIdentifier(sequence.name));
			}
			sequences.push_back(std::move(sequence));
		}
		if (state_query.empty()) {
			return;
		}
		result = source.Query(state_query);
		for (idx_t row = 0; row < result->Count(); row++) {
			auto &sequence = sequences[NumericCast<idx_t>(result->GetInt64(row, 0))];
			sequence.has_state = true;
			sequence.last_value = result->GetInt64(row, 1);
			sequence.is_called = result->GetBool(row, 2);
		}
	}

	string RelationCondition() {
		return "n.nspname IN (" + source.schema_list + ") AND " +
		       CopyFromPostgresSource::NotInExtension("pg_class", "c.oid");
	}

	//! The columns of the tables, with what the table entries do not have
	void ReadColumns() {
		// a NOT NULL constraint can be added without checking the rows
		string valid_not_null =
		    version >= PostgresVersion(18, 0)
		        ? " AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_constraint con WHERE con.conrelid = "
		          "a.attrelid AND con.contype = 'n' AND con.conkey[1] = a.attnum AND NOT "
		          "con.convalidated)"
		        : "";
		auto result = source.Query(
		    "SELECT c.oid, a.attname, pg_get_expr(d.adbin, d.adrelid), d.adbin, "
		    "CASE WHEN a.attidentity <> '' THEN pg_get_serial_sequence(format('%I.%I', n.nspname, c.relname), "
		    "a.attname) "
		    "END, a.attgenerated <> '', a.attnotnull" +
		    valid_not_null +
		    ", a.attcollation <> 0 AND a.attcollation <> t.typcollation AND co.collname NOT IN ('C', 'POSIX', "
		    "'ucs_basic', 'pg_c_utf8'), col_description(c.oid, a.attnum) FROM pg_catalog.pg_attribute a "
		    "JOIN pg_catalog.pg_class c ON c.oid = a.attrelid JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
		    "JOIN pg_catalog.pg_type t ON t.oid = a.atttypid "
		    "LEFT JOIN pg_catalog.pg_collation co ON co.oid = a.attcollation "
		    "LEFT JOIN pg_catalog.pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum "
		    "WHERE c.relkind IN ('r', 'p', 'f', 'm', 'v') AND a.attnum > 0 AND NOT a.attisdropped AND " +
		    RelationCondition() + " ORDER BY c.oid, a.attnum");
		for (idx_t row = 0; row < result->Count(); row++) {
			ColumnInfo column;
			column.name = result->GetString(row, 1);
			column.has_default = !result->IsNull(row, 2);
			column.default_value = GetStringOrEmpty(*result, row, 2);
			column.default_tree = GetStringOrEmpty(*result, row, 3);
			column.identity_sequence = GetStringOrEmpty(*result, row, 4);
			column.is_generated = result->GetBool(row, 5);
			column.is_not_null = result->GetBool(row, 6);
			column.has_collation = !result->IsNull(row, 7) && result->GetBool(row, 7);
			column.comment = GetComment(*result, row, 8);
			columns[result->GetString(row, 0)].push_back(std::move(column));
		}
		result = source.Query("SELECT c.oid, obj_description(c.oid, 'pg_class') FROM pg_catalog.pg_class c JOIN "
		                      "pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE obj_description(c.oid, "
		                      "'pg_class') IS NOT NULL AND " +
		                      RelationCondition());
		for (idx_t row = 0; row < result->Count(); row++) {
			comments[result->GetString(row, 0)] = Value(result->GetString(row, 1));
		}
	}

	void ReadConstraints() {
		auto result = source.Query(StringUtil::Format(
		    "SELECT con.oid, con.conrelid, con.conname, con.contype, a.attname, %s, %s FROM pg_catalog.pg_constraint "
		    "con "
		    "JOIN pg_catalog.pg_class c ON c.oid = con.conrelid JOIN pg_catalog.pg_namespace n ON n.oid = "
		    "c.relnamespace LEFT JOIN pg_catalog.pg_index i ON i.indexrelid = con.conindid AND con.contype IN ('p', "
		    "'u') "
		    "LEFT JOIN LATERAL unnest(con.conkey) WITH ORDINALITY AS k(attnum, position) ON true "
		    "LEFT JOIN pg_catalog.pg_attribute a ON a.attrelid = con.conrelid AND a.attnum = k.attnum "
		    "WHERE con.contype IN ('p', 'u', 'c', 'f', 'x') AND %s "
		    "ORDER BY con.conrelid, con.contype, con.conname COLLATE \"C\", con.oid, k.position",
		    version >= PostgresVersion(15, 0) ? "COALESCE(i.indnullsnotdistinct, false)" : "false",
		    version >= PostgresVersion(18, 0) ? "con.conperiod" : "false", RelationCondition()));
		string current_oid;
		for (idx_t row = 0; row < result->Count(); row++) {
			auto oid = result->GetString(row, 0);
			auto &table_constraints = constraints[result->GetString(row, 1)];
			if (oid != current_oid) {
				ConstraintInfo constraint;
				constraint.name = result->GetString(row, 2);
				constraint.type = result->GetString(row, 3)[0];
				constraint.nulls_not_distinct = result->GetBool(row, 5);
				constraint.has_period = result->GetBool(row, 6);
				table_constraints.push_back(std::move(constraint));
				current_oid = oid;
			}
			table_constraints.back().columns.push_back(GetStringOrEmpty(*result, row, 4));
		}
	}

	void ReadIndexes() {
		// the keys of the table are constraints
		auto result = source.Query(StringUtil::Format(
		    "SELECT i.indexrelid, n.nspname, ic.relname, i.indrelid, c.relname, am.amname, i.indisunique, "
		    "i.indisvalid, "
		    "i.indpred IS NOT NULL, %s, i.indexprs, obj_description(i.indexrelid, 'pg_class'), a.attname, "
		    "pg_get_indexdef(i.indexrelid, k.position::int, true) FROM pg_catalog.pg_index i "
		    "JOIN pg_catalog.pg_class ic ON ic.oid = i.indexrelid JOIN pg_catalog.pg_am am ON am.oid = ic.relam "
		    "JOIN pg_catalog.pg_class c ON c.oid = i.indrelid JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
		    "CROSS JOIN LATERAL unnest(i.indkey::int2[]) WITH ORDINALITY AS k(attnum, position) "
		    "LEFT JOIN pg_catalog.pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum AND k.attnum <> 0 "
		    "WHERE k.position <= i.indnkeyatts AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_constraint con WHERE "
		    "con.conindid = i.indexrelid AND con.contype IN ('p', 'u', 'x')) AND %s "
		    "ORDER BY n.nspname COLLATE \"C\", c.relname COLLATE \"C\", ic.relname COLLATE \"C\", k.position",
		    version >= PostgresVersion(15, 0) ? "i.indnullsnotdistinct" : "false", RelationCondition()));
		string current_oid;
		for (idx_t row = 0; row < result->Count(); row++) {
			auto oid = result->GetString(row, 0);
			if (oid != current_oid) {
				IndexInfo index;
				index.schema = result->GetString(row, 1);
				index.name = result->GetString(row, 2);
				index.label = index.schema + "." + index.name;
				index.table_oid = result->GetString(row, 3);
				index.table_name = result->GetString(row, 4);
				index.method = result->GetString(row, 5);
				index.is_unique = result->GetBool(row, 6);
				index.is_valid = result->GetBool(row, 7);
				index.is_partial = result->GetBool(row, 8);
				index.nulls_not_distinct = result->GetBool(row, 9);
				index.tree = GetStringOrEmpty(*result, row, 10);
				index.comment = GetComment(*result, row, 11);
				indexes.push_back(std::move(index));
				current_oid = oid;
			}
			IndexPart part;
			if (result->IsNull(row, 12)) {
				part.expression = GetStringOrEmpty(*result, row, 13);
			} else {
				part.column_name = result->GetString(row, 12);
			}
			indexes.back().parts.push_back(std::move(part));
		}
	}

	void ReadViews() {
		auto result = source.Query("SELECT c.oid, pg_get_viewdef(c.oid), r.ev_action FROM pg_catalog.pg_class c "
		                           "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
		                           "JOIN pg_catalog.pg_rewrite r ON r.ev_class = c.oid AND r.ev_type = '1' "
		                           "WHERE c.relkind = 'v' AND " +
		                           RelationCondition());
		for (idx_t row = 0; row < result->Count(); row++) {
			auto oid = result->GetString(row, 0);
			ViewInfo view;
			view.definition = GetStringOrEmpty(*result, row, 1);
			while (!view.definition.empty() &&
			       (view.definition.back() == ';' || StringUtil::CharacterIsSpace(view.definition.back()))) {
				view.definition.pop_back();
			}
			view.tree = GetStringOrEmpty(*result, row, 2);
			view.comment = comments[oid];
			for (auto &column : columns[oid]) {
				view.column_names.push_back(column.name);
				if (!column.comment.IsNull()) {
					view.column_comments.emplace_back(column.name, column.comment);
				}
			}
			view_infos[oid] = std::move(view);
		}
	}

	//===--------------------------------------------------------------------===//
	// Unsupported Objects
	//===--------------------------------------------------------------------===//
	//! Warns about the objects that a query returns, with their schemas (if any) and names
	void ReportObjects(const string &type, const string &reason, const string &sql) {
		auto result = source.Query(sql);
		for (idx_t row = 0; row < result->Count(); row++) {
			auto name = result->GetString(row, 1);
			report.WarnSkipped(type, result->IsNull(row, 0) ? name : result->GetString(row, 0) + "." + name, reason);
		}
	}

	//! Warns about the objects of a catalog table that have a schema and a name
	void ReportObjects(const string &type, const string &reason, const string &catalog, const string &prefix,
	                   const string &condition = "true") {
		ReportObjects(
		    type, reason,
		    StringUtil::Format("SELECT n.nspname, o.%sname FROM pg_catalog.%s o JOIN pg_catalog.pg_namespace n "
		                       "ON n.oid = o.%snamespace WHERE n.nspname IN (%s) AND %s AND %s ORDER BY "
		                       "n.nspname COLLATE \"C\", o.%sname COLLATE \"C\", o.oid",
		                       prefix, catalog, prefix, source.schema_list, condition,
		                       CopyFromPostgresSource::NotInExtension(catalog, "o.oid"), prefix));
	}

	void ReportUnsupported() {
		ReportObjects("extension", "a Postgres extension and its objects cannot be copied",
		              "SELECT NULL, extname FROM pg_catalog.pg_extension WHERE extname <> 'plpgsql' ORDER BY extname");
		ReportObjects("domain", "DuckDB does not support domains", "pg_type", "typ", "o.typtype = 'd'");
		ReportObjects("type", "DuckDB does not support range types", "pg_type", "typ", "o.typtype = 'r'");
		ReportObjects("type", "DuckDB does not support base types", "pg_type", "typ",
		              "o.typtype = 'b' AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_type e WHERE e.typarray = o.oid)");
		ReportObjects("function", "a Postgres function cannot be copied", "pg_proc", "pro",
		              "o.prokind IN ('f', 'w') AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend d WHERE d.classid = "
		              "'pg_catalog.pg_proc'::regclass AND d.objid = o.oid AND d.deptype = 'i')");
		ReportObjects("procedure", "a Postgres procedure cannot be copied", "pg_proc", "pro", "o.prokind = 'p'");
		ReportObjects("aggregate", "a Postgres aggregate cannot be copied", "pg_proc", "pro",
		              "o.prokind = 'a' AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend d WHERE d.classid = "
		              "'pg_catalog.pg_proc'::regclass AND d.objid = o.oid AND d.deptype = 'i')");
		ReportObjects("operator", "a Postgres operator cannot be copied", "pg_operator", "opr");
		ReportObjects("operator class", "a Postgres operator class cannot be copied", "pg_opclass", "opc",
		              "NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend d WHERE d.classid = "
		              "'pg_catalog.pg_opclass'::regclass AND d.objid = o.oid AND d.deptype = 'i')");
		ReportObjects("collation", "a Postgres collation cannot be copied", "pg_collation", "coll");
		ReportObjects("conversion", "a Postgres conversion cannot be copied", "pg_conversion", "con");
		ReportObjects("statistics", "a Postgres statistics object cannot be copied", "pg_statistic_ext", "stx");
		ReportObjects("text search configuration", "a Postgres text search configuration cannot be copied",
		              "pg_ts_config", "cfg");
		ReportObjects("text search dictionary", "a Postgres text search dictionary cannot be copied", "pg_ts_dict",
		              "dict");

		auto table_objects = [&](const string &catalog, const string &name, const string &relation,
		                         const string &condition) {
			return StringUtil::Format(
			    "SELECT n.nspname || '.' || c.relname, o.%s FROM pg_catalog.%s o JOIN pg_catalog.pg_class c ON c.oid = "
			    "o.%s JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE %s AND %s ORDER BY n.nspname "
			    "COLLATE \"C\", c.relname COLLATE \"C\", o.%s COLLATE \"C\"",
			    name, catalog, relation, condition, RelationCondition(), name);
		};
		ReportObjects("trigger", "a Postgres trigger cannot be copied",
		              table_objects("pg_trigger", "tgname", "tgrelid", "NOT o.tgisinternal"));
		ReportObjects("rule", "a Postgres rule cannot be copied",
		              table_objects("pg_rewrite", "rulename", "ev_class", "o.rulename <> '_RETURN'"));
		ReportObjects("policy", "a Postgres row level security policy cannot be copied",
		              table_objects("pg_policy", "polname", "polrelid", "true"));
		ReportObjects("event trigger", "a Postgres event trigger cannot be copied",
		              "SELECT NULL, evtname FROM pg_catalog.pg_event_trigger o WHERE " +
		                  CopyFromPostgresSource::NotInExtension("pg_event_trigger", "o.oid") + " ORDER BY evtname");
		ReportObjects("foreign server", "a Postgres foreign server cannot be copied",
		              "SELECT NULL, srvname FROM pg_catalog.pg_foreign_server ORDER BY srvname");
		ReportObjects("publication", "a Postgres publication cannot be copied",
		              "SELECT NULL, pubname FROM pg_catalog.pg_publication ORDER BY pubname");
	}

	//===--------------------------------------------------------------------===//
	// Types and Sequences
	//===--------------------------------------------------------------------===//
	void CopyType(const TypeInfo &type) {
		auto label = type.schema + "." + type.name;
		auto source_schema = source.source.GetSchema(context, Identifier(type.schema), OnEntryNotFound::RETURN_NULL);
		auto entry = source_schema ? source_schema->GetEntry(source.source.GetCatalogTransaction(context),
		                                                     CatalogType::TYPE_ENTRY, Identifier(type.name))
		                           : nullptr;
		if (!entry) {
			report.WarnSkipped("type", label, "it does not have values or fields");
			return;
		}
		if (!type_names.insert(label).second) {
			report.WarnSkipped("type", label, "DuckDB cannot have two names that only differ in case");
			return;
		}
		CreateTypeInfo info;
		info.SetQualifiedName(GetTargetName(type.schema, type.name));
		info.type = PostgresUtils::RemoveAlias(entry->Cast<TypeCatalogEntry>().user_type);
		info.on_conflict = OnCreateConflict::ERROR_ON_CONFLICT;
		info.comment = type.comment;
		target.CreateType(context, info);
	}

	void CopySequence(const SequenceData &sequence) {
		if (!sequence_names.insert(sequence.label).second) {
			report.WarnSkipped("sequence", sequence.label, "DuckDB cannot have two names that only differ in case");
			return;
		}
		CreateSequenceInfo info;
		info.SetQualifiedName(GetTargetName(sequence.schema, sequence.name));
		info.start_value = sequence.start;
		info.increment = sequence.increment;
		info.min_value = sequence.min_value;
		info.max_value = sequence.max_value;
		info.cycle = sequence.cycle;
		info.on_conflict = OnCreateConflict::ERROR_ON_CONFLICT;
		info.comment = sequence.comment;
		auto entry = target.CreateSequence(context, info);
		if (!sequence.has_state) {
			report.Warn(StringUtil::Format("sequence \"%s\" starts from its first value: the user does not have the "
			                               "privilege to read its current value",
			                               sequence.label));
			return;
		}
		if (sequence.is_called || sequence.last_value != sequence.start) {
			entry->Cast<SequenceCatalogEntry>().SetValue(DuckTransaction::Get(context, target), sequence.last_value,
			                                             sequence.is_called);
		}
	}

	//===--------------------------------------------------------------------===//
	// Tables
	//===--------------------------------------------------------------------===//
	//! Converts a default value to an expression of DuckDB
	unique_ptr<ParsedExpression> GetDefaultValue(const ColumnDefinition &column, const ColumnInfo &info) {
		if (!info.identity_sequence.empty()) {
			vector<unique_ptr<ParsedExpression>> arguments;
			arguments.push_back(ConstantExpression::String(info.identity_sequence));
			return make_uniq<FunctionExpression>(Identifier("nextval"), std::move(arguments));
		}
		if (column.Type().id() == LogicalTypeId::VARCHAR) {
			// the values of the types that DuckDB does not have are read as text: '10.0.0.1'::inet
			auto parser = Parser::GetBuiltinParser();
			vector<unique_ptr<ParsedExpression>> expressions;
			try {
				expressions = parser.ParseExpressionList(info.default_value);
			} catch (std::exception &ex) {
				GetSkipReason(ex);
			}
			if (expressions.size() == 1 && expressions[0]->GetExpressionClass() == ExpressionClass::CAST) {
				auto &cast = expressions[0]->Cast<CastExpression>();
				if (cast.Child().GetExpressionClass() == ExpressionClass::CONSTANT &&
				    cast.TargetType().GetChildren().empty()) {
					auto value = cast.Child().Cast<ConstantExpression>().GetLiteral().ToValue();
					if (value.type().id() == LogicalTypeId::VARCHAR) {
						return ConstantExpression::String(value.ToString());
					}
				}
			}
		}
		PostgresSQLTranslator translator(operators, info.default_tree);
		return translator.TranslateExpression(info.default_value);
	}

	//! Sets the default value of a column if DuckDB can evaluate it
	void SetDefaultValue(const string &schema, const string &table_label, const ColumnInfo &info,
	                     ColumnDefinition &column) {
		if (info.is_generated || (!info.has_default && info.identity_sequence.empty())) {
			return;
		}
		try {
			auto column_with_default = column.Copy();
			column_with_default.SetDefaultValue(GetDefaultValue(column, info));
			vector<unique_ptr<ParsedExpression>> expressions;
			expressions.push_back(column_with_default.DefaultValue().Copy());
			VerifyReferences(context, target, {Identifier(schema)}, std::move(expressions), nullptr);
			auto binder = Binder::CreateBinder(context);
			vector<unique_ptr<Expression>> bound_defaults;
			binder->BindDefaultValue(column_with_default, bound_defaults, target.GetName().GetIdentifierName());
			if (bound_defaults[0]->IsFoldable()) {
				// find errors now, and not when a row is inserted
				ExpressionExecutor::EvaluateScalar(context, *bound_defaults[0]);
			}
			column = std::move(column_with_default);
		} catch (std::exception &ex) {
			report.Warn(StringUtil::Format("column \"%s\" of table \"%s\" is copied without its default value: %s",
			                               column.Name().GetIdentifierName(), table_label, GetSkipReason(ex)));
		}
	}

	//! Whether DuckDB can have an index on a column that enforces the same key as the one in Postgres
	static bool SupportsKey(const LogicalType &type, const PostgresType &postgres_type, string &reason) {
		if (postgres_type.info == PostgresTypeAnnotation::NUMERIC_AS_DOUBLE) {
			reason = "different NUMERIC values can be the same DOUBLE value";
			return false;
		}
		if (type.IsNested() || type.id() == LogicalTypeId::INTERVAL || type.id() == LogicalTypeId::GEOMETRY) {
			reason = StringUtil::Format("DuckDB does not support keys of the type %s", type.ToString());
			return false;
		}
		return true;
	}

	//! The key of a table, returns nullptr and sets the reason if it is not copied
	unique_ptr<Constraint> GetKey(const PostgresTableEntry &table, const ConstraintInfo &constraint, string &reason) {
		if (constraint.has_period) {
			reason = "DuckDB does not support WITHOUT OVERLAPS";
			return nullptr;
		}
		vector<Identifier> key_columns;
		for (auto &name : constraint.columns) {
			auto index = GetColumnIndex(table, name);
			if (index == DConstants::INVALID_INDEX) {
				reason = StringUtil::Format("the column \"%s\" is not copied", name);
				return nullptr;
			}
			auto &column = table.GetColumns().GetColumn(LogicalIndex(index));
			if (!SupportsKey(column.Type(), table.postgres_types[index], reason)) {
				return nullptr;
			}
			key_columns.push_back(column.Name());
		}
		return make_uniq<UniqueConstraint>(std::move(key_columns), constraint.type == 'p');
	}

	//! Names that only differ in case are changed when a table is loaded
	static idx_t GetColumnIndex(const PostgresTableEntry &table, const string &name) {
		auto entry = std::find(table.postgres_names.begin(), table.postgres_names.end(), name);
		return entry == table.postgres_names.end() ? DConstants::INVALID_INDEX
		                                           : NumericCast<idx_t>(entry - table.postgres_names.begin());
	}

	void CopyTable(const PostgresSourceTable &source_table) {
		auto &table = source_table.entry;
		auto &label = source_table.label;
		auto schema = source_table.Schema();
		auto info = make_uniq<CreateTableInfo>(GetTargetName(schema, table.name.GetIdentifierName()));
		info->on_conflict = OnCreateConflict::ERROR_ON_CONFLICT;
		info->comment = comments[source_table.oid];
		if (source_table.kind == 'm') {
			report.Warn(StringUtil::Format("materialized view \"%s\" is copied as a table", label));
		} else if (source_table.kind == 'f') {
			report.Warn(StringUtil::Format("foreign table \"%s\" is copied as a regular table", label));
		}

		unordered_map<string, reference<ColumnInfo>> column_infos;
		for (auto &column : columns[source_table.oid]) {
			column_infos.emplace(column.name, column);
		}
		for (auto &source_column : table.GetColumns().Logical()) {
			auto &column_name = source_column.Name().GetIdentifierName();
			auto index = source_column.Logical().index;
			ColumnDefinition column(source_column.Name(), source_column.Type());
			auto entry = column_infos.find(table.postgres_names[index]);
			if (entry == column_infos.end()) {
				throw CatalogException("Cannot copy table \"%s\": the column \"%s\" was changed by another client",
				                       label, column_name);
			}
			auto &column_info = entry->second.get();
			column.SetComment(column_info.comment);
			SetDefaultValue(schema, label, column_info, column);
			auto description = StringUtil::Format("column \"%s\" of table \"%s\"", column_name, label);
			if (column_info.is_generated) {
				report.Warn("generated " + description + " is copied as a regular column");
			}
			if (column_info.has_collation) {
				report.Warn(description + " is copied without its collation");
			}
			if (table.postgres_types[index].info == PostgresTypeAnnotation::NUMERIC_AS_DOUBLE) {
				report.Warn(description + " is copied as DOUBLE, which can lose digits. The setting "
				                          "pg_numeric_as_varchar preserves them");
			}
			if (column_info.is_not_null && source_table.kind != 'f') {
				info->constraints.push_back(make_uniq<NotNullConstraint>(LogicalIndex(index)));
			}
			info->columns.AddColumn(std::move(column));
		}

		bool has_check = false;
		bool has_foreign_key = false;
		for (auto &constraint : constraints[source_table.oid]) {
			switch (constraint.type) {
			case 'c':
				has_check = true;
				break;
			case 'f':
				has_foreign_key = true;
				break;
			case 'x':
				report.Warn(StringUtil::Format("table \"%s\" is copied without the constraint \"%s\": DuckDB does not "
				                               "support EXCLUDE constraints",
				                               label, constraint.name));
				break;
			default: {
				string reason;
				auto key = GetKey(table, constraint, reason);
				if (!key) {
					report.Warn(StringUtil::Format("table \"%s\" is copied without the constraint \"%s\": %s", label,
					                               constraint.name, reason));
					break;
				}
				if (constraint.nulls_not_distinct) {
					report.Warn(StringUtil::Format("the constraint \"%s\" of table \"%s\" is copied without NULLS NOT "
					                               "DISTINCT",
					                               constraint.name, label));
				}
				info->constraints.push_back(std::move(key));
				break;
			}
			}
		}

		unique_ptr<BoundCreateTableInfo> bound_info;
		try {
			auto binder = Binder::CreateBinder(context);
			bound_info = binder->BindCreateTableInfo(std::move(info));
		} catch (std::exception &ex) {
			report.WarnSkipped("table", label, GetSkipReason(ex));
			return;
		}
		target.CreateTable(context, *bound_info);
		created_tables.emplace(source_table.oid, source_table);

		if (has_check) {
			report.Warn(StringUtil::Format("table \"%s\" is copied without its CHECK constraints", label));
		}
		if (has_foreign_key) {
			report.Warn(StringUtil::Format("table \"%s\" is copied without its FOREIGN KEY constraints", label));
		}
	}

	//===--------------------------------------------------------------------===//
	// Indexes
	//===--------------------------------------------------------------------===//
	void CopyIndex(const IndexInfo &index) {
		auto source_table = created_tables.find(index.table_oid);
		if (source_table == created_tables.end()) {
			report.WarnSkipped("index", index.label, "its table is not copied");
			return;
		}
		if (index.method != "btree" && index.method != "hash") {
			report.WarnSkipped("index", index.label,
			                   StringUtil::Format("%s indexes cannot be copied", StringUtil::Upper(index.method)));
			return;
		}
		if (!index.is_valid) {
			report.WarnSkipped("index", index.label, "it is not valid");
			return;
		}
		if (index.is_partial) {
			report.WarnSkipped("index", index.label, "DuckDB does not support partial indexes");
			return;
		}
		if (!index_names.insert(index.label).second) {
			report.WarnSkipped("index", index.label, "DuckDB cannot have two names that only differ in case");
			return;
		}
		auto &postgres_table = source_table->second.get().entry;
		auto table_name = GetTargetName(index.schema, index.table_name);
		auto &table = Catalog::GetEntry<TableCatalogEntry>(context, table_name);
		auto info = make_uniq<CreateIndexInfo>();
		info->table = table.name;
		info->index_type = "ART";
		info->constraint_type = index.is_unique ? IndexConstraintType::UNIQUE : IndexConstraintType::NONE;
		info->on_conflict = OnCreateConflict::ERROR_ON_CONFLICT;
		info->comment = index.comment;
		info->SetQualifiedName(GetTargetName(index.schema, index.name));
		try {
			for (auto &part : index.parts) {
				unique_ptr<ParsedExpression> expr;
				if (part.expression.empty()) {
					auto column_index = GetColumnIndex(postgres_table, part.column_name);
					if (column_index == DConstants::INVALID_INDEX) {
						throw BinderException("the column \"%s\" is not copied", part.column_name);
					}
					auto &column = postgres_table.GetColumns().GetColumn(LogicalIndex(column_index));
					string reason;
					if (!SupportsKey(column.Type(), postgres_table.postgres_types[column_index], reason)) {
						throw NotImplementedException(reason);
					}
					expr = make_uniq<ColumnRefExpression>(column.Name());
				} else {
					if (index.is_unique) {
						// different values of the expression would make DuckDB reject the rows
						throw NotImplementedException("DuckDB can evaluate the unique key %s differently",
						                              part.expression);
					}
					PostgresSQLTranslator translator(operators, index.tree);
					expr = translator.TranslateExpression(part.expression);
				}
				AddColumnIds(*expr, table, *info);
				info->parsed_expressions.push_back(expr->Copy());
				info->expressions.push_back(std::move(expr));
			}
			VerifyIndex(table_name, *info);
		} catch (std::exception &ex) {
			report.WarnSkipped("index", index.label, GetSkipReason(ex));
			return;
		}
		if (index.nulls_not_distinct) {
			report.Warn(StringUtil::Format("index \"%s\" is copied without NULLS NOT DISTINCT", index.label));
		}

		// as PhysicalCopyDatabase
		auto index_entry = target.CreateIndex(context, *info);
		auto &data_table = table.GetStorage();
		IndexStorageInfo storage_info(info->GetIndexName());
		storage_info.options.emplace("v1_0_0_storage", false);
		auto unbound_index = make_uniq<UnboundIndex>(info->Copy(), std::move(storage_info),
		                                             data_table.GetTableIOManager(), target.GetAttached());
		data_table.AddIndex(std::move(unbound_index), index_entry->oid);
		data_table.GetDataTableInfo()->BindIndexes(context);
	}

	static void AddColumnIds(const ParsedExpression &expr, TableCatalogEntry &table, CreateIndexInfo &info) {
		ParsedExpressionIterator::VisitExpression<ColumnRefExpression>(expr, [&](const ColumnRefExpression &column) {
			auto id = table.GetColumn(column.GetColumnName()).Oid();
			if (std::find(info.column_ids.begin(), info.column_ids.end(), id) == info.column_ids.end()) {
				info.column_ids.push_back(id);
			}
		});
	}

	//! Creating an index that cannot be bound would leave it in the catalog: plan a CREATE INDEX first
	void VerifyIndex(const QualifiedName &table_name, const CreateIndexInfo &info) {
		vector<unique_ptr<ParsedExpression>> expressions;
		for (auto &expr : info.parsed_expressions) {
			expressions.push_back(expr->Copy());
		}
		auto table_ref = make_uniq<BaseTableRef>();
		table_ref->SetQualifiedName(table_name);
		VerifyReferences(context, target, {table_name.Schema()}, std::move(expressions), std::move(table_ref));

		CreateStatement statement;
		statement.info = info.Copy();
		auto &statement_info = statement.info->Cast<CreateIndexInfo>();
		statement_info.column_ids.clear();
		statement_info.expressions.clear();
		for (auto &expr : info.parsed_expressions) {
			statement_info.expressions.push_back(expr->Copy());
		}
		auto binder = Binder::CreateBinder(context);
		binder->Bind(static_cast<SQLStatement &>(statement));
	}

	//===--------------------------------------------------------------------===//
	// Views
	//===--------------------------------------------------------------------===//
	//! Postgres writes the names of all tables with their schema. The name can also be the one of a database that is
	//! attached to DuckDB, so it is removed for the tables in the schema of the view.
	static void RemoveSchemaName(QueryNode &node, const string &schema) {
		case_insensitive_set_t cte_names;
		QueryVisitor cte_visitor;
		cte_visitor.on_node = [&](QueryNode &child) {
			for (auto &cte : child.cte_map.map) {
				cte_names.insert(cte.first.GetIdentifierName());
			}
			if (child.type == QueryNodeType::RECURSIVE_CTE_NODE) {
				cte_names.insert(child.Cast<RecursiveCTENode>().ctename.GetIdentifierName());
			}
		};
		cte_visitor.Visit(node);

		QueryVisitor visitor;
		visitor.on_table_ref = [&](TableRef &ref) {
			if (ref.type != TableReferenceType::BASE_TABLE) {
				return;
			}
			auto &table = ref.Cast<BaseTableRef>();
			auto name = table.GetQualifiedName();
			auto table_schema = name.Schema().empty() ? string() : name.Schema().GetIdentifierName();
			auto &table_name = name.Name().GetIdentifierName();
			if (table_schema.empty()) {
				if (cte_names.count(table_name) == 0) {
					throw BinderException("it uses the system table \"%s\"", table_name);
				}
				return;
			}
			if (IsSystemSchema(table_schema)) {
				// DuckDB also has an information_schema, which is not the one of the Postgres server
				throw BinderException("it uses the system table \"%s.%s\"", table_schema, table_name);
			}
			if (table_schema == schema && cte_names.count(table_name) == 0) {
				table.SetQualifiedName(QualifiedName(table.Table()));
			}
		};
		visitor.on_expression = [&](ParsedExpression &expr) {
			if (expr.GetExpressionClass() != ExpressionClass::COLUMN_REF) {
				return;
			}
			auto &names = expr.Cast<ColumnRefExpression>().ColumnNamesMutable();
			if (names.size() == 3 && names[0].GetIdentifierName() == schema) {
				names.erase(names.begin());
			}
		};
		visitor.Visit(node);
	}

	bool TryCreateView(const PostgresSourceView &source_view, ViewInfo &view) {
		unique_ptr<CreateViewInfo> info;
		PostgresSQLTranslator translator(operators, view.tree);
		try {
			info = make_uniq<CreateViewInfo>(GetTargetName(source_view.schema, source_view.name));
			info->query = translator.TranslateQuery(view.definition);
			info->on_conflict = OnCreateConflict::ERROR_ON_CONFLICT;
			info->comment = view.comment;
			RemoveSchemaName(*info->query->node, source_view.schema);
			string reason;
			auto names = CheckReferences(context, target, {Identifier(source_view.schema)}, *info->query, reason);
			if (!reason.empty()) {
				throw BinderException(reason);
			}
			if (names.size() != view.column_names.size()) {
				throw BinderException("it has other columns in DuckDB");
			}
			if (IdentifiersToStrings(names) != view.column_names) {
				info->aliases = StringsToIdentifiers(view.column_names);
			}
			for (auto &comment : view.column_comments) {
				info->column_comments_map[Identifier(comment.first)] = comment.second;
			}
			auto binder = Binder::CreateBinder(context);
			binder->BindCreateViewInfo(target, *info);
		} catch (std::exception &ex) {
			view.error = GetSkipReason(ex);
			return false;
		}
		target.CreateView(context, *info);
		auto &ambiguous_functions = translator.AmbiguousFunctions();
		if (!ambiguous_functions.empty()) {
			vector<string> sorted(ambiguous_functions.begin(), ambiguous_functions.end());
			std::sort(sorted.begin(), sorted.end());
			report.Warn(
			    StringUtil::Format("view \"%s\" is copied, but DuckDB can evaluate these functions differently: %s",
			                       source_view.label, StringUtil::Join(sorted, ", ")));
		}
		return true;
	}

	void CopyViews() {
		vector<reference<const PostgresSourceView>> pending;
		for (auto &view : source.views) {
			if (view_infos[view.oid].definition.empty()) {
				report.WarnSkipped("view", view.label, "its definition cannot be read");
				continue;
			}
			pending.push_back(view);
		}
		// a view can use a view that comes later: try again for as long as views are created
		bool created = true;
		while (created) {
			created = false;
			vector<reference<const PostgresSourceView>> failed;
			for (auto &view : pending) {
				if (TryCreateView(view.get(), view_infos[view.get().oid])) {
					created = true;
				} else {
					failed.push_back(view);
				}
			}
			pending = std::move(failed);
		}
		for (auto &view : pending) {
			report.WarnSkipped("view", view.get().label, view_infos[view.get().oid].error);
		}
	}

private:
	ClientContext &context;
	CopyFromPostgresSource &source;
	CopyDatabaseReport &report;
	Catalog &target;
	const PostgresVersion version;

	PostgresOperatorInfo operators;
	vector<TypeInfo> types;
	vector<SequenceData> sequences;
	vector<IndexInfo> indexes;
	//! By the OID of the table
	unordered_map<string, vector<ColumnInfo>> columns;
	unordered_map<string, vector<ConstraintInfo>> constraints;
	unordered_map<string, Value> comments;
	unordered_map<string, ViewInfo> view_infos;

	unordered_map<string, reference<const PostgresSourceTable>> created_tables;
	case_insensitive_set_t type_names;
	case_insensitive_set_t sequence_names;
	case_insensitive_set_t index_names;
};

//===--------------------------------------------------------------------===//
// COPY FROM DATABASE ... (SCHEMA)
//===--------------------------------------------------------------------===//
class PostgresCopySchema : public PhysicalOperator {
public:
	PostgresCopySchema(PhysicalPlan &physical_plan, vector<LogicalType> types, Identifier source_name,
	                   Identifier target_name)
	    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXTENSION, std::move(types), 1),
	      source_name(std::move(source_name)), target_name(std::move(target_name)) {
	}

	SourceResultType GetDataInternal(ExecutionContext &context, DataChunk &chunk,
	                                 OperatorSourceInput &input) const override {
		auto &source_catalog = Catalog::GetCatalog(context.client, source_name);
		auto &target_catalog = Catalog::GetCatalog(context.client, target_name);
		if (IsPostgresCatalog(target_catalog)) {
			CopyToPostgresSource source(context.client, source_catalog, target_catalog.Cast<PostgresCatalog>(), true);
			CopySchemaToPostgres(context.client, source).Copy();
		} else {
			auto &postgres_catalog = source_catalog.Cast<PostgresCatalog>();
			// other clients can have changed the tables
			postgres_catalog.ClearCache();
			CopyFromPostgresSource source(context.client, postgres_catalog, true);
			CopySchemaFromPostgres(context.client, source, target_catalog).Copy();
		}
		return SourceResultType::FINISHED;
	}

	bool IsSource() const override {
		return true;
	}

	string GetName() const override {
		return "POSTGRES_COPY_SCHEMA";
	}

private:
	Identifier source_name;
	Identifier target_name;
};

class LogicalPostgresCopySchema : public LogicalExtensionOperator {
public:
	LogicalPostgresCopySchema(Identifier source_name, Identifier target_name)
	    : source_name(std::move(source_name)), target_name(std::move(target_name)) {
	}

	PhysicalOperator &CreatePlan(ClientContext &context, PhysicalPlanGenerator &planner) override {
		return planner.Make<PostgresCopySchema>(types, source_name, target_name);
	}

	void Serialize(Serializer &serializer) const override {
		throw NotImplementedException("Cannot serialize COPY FROM DATABASE with a Postgres database");
	}

	void ResolveTypes() override {
		types = {LogicalType::BOOLEAN};
	}

private:
	Identifier source_name;
	Identifier target_name;
};

//===--------------------------------------------------------------------===//
// COPY FROM DATABASE ... (DATA)
//===--------------------------------------------------------------------===//
static void WarnMissingTable(ClientContext &context, const string &label) {
	// copying the schema has skipped the table
	CopyDatabaseReport(context, true)
	    .Warn(StringUtil::Format("skipped the rows of table \"%s\": the table does not exist in the target database",
	                             label));
}

static unique_ptr<TableRef> GetTableRef(TableCatalogEntry &table) {
	auto result = make_uniq<BaseTableRef>();
	result->SetQualifiedName(
	    table.ParentSchema().GetQualifiedName(table.name).WithCatalog(table.ParentCatalog().GetName()));
	return std::move(result);
}

//! Inserts the rows of a table into a table with the same column names in Postgres
static unique_ptr<LogicalOperator> BindCopyIntoPostgres(ClientContext &context, Binder &binder,
                                                        TableCatalogEntry &table, PostgresTableEntry &target) {
	auto &source_columns = table.GetColumns();
	for (auto &column : source_columns.Logical()) {
		if (!target.ColumnExists(column.Name())) {
			throw BinderException("Cannot copy table \"%s\": the table in the target database does not have the column "
			                      "\"%s\"",
			                      table.name.GetIdentifierName(), column.Name().GetIdentifierName());
		}
	}
	auto select_node = make_uniq<SelectNode>();
	unordered_set<idx_t> unspecified_columns;
	for (auto &column : target.GetColumns().Physical()) {
		auto index = column.Logical().index;
		if (!source_columns.ColumnExists(column.Name()) ||
		    target.column_defaults[index] == PostgresColumnDefault::GENERATED) {
			unspecified_columns.insert(column.Physical().index);
			select_node->select_list.push_back(ConstantExpression::Null());
			continue;
		}
		auto &source_column = source_columns.GetColumn(column.Name());
		unique_ptr<ParsedExpression> value = make_uniq<ColumnRefExpression>(source_column.Name(), table.name);
		auto transfer_type = GetTransferType(column.Type(), target.postgres_types[index]);
		if (transfer_type != source_column.Type()) {
			value = make_uniq<CastExpression>(transfer_type, std::move(value));
		}
		select_node->select_list.push_back(std::move(value));
	}
	select_node->from_table = GetTableRef(table);
	SelectStatement select;
	select.node = std::move(select_node);
	auto select_binder = Binder::CreateBinder(context, &binder);
	auto result =
	    make_uniq<LogicalPostgresCopyInsert>(target, binder.GenerateTableIndex(), std::move(unspecified_columns));
	result->AddChild(select_binder->Bind(static_cast<SQLStatement &>(select)).plan);
	return std::move(result);
}

static unique_ptr<LogicalOperator> BindCopyFromPostgres(Binder &binder, TableCatalogEntry &table,
                                                        const QualifiedName &target_name) {
	InsertStatement insert;
	auto &insert_node = *insert.node;
	insert_node.qualified_name = target_name;
	auto select_node = make_uniq<SelectNode>();
	for (auto &column : table.GetColumns().Logical()) {
		insert_node.columns.push_back(column.Name());
		select_node->select_list.push_back(make_uniq<ColumnRefExpression>(column.Name(), table.name));
	}
	select_node->from_table = GetTableRef(table);
	insert_node.select_statement = make_uniq<SelectStatement>();
	insert_node.select_statement->node = std::move(select_node);
	return binder.Bind(static_cast<SQLStatement &>(insert)).plan;
}

static unique_ptr<LogicalOperator> BindCopyData(ClientContext &context, Binder &binder, Catalog &source_catalog,
                                                Catalog &target_catalog) {
	vector<unique_ptr<LogicalOperator>> insert_nodes;
	if (IsPostgresCatalog(target_catalog)) {
		auto &postgres_catalog = target_catalog.Cast<PostgresCatalog>();
		// the types of the columns are not checked again while the rows are written
		postgres_catalog.ClearCache();
		CopyToPostgresSource source(context, source_catalog, postgres_catalog, false);
		for (auto &table : source.tables) {
			QualifiedName target_name(target_catalog.GetName(), Identifier(table.schema), table.entry.name);
			auto target = Catalog::GetEntry<TableCatalogEntry>(context, target_name, OnEntryNotFound::RETURN_NULL);
			if (!target) {
				WarnMissingTable(context, table.label);
				continue;
			}
			insert_nodes.push_back(
			    BindCopyIntoPostgres(context, binder, table.entry, target->Cast<PostgresTableEntry>()));
		}
	} else {
		CopyFromPostgresSource source(context, source_catalog.Cast<PostgresCatalog>(), false);
		for (auto &table : source.tables) {
			QualifiedName target_name(target_catalog.GetName(), Identifier(table.Schema()), table.entry.name);
			if (!Catalog::GetEntry<TableCatalogEntry>(context, target_name, OnEntryNotFound::RETURN_NULL)) {
				WarnMissingTable(context, table.label);
				continue;
			}
			insert_nodes.push_back(BindCopyFromPostgres(binder, table.entry, target_name));
		}
	}
	if (!insert_nodes.empty()) {
		return binder.UnionOperators(std::move(insert_nodes));
	}
	vector<unique_ptr<Expression>> row;
	row.push_back(make_uniq<BoundConstantExpression>(Value::BIGINT(0)));
	vector<vector<unique_ptr<Expression>>> rows;
	rows.push_back(std::move(row));
	unique_ptr<LogicalOperator> result = make_uniq<LogicalExpressionGet>(
	    binder.GenerateTableIndex(), vector<LogicalType> {LogicalType::BIGINT}, std::move(rows));
	result->children.push_back(make_uniq<LogicalDummyScan>(binder.GenerateTableIndex()));
	return result;
}

//===--------------------------------------------------------------------===//
// Extension
//===--------------------------------------------------------------------===//
//! Whether the catalog of the server can be read and its objects can be created. Other databases (e.g. Redshift) are
//! left to DuckDB, which only copies tables and views.
static bool IsSupportedServer(ClientContext &context, PostgresCatalog &catalog) {
	auto version = catalog.GetPostgresVersion();
	return (version.type_v == PostgresInstanceType::POSTGRES || version.type_v == PostgresInstanceType::AURORA) &&
	       version >= PostgresVersion(12, 0) && !PostgresUtils::UseInformationSchemaIntrospection(context);
}

//! Whether the statement copies into a Postgres database, or from a Postgres database into a DuckDB database. Copying
//! between Postgres databases is left to DuckDB.
static bool HandlesStatement(ClientContext &context, SQLStatement &statement) {
	if (statement.type != StatementType::COPY_DATABASE_STATEMENT) {
		return false;
	}
	auto &copy = statement.Cast<CopyDatabaseStatement>();
	auto source = Catalog::GetCatalogEntry(context, copy.from_database);
	auto target = Catalog::GetCatalogEntry(context, copy.to_database);
	if (!source || !target || source.get() == target.get() || target->IsSystemCatalog()) {
		// DuckDB reports the error
		return false;
	}
	if (IsPostgresCatalog(*source)) {
		return target->IsDuckCatalog() && IsSupportedServer(context, source->Cast<PostgresCatalog>());
	}
	return IsPostgresCatalog(*target) && IsSupportedServer(context, target->Cast<PostgresCatalog>());
}

static BoundStatement BindPostgresCopyDatabase(ClientContext &context, Binder &binder, OperatorExtensionInfo *info,
                                               SQLStatement &statement) {
	BoundStatement result;
	if (!HandlesStatement(context, statement)) {
		return result;
	}
	auto &copy = statement.Cast<CopyDatabaseStatement>();
	auto &source = Catalog::GetCatalog(context, copy.from_database);
	auto &target = Catalog::GetCatalog(context, copy.to_database);
	if (copy.copy_type == CopyDatabaseType::COPY_SCHEMA) {
		result.types = {LogicalType::BOOLEAN};
		result.names = {"Success"};
		result.plan = make_uniq<LogicalPostgresCopySchema>(source.GetName(), target.GetName());
	} else {
		result.types = {LogicalType::BIGINT};
		result.names = {"Count"};
		result.plan = BindCopyData(context, binder, source, target);
	}
	auto &properties = binder.GetStatementProperties();
	properties.return_type = StatementReturnType::NOTHING;
	properties.RegisterDBRead(source, context);
	DatabaseModificationType modification;
	modification |= DatabaseModificationType::INSERT_DATA;
	modification |= DatabaseModificationType::CREATE_CATALOG_ENTRY;
	properties.RegisterDBModify(target, context, modification);
	return result;
}

//! DuckDB only asks operator extensions to bind the statements that it fails to bind itself. It could bind some of
//! these, depending on the objects in the databases: always fail, so that all of them are handled the same way.
static void PreBindPostgresCopyDatabase(PlannerExtensionInput &input, SQLStatement &statement) {
	if (HandlesStatement(input.context, statement)) {
		throw BinderException("COPY FROM DATABASE with a Postgres database is bound by the postgres_scanner extension");
	}
}

class PostgresCopyDatabaseExtension : public OperatorExtension {
public:
	PostgresCopyDatabaseExtension() {
		Bind = BindPostgresCopyDatabase;
	}

	std::string GetName() override {
		return "postgres_copy_database";
	}

	unique_ptr<LogicalExtensionOperator> Deserialize(Deserializer &deserializer) override {
		throw NotImplementedException("Cannot deserialize COPY FROM DATABASE with a Postgres database");
	}
};

void PostgresCopyDatabase::Register(DBConfig &config) {
	PlannerExtension planner_extension;
	planner_extension.pre_bind_function = PreBindPostgresCopyDatabase;
	PlannerExtension::Register(config, std::move(planner_extension));
	OperatorExtension::Register(config, make_shared_ptr<PostgresCopyDatabaseExtension>());
}

} // namespace duckdb
