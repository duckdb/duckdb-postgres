#include "postgres_filter_pushdown.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "postgres_scanner.hpp"
#include "postgres_utils.hpp"

#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"

#include "dbconnector/query/query_writer.hpp"

#include "dbconnector/table_scan/filter_pushdown.hpp"
#include "dbconnector/table_scan/filter_util.hpp"

#include <cmath>

namespace duckdb {

static string WriteDistinctFrom(ExpressionType distinct_type, const string &column_name,
                                const string &constant_string) {
	switch (distinct_type) {
	case ExpressionType::COMPARE_DISTINCT_FROM:
		return StringUtil::Format("%s %s %s", column_name, "IS DISTINCT FROM", constant_string);
	case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
		return StringUtil::Format("%s %s %s", column_name, "IS NOT DISTINCT FROM", constant_string);
	default:
		throw InvalidInputException("Unsupported DISTINCT FROM comparion type: %s", EnumUtil::ToString(distinct_type));
	}
}

static dbconnector::table_scan::FilterPushdown::Config
CreatePostgresConfig(PostgresInstanceType instance_type = PostgresInstanceType::POSTGRES) {
	using namespace dbconnector;

	if (instance_type == PostgresInstanceType::REDSHIFT) {
		// Redshift does not understand the '\x...' bytea hex format, '\x41'::BYTEA is read as the bytes "x41"
		return table_scan::FilterPushdown::CreateConfig('"', '\'', query::QuoteEscapeStyle::DOUBLE_QUOTE, "FROM_HEX('",
		                                                "')", "C", WriteDistinctFrom);
	}
	return table_scan::FilterPushdown::CreateConfig('"', '\'', query::QuoteEscapeStyle::DOUBLE_QUOTE, "'\\x",
	                                                "'::BYTEA", "C", WriteDistinctFrom);
}

//! Replace the FLOAT constants of the filter with DOUBLE constants that hold the same value
static void WidenFloatConstants(unique_ptr<Expression> &expr) {
	switch (expr->GetExpressionClass()) {
	case ExpressionClass::BOUND_CONSTANT: {
		auto &constant = expr->Cast<BoundConstantExpression>();
		auto &value = constant.GetValue();
		if (value.type().id() != LogicalTypeId::FLOAT || value.IsNull()) {
			return;
		}
		auto float_value = FloatValue::Get(value);
		if (!Value::FloatIsFinite(float_value) || (float_value == 0 && std::signbit(float_value))) {
			// written as a typed literal, e.g. '-inf'::FLOAT
			return;
		}
		expr = constant.WithValue(Value::DOUBLE(float_value));
		return;
	}
	case ExpressionClass::BOUND_FUNCTION: {
		// the optional filters keep the filter that is pushed down in their bind data
		auto &func = expr->Cast<BoundFunctionExpression>();
		auto &function_name = func.Function().GetName();
		if (func.BindInfo() && function_name == OptionalFilterScalarFun::NAME) {
			auto &data = func.BindInfoMutable().write().Cast<OptionalFilterFunctionData>();
			if (data.child_filter_expr) {
				WidenFloatConstants(data.child_filter_expr);
			}
		} else if (func.BindInfo() && function_name == SelectivityOptionalFilterScalarFun::NAME) {
			auto &data = func.BindInfoMutable().write().Cast<SelectivityOptionalFilterFunctionData>();
			if (data.child_filter_expr) {
				WidenFloatConstants(data.child_filter_expr);
			}
		}
		break;
	}
	default:
		break;
	}
	ExpressionIterator::EnumerateChildren(*expr, [](unique_ptr<Expression> &child) { WidenFloatConstants(child); });
}

//! Whether the filter has a string constant that ends with a blank
static bool HasTrailingBlankConstant(const Expression &expr) {
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::BOUND_CONSTANT: {
		auto &value = expr.Cast<BoundConstantExpression>().GetValue();
		if (value.IsNull() || value.type().id() != LogicalTypeId::VARCHAR) {
			return false;
		}
		auto &str = StringValue::Get(value);
		return !str.empty() && str.back() == ' ';
	}
	case ExpressionClass::BOUND_FUNCTION: {
		// the optional filters keep the filter that is pushed down in their bind data
		auto &func = expr.Cast<BoundFunctionExpression>();
		auto &function_name = func.Function().GetName();
		if (func.BindInfo() && function_name == OptionalFilterScalarFun::NAME) {
			auto &data = func.BindInfo()->Cast<OptionalFilterFunctionData>();
			if (data.child_filter_expr && HasTrailingBlankConstant(*data.child_filter_expr)) {
				return true;
			}
		} else if (func.BindInfo() && function_name == SelectivityOptionalFilterScalarFun::NAME) {
			auto &data = func.BindInfo()->Cast<SelectivityOptionalFilterFunctionData>();
			if (data.child_filter_expr && HasTrailingBlankConstant(*data.child_filter_expr)) {
				return true;
			}
		}
		break;
	}
	default:
		break;
	}
	bool result = false;
	ExpressionIterator::EnumerateChildren(
	    expr, [&](const Expression &child) { result = result || HasTrailingBlankConstant(child); });
	return result;
}

//! Whether the name of a column type (PostgresBindData::postgres_type_names) is the name of this built-in type
static bool IsBuiltinType(const string &type_name, const string &name) {
	auto quoted_name = PostgresUtils::WriteIdentifier(name);
	return type_name == quoted_name || type_name == "\"pg_catalog\"." + quoted_name;
}

//! DuckDB reads the values of many Postgres types as strings (VARCHAR) and compares them as strings, while Postgres
//! compares a column with a string constant as values of the type of the column: CITEXT ignores the case,
//! CHARACTER(n) the trailing blanks, INET the notation of the address, JSON has no comparison operators. The
//! filters of these columns compare the string that DuckDB reads: returns the cast that is added to the column,
//! an empty string when Postgres compares the column as the same string already.
static string GetStringCast(const PostgresBindData &bind_data, column_t column_id, const Expression &filter_expr) {
	if (bind_data.instance_type == PostgresInstanceType::REDSHIFT) {
		// another dialect, e.g. TEXT is VARCHAR(256) there
		return string();
	}
	if (column_id >= bind_data.types.size() || column_id >= bind_data.postgres_types.size() ||
	    bind_data.types[column_id].id() != LogicalTypeId::VARCHAR) {
		return string();
	}
	string type_name;
	if (column_id < bind_data.postgres_type_names.size()) {
		type_name = bind_data.postgres_type_names[column_id];
	}
	switch (bind_data.postgres_types[column_id].info) {
	case PostgresTypeAnnotation::CAST_TO_VARCHAR:
		// the column is read with this cast
		return "::VARCHAR";
	case PostgresTypeAnnotation::JSONB:
		return "::TEXT";
	case PostgresTypeAnnotation::FIXED_LENGTH_CHAR:
		if (IsBuiltinType(type_name, "char")) {
			// the single-byte "char" type: Postgres compares the first byte of the constant
			return "::TEXT";
		}
		// CHARACTER(n) is read without the trailing blanks, that is what the cast to TEXT returns. Postgres ignores
		// the trailing blanks of both sides, so it compares the same strings unless a constant has them
		return HasTrailingBlankConstant(filter_expr) ? "::TEXT" : string();
	case PostgresTypeAnnotation::STANDARD:
		if (type_name.empty() || IsBuiltinType(type_name, "text") || IsBuiltinType(type_name, "varchar")) {
			return string();
		}
		// e.g. JSON
		return "::TEXT";
	default:
		return string();
	}
}

//! A FLOAT constant that is written with the digits DuckDB prints it with ("0.1") is read by Postgres as a NUMERIC
//! value, and a REAL column is compared with it as DOUBLE PRECISION values - where the stored 0.1
//! (0.100000001490116...) is not equal to it. DuckDB compares both as FLOAT values, so the constants are written
//! with their exact values instead, as DOUBLE constants ("0.10000000149011612"): the comparison of the column with
//! them in DOUBLE PRECISION is the comparison of the FLOAT values. The constants are looked for in the filters of
//! all columns, a filter on a field of a composite type column has them too. The column is written with the cast
//! to the string that DuckDB reads, if there is one (GetStringCast).
static string TransformColumnFilter(const dbconnector::table_scan::FilterPushdown::Config &config,
                                    const string &column_name, const string &string_cast, const Expression &expr) {
	using namespace dbconnector;

	auto double_expr = expr.Copy();
	WidenFloatConstants(double_expr);
	auto quoted_name = query::QueryWriter::WriteQuotedAndEscaped(config.identifier_config, column_name);
	return table_scan::FilterPushdown::TransformFilterExpression(config, quoted_name + string_cast, *double_expr);
}

bool PostgresFilterPushdown::CanPushExpressionDown(ClientContext &, const LogicalGet &get, Expression &expr) {
	if (!get.GetExpressionColumn(expr).IsValid()) {
		return false;
	}
	using dbconnector::table_scan::FilterPushdown;

	auto config = CreatePostgresConfig();
	string filter = FilterPushdown::TransformFilterExpression(config, "dummy", expr);
	return !filter.empty();
}

string PostgresFilterPushdown::TransformFilters(const vector<column_t> &column_ids,
                                                optional_ptr<TableFilterSet> filters,
                                                const PostgresBindData &bind_data) {
	using namespace dbconnector;
	auto &names = bind_data.names;
	if (!filters || !filters->HasFilters()) {
		// no filters
		return string();
	}
	string result;
	for (auto &entry : filters->ColumnFilters()) {
		string column_name;
		auto column_id = column_ids[entry.GetIndex()];
		if (IsVirtualColumn(column_id)) {
			column_name = "ctid";
		} else {
			column_name = names[column_id];
		}
		auto &filter = entry.Filter();
		auto config = CreatePostgresConfig(bind_data.instance_type);
		auto &expr = table_scan::FilterUtil::GetExpression(filter, "PostgresFilterPushdown::TransformFilters");
		string filter_text;
		if (column_id == POSTGRES_COLUMN_IDENTIFIER_TABLE_OID) {
			// a system column of Postgres: unlike rowid (that is NULL in a scan with filters) it has a value
			filter_text = table_scan::FilterPushdown::TransformFilterExpression(config, "tableoid", expr);
		} else if (IsVirtualColumn(column_id)) {
			filter_text = table_scan::FilterPushdown::TransformFilter(config, column_name, filter, column_id);
		} else {
			auto string_cast = GetStringCast(bind_data, column_id, expr);
			filter_text = TransformColumnFilter(config, column_name, string_cast, expr);
		}

		if (filter_text.empty()) {
			if (table_scan::FilterUtil::IsInternalFilter(filter)) {
				continue;
			}
			throw NotImplementedException(
			    "Unsupported filter pushdown, use 'pg_enable_filter_pushdown=FALSE' to disable pushdowns."
			    " Problematic filter: \"%s\"",
			    table_scan::FilterUtil::ToString(filter));
		}
		if (!result.empty()) {
			result += " AND ";
		}
		result += filter_text;
	}
	return result;
}

} // namespace duckdb
