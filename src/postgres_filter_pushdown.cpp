#include "postgres_filter_pushdown.hpp"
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
static void WidenFloatConstants(Expression &expr) {
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::BOUND_CONSTANT: {
		auto &constant = expr.Cast<BoundConstantExpression>();
		auto &value = constant.GetValue();
		if (value.type().id() != LogicalTypeId::FLOAT || value.IsNull()) {
			return;
		}
		auto float_value = FloatValue::Get(value);
		if (!Value::FloatIsFinite(float_value) || (float_value == 0 && std::signbit(float_value))) {
			// written as a typed literal, e.g. '-inf'::FLOAT
			return;
		}
		constant.SetValue(Value::DOUBLE(float_value));
		return;
	}
	case ExpressionClass::BOUND_FUNCTION: {
		// the optional filters keep the filter that is pushed down in their bind data
		auto &func = expr.Cast<BoundFunctionExpression>();
		auto &function_name = func.Function().GetName();
		if (func.BindInfo() && function_name == OptionalFilterScalarFun::NAME) {
			auto &data = func.BindInfoMutable()->Cast<OptionalFilterFunctionData>();
			if (data.child_filter_expr) {
				WidenFloatConstants(*data.child_filter_expr);
			}
		} else if (func.BindInfo() && function_name == SelectivityOptionalFilterScalarFun::NAME) {
			auto &data = func.BindInfoMutable()->Cast<SelectivityOptionalFilterFunctionData>();
			if (data.child_filter_expr) {
				WidenFloatConstants(*data.child_filter_expr);
			}
		}
		break;
	}
	default:
		break;
	}
	ExpressionIterator::EnumerateChildren(expr, [](Expression &child) { WidenFloatConstants(child); });
}

//! A FLOAT constant that is written with the digits DuckDB prints it with ("0.1") is read by Postgres as a NUMERIC
//! value, and a REAL column is compared with it as DOUBLE PRECISION values - where the stored 0.1
//! (0.100000001490116...) is not equal to it. DuckDB compares both as FLOAT values, so the constants are written
//! with their exact values instead, as DOUBLE constants ("0.10000000149011612"): the comparison of the column with
//! them in DOUBLE PRECISION is the comparison of the FLOAT values. The constants are looked for in the filters of
//! all columns, a filter on a field of a composite type column has them too.
static string TransformColumnFilter(const dbconnector::table_scan::FilterPushdown::Config &config,
                                    const string &column_name, const TableFilter &filter) {
	using namespace dbconnector;

	auto &expr = table_scan::FilterUtil::GetExpression(filter, "PostgresFilterPushdown::TransformFilters");
	auto double_expr = expr.Copy();
	WidenFloatConstants(*double_expr);
	auto quoted_name = query::QueryWriter::WriteQuotedAndEscaped(config.identifier_config, column_name);
	return table_scan::FilterPushdown::TransformFilterExpression(config, quoted_name, *double_expr);
}

bool PostgresFilterPushdown::CanPushExpressionDown(ClientContext &, const LogicalGet &, Expression &expr) {
	using dbconnector::table_scan::FilterPushdown;

	auto config = CreatePostgresConfig();
	string filter = FilterPushdown::TransformFilterExpression(config, "dummy", expr);
	return !filter.empty();
}

string PostgresFilterPushdown::TransformFilters(const vector<column_t> &column_ids,
                                                optional_ptr<TableFilterSet> filters, const vector<string> &names,
                                                PostgresInstanceType instance_type) {
	using namespace dbconnector;
	if (!filters || !filters->HasFilters()) {
		// no filters
		return string();
	}
	string result;
	for (auto &entry : *filters) {
		string column_name;
		auto column_id = column_ids[entry.GetIndex()];
		if (IsVirtualColumn(column_id)) {
			column_name = "ctid";
		} else {
			column_name = names[column_id];
		}
		auto &filter = entry.Filter();
		auto config = CreatePostgresConfig(instance_type);
		string filter_text;
		if (column_id == POSTGRES_COLUMN_IDENTIFIER_TABLE_OID) {
			// a system column of Postgres: unlike rowid (that is NULL in a scan with filters) it has a value
			auto &expr = table_scan::FilterUtil::GetExpression(filter, "PostgresFilterPushdown::TransformFilters");
			filter_text = table_scan::FilterPushdown::TransformFilterExpression(config, "tableoid", expr);
		} else if (IsVirtualColumn(column_id)) {
			filter_text = table_scan::FilterPushdown::TransformFilter(config, column_name, filter, column_id);
		} else {
			filter_text = TransformColumnFilter(config, column_name, filter);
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
