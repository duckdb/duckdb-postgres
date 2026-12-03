#include "postgres_ducklake_stats.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/exception/conversion_exception.hpp"
#include "duckdb/common/sql_identifier.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/interval.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/function/scalar_function.hpp"
#include "duckdb/main/extension/extension_loader.hpp"

// DuckLake keeps the min/max stats of a data file as DuckDB text. On Postgres it prunes files on the server, so it
// compares a filter constant with the stats bounds in Postgres SQL, which these functions write. A NULL result means
// that the constant or the bounds cannot be compared on Postgres, so the files are not pruned. The _v1 suffix names
// this stats text format, so that a DuckLake that changes the format asks for other functions instead of these.

namespace duckdb {

namespace {

enum class StatsBound : uint8_t { ORDERING, MIN, MAX };

//! Whether DuckLake compares the stats of the type by value instead of as text
bool RequiresValueComparison(const LogicalType &type) {
	return type.IsNumeric() || type.IsTemporal() || type.id() == LogicalTypeId::BOOLEAN;
}

bool ValueIsFinite(const Value &value) {
	if (!value.type().IsFloating()) {
		return true;
	}
	return Value::IsFinite(value.GetValue<double>());
}

//! The text expression compared byte for byte, as DuckDB compares text
string WithBinaryCollation(const string &expression) {
	return "(" + expression + " COLLATE \"C\")";
}

//! A bound that is unknown widens to the end of the range
string BoundOrInfinity(const string &bound, const string &type_name, StatsBound stats_bound) {
	return StringUtil::Format("COALESCE(%s, CAST('%s' AS %s))", bound,
	                          stats_bound == StatsBound::MIN ? "-infinity" : "infinity", type_name);
}

bool HasFourDigitDatePrefix(const string &value) {
	return value.size() >= 10 && StringUtil::CharacterIsDigit(value[0]) && StringUtil::CharacterIsDigit(value[1]) &&
	       StringUtil::CharacterIsDigit(value[2]) && StringUtil::CharacterIsDigit(value[3]) && value[4] == '-' &&
	       StringUtil::CharacterIsDigit(value[5]) && StringUtil::CharacterIsDigit(value[6]) && value[7] == '-' &&
	       StringUtil::CharacterIsDigit(value[8]) && StringUtil::CharacterIsDigit(value[9]);
}

bool IsInfinityLiteral(const string &value) {
	return value == "infinity" || value == "-infinity";
}

bool IsPostgresTemporalStatsType(const LogicalType &type) {
	switch (type.id()) {
	case LogicalTypeId::DATE:
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_SEC:
	case LogicalTypeId::TIMESTAMP_MS:
	case LogicalTypeId::TIMESTAMP_TZ:
	case LogicalTypeId::TIMESTAMP_NS:
	case LogicalTypeId::TIMESTAMP_TZ_NS:
	case LogicalTypeId::TIME:
	case LogicalTypeId::TIME_NS:
		return true;
	default:
		return false;
	}
}

bool IsNanosecondTemporalType(const LogicalType &type) {
	return type.id() == LogicalTypeId::TIMESTAMP_NS || type.id() == LogicalTypeId::TIMESTAMP_TZ_NS ||
	       type.id() == LogicalTypeId::TIME_NS;
}

bool IsTimeOfDayType(const LogicalType &type) {
	return type.id() == LogicalTypeId::TIME || type.id() == LogicalTypeId::TIME_NS;
}

string GetPostgresStatsType(const LogicalType &type) {
	switch (type.id()) {
	case LogicalTypeId::BOOLEAN:
		return "BOOLEAN";
	case LogicalTypeId::TINYINT:
	case LogicalTypeId::SMALLINT:
		return "SMALLINT";
	case LogicalTypeId::INTEGER:
	case LogicalTypeId::UTINYINT:
	case LogicalTypeId::USMALLINT:
		return "INTEGER";
	case LogicalTypeId::BIGINT:
	case LogicalTypeId::UINTEGER:
		return "BIGINT";
	case LogicalTypeId::UBIGINT:
	case LogicalTypeId::HUGEINT:
	case LogicalTypeId::UHUGEINT:
		return "NUMERIC";
	case LogicalTypeId::FLOAT:
		return "REAL";
	case LogicalTypeId::DOUBLE:
		return "DOUBLE PRECISION";
	case LogicalTypeId::DATE:
		return "DATE";
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_SEC:
	case LogicalTypeId::TIMESTAMP_MS:
	case LogicalTypeId::TIMESTAMP_NS:
	case LogicalTypeId::TIME:
	case LogicalTypeId::TIME_NS:
		return "TIMESTAMP";
	case LogicalTypeId::TIMESTAMP_TZ:
	case LogicalTypeId::TIMESTAMP_TZ_NS:
		return "TIMESTAMPTZ";
	case LogicalTypeId::DECIMAL:
		return type.ToString();
	default:
		return string();
	}
}

bool CanCastPostgresStatsForValueComparison(const LogicalType &type) {
	return type.IsNumeric() || type.id() == LogicalTypeId::BOOLEAN || IsPostgresTemporalStatsType(type);
}

bool CanCastPostgresTemporalValue(const Value &value, const LogicalType &type) {
	auto string_value = value.ToString();
	if (IsInfinityLiteral(string_value)) {
		return true;
	}
	if (!HasFourDigitDatePrefix(string_value)) {
		return false;
	}
	return type.id() != LogicalTypeId::DATE || string_value.size() == 10;
}

string ValueSql(const Value &value, const LogicalType &type) {
	if (value.IsNull() || value.ToString().find('\0') != string::npos || type.id() == LogicalTypeId::BLOB) {
		return string();
	}
	if (RequiresValueComparison(type) && (!CanCastPostgresStatsForValueComparison(type) || !ValueIsFinite(value))) {
		return string();
	}
	if (type.id() == LogicalTypeId::UUID) {
		// canonical text sorts like the bytes
		return WithBinaryCollation(SQLString::ToString(value.ToString()));
	}
	if (!RequiresValueComparison(type) && type.id() != LogicalTypeId::VARCHAR) {
		return string();
	}
	if (IsTimeOfDayType(type)) {
		// Anchor time to the epoch date so timestamp bounds can widen without wrapping.
		auto micros = value.GetValueUnsafe<int64_t>();
		if (type.id() == LogicalTypeId::TIME_NS) {
			micros /= Interval::NANOS_PER_MICRO;
		}
		return ValueSql(Value::TIMESTAMP(timestamp_t(micros)), LogicalType::TIMESTAMP);
	}
	if (IsNanosecondTemporalType(type)) {
		// postgres keeps microseconds, so floor the constant and widen the stats bounds to match
		auto nanos = value.GetValueUnsafe<int64_t>();
		if (timestamp_t(nanos).IsFinite()) {
			auto micros = nanos / Interval::NANOS_PER_MICRO - (nanos % Interval::NANOS_PER_MICRO < 0 ? 1 : 0);
			auto floored = type.id() == LogicalTypeId::TIMESTAMP_NS ? Value::TIMESTAMP(timestamp_t(micros))
			                                                        : Value::TIMESTAMPTZ(timestamp_tz_t(micros));
			return ValueSql(floored, floored.type());
		}
	}
	if (IsPostgresTemporalStatsType(type) && !CanCastPostgresTemporalValue(value, type)) {
		return string();
	}
	if (type.id() == LogicalTypeId::FLOAT) {
		// a bare number is NUMERIC, which compares with REAL bounds as DOUBLE PRECISION
		return "CAST(" + value.ToString() + " AS " + GetPostgresStatsType(type) + ")";
	}
	if (type.IsNumeric()) {
		return value.ToString();
	}
	auto literal = SQLString::ToString(value.ToString());
	if (type.id() == LogicalTypeId::VARCHAR) {
		return WithBinaryCollation(literal);
	}
	if (IsPostgresTemporalStatsType(type)) {
		return literal + "::" + GetPostgresStatsType(type);
	}
	if (type.id() == LogicalTypeId::BOOLEAN) {
		return literal + "::BOOLEAN";
	}
	return string();
}

//! The constant as a value of the column type, a number of another numeric type only when it converts exactly
optional<Value> ConstantOfColumnType(const Value &value, const LogicalType &type) {
	if (value.type() == type) {
		return value;
	}
	if (value.IsNull() || !value.type().IsNumeric() || !type.IsNumeric()) {
		return nullopt;
	}
	auto converted = value.DefaultTryCastAs(type, nullptr, true);
	if (!converted) {
		return nullopt;
	}
	// a cast to an integer rounds and a cast to a float loses digits, so the value has to come back unchanged
	auto round_trip = converted->DefaultTryCastAs(value.type(), nullptr, true);
	if (!round_trip || !Value::NotDistinctFrom(*round_trip, value)) {
		return nullopt;
	}
	return converted;
}

string TryValueSql(const Value &value, const LogicalType &type) {
	auto constant = ConstantOfColumnType(value, type);
	if (!constant) {
		// the SQL is chosen by the column type, so a constant of another type could be read as other SQL
		return string();
	}
	try {
		return ValueSql(*constant, type);
	} catch (ConversionException &) {
		// a timestamp outside the range its type can print
		return string();
	}
}

string PostgresSafeTemporalStatsCast(const string &stats, const LogicalType &type) {
	string regex;
	auto fraction = IsNanosecondTemporalType(type) ? "9" : "6";
	auto value = stats;
	if (IsNanosecondTemporalType(type)) {
		value = StringUtil::Format("regexp_replace(%s, '(\\.[0-9]{6})[0-9]+', '\\1')", stats);
	}
	if (IsTimeOfDayType(type)) {
		regex = StringUtil::Format("'^(([01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9](\\.[0-9]{1,%s})?|24:00:00(\\.0+)?)$'",
		                           fraction);
		return StringUtil::Format("(CASE WHEN %s ~ %s THEN DATE '1970-01-01' + %s::TIME END)", stats, regex, value);
	}
	if (type.id() == LogicalTypeId::DATE) {
		regex = "'^[0-9]{4}-(0[1-9]|1[0-2])-([0][1-9]|[12][0-9]|3[01])$'";
	} else if (type.id() == LogicalTypeId::TIMESTAMP_TZ || type.id() == LogicalTypeId::TIMESTAMP_TZ_NS) {
		regex = StringUtil::Format("'^[0-9]{4}-(0[1-9]|1[0-2])-([0][1-9]|[12][0-9]|3[01]) "
		                           "([01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9](\\.[0-9]{1,%s})?"
		                           "(Z|[+-](0[0-9]|1[0-5])(:[0-5][0-9])?)$'",
		                           fraction);
	} else {
		regex = StringUtil::Format("'^[0-9]{4}-(0[1-9]|1[0-2])-([0][1-9]|[12][0-9]|3[01])"
		                           "( ([01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9](\\.[0-9]{1,%s})?)?$'",
		                           fraction);
	}

	auto year = StringUtil::Format("substring(%s FROM 1 FOR 4)::INTEGER", stats);
	auto month = StringUtil::Format("substring(%s FROM 6 FOR 2)::INTEGER", stats);
	auto day = StringUtil::Format("substring(%s FROM 9 FOR 2)::INTEGER", stats);
	auto max_day = StringUtil::Format(
	    "(CASE WHEN %s = 2 THEN CASE WHEN mod(%s, 4) = 0 AND (mod(%s, 100) <> 0 OR mod(%s, 400) = 0) "
	    "THEN 29 ELSE 28 END WHEN %s IN (4, 6, 9, 11) THEN 30 ELSE 31 END)",
	    month, year, year, year, month);
	auto valid_date = StringUtil::Format("%s > 0 AND %s <= %s", year, day, max_day);
	return StringUtil::Format(
	    "(CASE WHEN %s ~ %s THEN CASE WHEN %s THEN %s::%s END WHEN %s IN ('infinity', '-infinity') THEN %s::%s END)",
	    stats, regex, valid_date, value, GetPostgresStatsType(type), stats, stats, GetPostgresStatsType(type));
}

string StatsSql(const string &stats, const LogicalType &type, StatsBound stats_bound) {
	if (IsPostgresTemporalStatsType(type)) {
		auto cast = PostgresSafeTemporalStatsCast(stats, type);
		if (stats_bound == StatsBound::ORDERING) {
			return cast;
		}
		if (IsNanosecondTemporalType(type)) {
			// widen truncated bounds by a microsecond
			cast = StringUtil::Format("(%s %s INTERVAL '1 microsecond')", cast,
			                          stats_bound == StatsBound::MIN ? "-" : "+");
		}
		return BoundOrInfinity(cast, GetPostgresStatsType(type), stats_bound);
	}
	if (CanCastPostgresStatsForValueComparison(type)) {
		return stats + "::" + GetPostgresStatsType(type);
	}
	if (type.id() == LogicalTypeId::VARCHAR || type.id() == LogicalTypeId::UUID) {
		return WithBinaryCollation(stats);
	}
	return string();
}

StatsBound ParseStatsBound(const Value &bound) {
	if (!bound.IsNull()) {
		auto &name = StringValue::Get(bound);
		if (StringUtil::CIEquals(name, "ordering")) {
			return StatsBound::ORDERING;
		}
		if (StringUtil::CIEquals(name, "min")) {
			return StatsBound::MIN;
		}
		if (StringUtil::CIEquals(name, "max")) {
			return StatsBound::MAX;
		}
	}
	throw InvalidInputException("postgres_ducklake_stats_sql_v1: bound must be 'ordering', 'min' or 'max', not %s",
	                            bound.IsNull() ? string("NULL") : bound.ToSQLString());
}

Value SqlOrNull(const string &sql) {
	return sql.empty() ? Value(LogicalType::VARCHAR) : Value(sql);
}

//! postgres_ducklake_value_sql_v1(value, column_type): the SQL of a filter constant, column_type has the column type
void PostgresDuckLakeValueSqlFun(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &value_vector = args.data[0];
	auto &column_type = args.data[1].GetType();
	for (idx_t row = 0; row < args.size(); row++) {
		result.SetValue(row, SqlOrNull(TryValueSql(value_vector.GetValue(row), column_type)));
	}
}

//! postgres_ducklake_stats_sql_v1(stats, column_type, bound): the SQL of the stats expression as a bound of the column
void PostgresDuckLakeStatsSqlFun(DataChunk &args, ExpressionState &state, Vector &result) {
	auto &stats_vector = args.data[0];
	auto &column_type = args.data[1].GetType();
	auto &bound_vector = args.data[2];
	for (idx_t row = 0; row < args.size(); row++) {
		auto stats_bound = ParseStatsBound(bound_vector.GetValue(row));
		auto stats = stats_vector.GetValue(row);
		if (stats.IsNull()) {
			result.SetValue(row, Value(LogicalType::VARCHAR));
			continue;
		}
		result.SetValue(row, SqlOrNull(StatsSql(StringValue::Get(stats), column_type, stats_bound)));
	}
}

} // anonymous namespace

void RegisterDuckLakeStatsFunctions(ExtensionLoader &loader) {
	// the column type is the type of the second argument, a typed NULL such as NULL::DATE, which must not make the
	// result NULL
	auto value_sql = ScalarFunction("postgres_ducklake_value_sql_v1", {LogicalType::ANY, LogicalType::ANY},
	                                LogicalType::VARCHAR, PostgresDuckLakeValueSqlFun);
	value_sql.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	value_sql.SetFallible();
	loader.RegisterFunction(value_sql);

	auto stats_sql =
	    ScalarFunction("postgres_ducklake_stats_sql_v1", {LogicalType::VARCHAR, LogicalType::ANY, LogicalType::VARCHAR},
	                   LogicalType::VARCHAR, PostgresDuckLakeStatsSqlFun);
	stats_sql.SetNullHandling(FunctionNullHandling::SPECIAL_HANDLING);
	stats_sql.SetFallible();
	loader.RegisterFunction(stats_sql);
}

} // namespace duckdb
