#include "postgres_column_check.hpp"

#include "duckdb/common/error_data.hpp"
#include "duckdb/planner/expression/bound_subquery_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/logical_operator_visitor.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_insert.hpp"
#include "duckdb/planner/operator/logical_merge_into.hpp"
#include "duckdb/planner/operator/logical_update.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "postgres_scanner.hpp"
#include "postgres_utils.hpp"
#include "storage/postgres_table_entry.hpp"

namespace duckdb {

bool PostgresColumnCheck::IsEnabled(ClientContext &context) {
	Value check_column_types;
	if (context.TryGetCurrentSetting("pg_check_column_types", check_column_types) && !check_column_types.IsNull()) {
		return BooleanValue::Get(check_column_types);
	}
	return true;
}

string PostgresColumnCheck::GetReadCast(const PostgresBindData &bind_data, column_t column_id) {
	auto &postgres_type = bind_data.postgres_types[column_id];
	if (postgres_type.info == PostgresTypeAnnotation::CAST_TO_VARCHAR) {
		return "::VARCHAR";
	}
	if (bind_data.types[column_id].id() == LogicalTypeId::LIST &&
	    postgres_type.info == PostgresTypeAnnotation::STANDARD && !postgres_type.children.empty() &&
	    postgres_type.children[0].info == PostgresTypeAnnotation::CAST_TO_VARCHAR) {
		return "::VARCHAR[]";
	}
	return string();
}

//! Whether the column can be read incorrectly when its type has changed
static bool RequiresCheck(const PostgresBindData &bind_data, column_t column_id) {
	if (IsVirtualColumn(column_id)) {
		return false;
	}
	if (bind_data.instance_type == PostgresInstanceType::REDSHIFT &&
	    bind_data.postgres_column_types[column_id].oid == 0) {
		// a late-binding view: the types of its columns are only known by their formatted names
		return false;
	}
	// Postgres converts a column that is read with a cast, whatever its type is
	return PostgresColumnCheck::GetReadCast(bind_data, column_id).empty();
}

static string GetTableName(const PostgresBindData &bind_data) {
	return PostgresUtils::WriteIdentifier(bind_data.schema_name) + "." +
	       PostgresUtils::WriteIdentifier(bind_data.table_name);
}

[[noreturn]] static void ThrowChanged(const PostgresBindData &bind_data, const string &message) {
	unordered_map<string, string> error_info {{PostgresColumnCheck::COLUMN_TYPE_CHANGED, bind_data.table_name}};
	throw Exception(error_info, ExceptionType::INVALID_INPUT, message);
}

static void VerifyColumn(const PostgresBindData &bind_data, column_t column_id, PGresult *result, idx_t result_index) {
	PostgresColumnType column_type;
	column_type.oid = PQftype(result, NumericCast<int>(result_index));
	column_type.type_modifier = PQfmod(result, NumericCast<int>(result_index));
	if (PostgresUtils::ColumnTypeMatches(bind_data.instance_type, bind_data.type_config, column_type,
	                                     bind_data.postgres_column_types[column_id], bind_data.types[column_id],
	                                     bind_data.postgres_types[column_id])) {
		return;
	}
	auto type_name = bind_data.types[column_id].ToString();
	if (bind_data.table_name.empty()) {
		ThrowChanged(bind_data, StringUtil::Format("The type of the column \"%s\" of the Postgres query was changed "
		                                           "since the query was prepared, it is not %s any more. Prepare "
		                                           "the query again",
		                                           bind_data.names[column_id], type_name));
	}
	ThrowChanged(bind_data,
	             StringUtil::Format("The type of the column \"%s\" of the Postgres table %s was changed since the "
	                                "table was loaded into the catalog, it is not %s any more. Run the query again "
	                                "(in a new transaction) to use the current definition of the table",
	                                bind_data.names[column_id], GetTableName(bind_data), type_name));
}

void PostgresColumnCheck::VerifyScanResult(const PostgresBindData &bind_data, const vector<column_t> &column_ids,
                                           PGresult *result, bool text_format) {
	if (NumericCast<idx_t>(PQnfields(result)) < column_ids.size()) {
		// only possible for a query that is executed as it is ("TABLE t"), a scan of a table names its columns
		ThrowChanged(bind_data, StringUtil::Format("The Postgres query returns %d columns instead of %llu, a table "
		                                           "was changed since the query was prepared. Prepare the query again",
		                                           PQnfields(result), column_ids.size()));
	}
	for (idx_t i = 0; i < column_ids.size(); i++) {
		auto column_id = column_ids[i];
		if (!RequiresCheck(bind_data, column_id)) {
			continue;
		}
		if (text_format && bind_data.types[column_id].id() == LogicalTypeId::VARCHAR) {
			// the text of any value is a string
			continue;
		}
		VerifyColumn(bind_data, column_id, result, i);
	}
}

static void CheckDescribed(PostgresConnection &con, const PostgresDescribeCommand &command) {
	for (auto &result : {command.prepare_result.get(), command.describe_result.get()}) {
		PGresult *res = result ? result->res : nullptr;
		if (PQresultStatus(res) != PGRES_COMMAND_OK) {
			throw BinderException(PostgresUtils::GetErrorInfo(res),
			                      "Failed to check the types of Postgres columns: " +
			                          PostgresUtils::GetErrorMessage(res, con.GetConn()));
		}
	}
}

void PostgresColumnCheck::DescribeTable(ClientContext &context, PostgresConnection &con,
                                        const PostgresBindData &bind_data, const vector<column_t> &column_ids) {
	vector<column_t> checked_columns;
	string col_names;
	for (auto column_id : column_ids) {
		if (!RequiresCheck(bind_data, column_id)) {
			continue;
		}
		col_names += checked_columns.empty() ? "" : ", ";
		col_names += PostgresUtils::WriteIdentifier(bind_data.names[column_id]);
		checked_columns.push_back(column_id);
	}
	if (checked_columns.empty()) {
		return;
	}
	// without the filters: they can fail with another error when the type of a column has changed
	DescribeQuery(context, con, bind_data, checked_columns, "SELECT " + col_names + " FROM " + GetTableName(bind_data));
}

void PostgresColumnCheck::DescribeQuery(ClientContext &context, PostgresConnection &con,
                                        const PostgresBindData &bind_data, const vector<column_t> &column_ids,
                                        const string &query) {
	vector<PostgresDescribeCommand> commands;
	commands.emplace_back(string(), query);
	con.PrepareAndDescribe(context, commands);
	CheckDescribed(con, commands[0]);
	VerifyScanResult(bind_data, column_ids, commands[0].describe_result->res, false);
}

void PostgresColumnCheck::ThrowTypeError(const string &table_name, std::exception &ex) {
	ErrorData error(ex);
	auto error_info = error.ExtraInfo();
	auto entry = error_info.find("sqlstate");
	// undefined_function (an operator), datatype_mismatch, cannot_coerce, invalid_text_representation (of a constant)
	static const unordered_set<string> TYPE_ERRORS {"42883", "42804", "42846", "22P02"};
	if (!table_name.empty() && entry != error_info.end() && TYPE_ERRORS.count(entry->second) > 0) {
		error_info[COLUMN_TYPE_CHANGED] = table_name;
		throw Exception(error_info, error.Type(), error.RawMessage());
	}
}

//===--------------------------------------------------------------------===//
// Queries that are pushed down
//===--------------------------------------------------------------------===//
PostgresColumnCheck::PostgresColumnCheck(ClientContext &context, unique_ptr<LogicalOperator> plan_p)
    : plan(std::move(plan_p)) {
	AddOperator(context, *plan);
}

void PostgresColumnCheck::AddColumns(const PostgresBindData &bind_data, const vector<column_t> &column_ids) {
	vector<column_t> checked_columns;
	for (auto column_id : column_ids) {
		if (RequiresCheck(bind_data, column_id)) {
			checked_columns.push_back(column_id);
		}
	}
	if (checked_columns.empty()) {
		return;
	}
	for (auto &table : tables) {
		auto &other = table.bind_data.get();
		if (other.schema_name != bind_data.schema_name || other.table_name != bind_data.table_name) {
			continue;
		}
		// the table is used more than once
		for (auto column_id : checked_columns) {
			if (std::find(table.column_ids.begin(), table.column_ids.end(), column_id) == table.column_ids.end()) {
				table.column_ids.push_back(column_id);
			}
		}
		return;
	}
	tables.push_back(TableColumns {bind_data, std::move(checked_columns)});
}

//! Whether the expression is NULL (converted to the type of a column): it can be written to a column of any type
static bool IsNullConstant(const Expression &expr) {
	if (expr.GetExpressionType() == ExpressionType::OPERATOR_CAST) {
		bool is_null = false;
		ExpressionIterator::EnumerateChildren(expr, [&](const Expression &child) { is_null = IsNullConstant(child); });
		return is_null;
	}
	return expr.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT &&
	       expr.Cast<BoundConstantExpression>().GetValue().IsNull();
}

//! The columns that an INSERT writes: the columns that it does not name are NULL
static vector<PhysicalIndex> GetInsertedColumns(TableCatalogEntry &table,
                                                const physical_index_vector_t<idx_t> &column_index_map,
                                                optional_ptr<const vector<unique_ptr<Expression>>> expressions) {
	vector<PhysicalIndex> result;
	idx_t column_count = table.GetColumns().PhysicalColumnCount();
	for (idx_t i = 0; i < column_count; i++) {
		if (!column_index_map.empty()) {
			if (column_index_map[PhysicalIndex(i)] == DConstants::INVALID_INDEX) {
				continue;
			}
		} else if (expressions && expressions->size() == column_count && IsNullConstant(*(*expressions)[i])) {
			continue;
		}
		result.push_back(PhysicalIndex(i));
	}
	return result;
}

//! The bind data of a scan of the table has everything that is needed for the check
static unique_ptr<FunctionData> GetTableBindData(ClientContext &context, PostgresTableEntry &table) {
	unique_ptr<FunctionData> bind_data;
	table.GetScanFunction(context, bind_data);
	return bind_data;
}

void PostgresColumnCheck::AddWrittenColumns(ClientContext &context, TableCatalogEntry &table,
                                            const vector<PhysicalIndex> &columns) {
	auto postgres_table = dynamic_cast<PostgresTableEntry *>(&table);
	if (!postgres_table || columns.empty()) {
		return;
	}
	auto bind_data = GetTableBindData(context, *postgres_table);
	auto &postgres_bind_data = bind_data->Cast<PostgresBindData>();
	if (!postgres_bind_data.check_column_types) {
		return;
	}
	vector<column_t> column_ids;
	for (auto &column : columns) {
		column_ids.push_back(table.GetColumns().GetColumn(column).Logical().index);
	}
	written_tables.push_back(std::move(bind_data));
	AddColumns(postgres_bind_data, column_ids);
}

void PostgresColumnCheck::AddWrittenColumns(ClientContext &context, LogicalOperator &op) {
	switch (op.type) {
	case LogicalOperatorType::LOGICAL_INSERT: {
		auto &insert = op.Cast<LogicalInsert>();
		optional_ptr<const vector<unique_ptr<Expression>>> expressions;
		if (!op.children.empty() && op.children[0]->type == LogicalOperatorType::LOGICAL_PROJECTION) {
			expressions = op.children[0]->expressions;
		}
		AddWrittenColumns(context, insert.table,
		                  GetInsertedColumns(insert.table, insert.column_index_map, expressions));
		AddWrittenColumns(context, insert.table, insert.on_conflict_info.set_columns);
		break;
	}
	case LogicalOperatorType::LOGICAL_UPDATE: {
		auto &update = op.Cast<LogicalUpdate>();
		AddWrittenColumns(context, update.table, update.columns);
		break;
	}
	case LogicalOperatorType::LOGICAL_MERGE_INTO: {
		auto &merge = op.Cast<LogicalMergeInto>();
		for (auto &entry : merge.actions) {
			for (auto &action : entry.second) {
				if (action->action_type == MergeActionType::MERGE_UPDATE) {
					AddWrittenColumns(context, merge.table, action->columns);
				} else if (action->action_type == MergeActionType::MERGE_INSERT) {
					AddWrittenColumns(context, merge.table,
					                  GetInsertedColumns(merge.table, action->column_index_map, action->expressions));
				}
			}
		}
		break;
	}
	default:
		break;
	}
}

void PostgresColumnCheck::AddOperator(ClientContext &context, LogicalOperator &op) {
	AddWrittenColumns(context, op);
	if (op.type == LogicalOperatorType::LOGICAL_GET) {
		auto &get = op.Cast<LogicalGet>();
		auto bind_data = dynamic_cast<const PostgresBindData *>(get.bind_data.get());
		if (bind_data && bind_data->check_column_types && !bind_data->table_name.empty()) {
			vector<column_t> column_ids;
			for (auto &column_index : get.GetColumnIds()) {
				column_ids.push_back(column_index.GetPrimaryIndex());
			}
			AddColumns(*bind_data, column_ids);
		}
	}
	// (correlated) subqueries that are not planned yet
	std::function<void(Expression &)> visit_expression = [&](Expression &expr) {
		if (expr.GetExpressionClass() == ExpressionClass::BOUND_SUBQUERY) {
			auto &subquery = expr.Cast<BoundSubqueryExpression>().SubqueryMutable();
			if (subquery.plan) {
				AddOperator(context, *subquery.plan);
			}
		}
		ExpressionIterator::EnumerateChildren(expr, [&](Expression &child) { visit_expression(child); });
	};
	LogicalOperatorVisitor::EnumerateExpressions(op, [&](unique_ptr<Expression> *expr) { visit_expression(**expr); });
	for (auto &child : op.children) {
		AddOperator(context, *child);
	}
}

void PostgresColumnCheck::EnumerateStatements(
    const std::function<void(const string &sql, const vector<pair<idx_t, column_t>> &columns)> &callback) const {
	// a SELECT list in Postgres can have 1664 entries, a table 1600 columns
	static constexpr idx_t MAX_COLUMNS = 1600;
	vector<pair<idx_t, column_t>> columns;
	string col_names;
	string table_names;
	auto flush = [&]() {
		if (!columns.empty()) {
			callback("SELECT " + col_names + " FROM " + table_names, columns);
		}
		columns.clear();
		col_names.clear();
		table_names.clear();
	};
	for (idx_t table_index = 0; table_index < tables.size(); table_index++) {
		auto &table = tables[table_index];
		auto &bind_data = table.bind_data.get();
		if (columns.size() + table.column_ids.size() > MAX_COLUMNS) {
			flush();
		}
		// every table is only added once, so no aliases are needed: Postgres names a column in the error when it does
		// not exist any more
		auto table_name = GetTableName(bind_data);
		auto qualifier = tables.size() > 1 ? table_name + "." : string();
		table_names += (table_names.empty() ? "" : ", ") + table_name;
		for (auto column_id : table.column_ids) {
			col_names +=
			    (columns.empty() ? "" : ", ") + qualifier + PostgresUtils::WriteIdentifier(bind_data.names[column_id]);
			columns.emplace_back(table_index, column_id);
		}
	}
	flush();
}

vector<PostgresDescribeCommand> PostgresColumnCheck::GetCommands() const {
	vector<PostgresDescribeCommand> commands;
	EnumerateStatements([&](const string &sql, const vector<pair<idx_t, column_t>> &) {
		// the unnamed statement: it is replaced by the next one and does not have to be closed
		commands.emplace_back(string(), sql);
	});
	return commands;
}

void PostgresColumnCheck::Verify(PostgresConnection &con, const vector<PostgresDescribeCommand> &commands) const {
	idx_t command_index = 0;
	EnumerateStatements([&](const string &, const vector<pair<idx_t, column_t>> &columns) {
		auto &command = commands[command_index++];
		CheckDescribed(con, command);
		for (idx_t i = 0; i < columns.size(); i++) {
			auto &bind_data = tables[columns[i].first].bind_data.get();
			VerifyColumn(bind_data, columns[i].second, command.describe_result->res, i);
		}
	});
}

void PostgresColumnCheck::Run(ClientContext &context, PostgresConnection &con) const {
	auto commands = GetCommands();
	con.PrepareAndDescribe(context, commands);
	Verify(con, commands);
}

//===--------------------------------------------------------------------===//
// Writes
//===--------------------------------------------------------------------===//
PostgresWriteCheck::PostgresWriteCheck() = default;
PostgresWriteCheck::~PostgresWriteCheck() = default;
PostgresWriteCheck::PostgresWriteCheck(PostgresWriteCheck &&) noexcept = default;
PostgresWriteCheck &PostgresWriteCheck::operator=(PostgresWriteCheck &&) noexcept = default;

PostgresWriteCheck::PostgresWriteCheck(ClientContext &context, PostgresTableEntry &table,
                                       const vector<PhysicalIndex> &columns, bool text_format) {
	bind_data = GetTableBindData(context, table);
	auto &postgres_bind_data = bind_data->Cast<PostgresBindData>();
	if (!postgres_bind_data.check_column_types) {
		return;
	}
	for (auto &column : columns) {
		auto column_id = table.GetColumns().GetColumn(column).Logical().index;
		// a string is sent as it is with the text formats, Postgres converts it or reports an error
		bool skip = !RequiresCheck(postgres_bind_data, column_id) ||
		            (text_format && postgres_bind_data.types[column_id].id() == LogicalTypeId::VARCHAR);
		unchecked_columns.push_back(skip ? DConstants::INVALID_INDEX : column_id);
	}
}

bool PostgresWriteCheck::HasNewColumns(DataChunk &chunk) {
	for (idx_t c = 0; c < unchecked_columns.size(); c++) {
		if (unchecked_columns[c] == DConstants::INVALID_INDEX) {
			continue;
		}
		for (idx_t r = 0; r < chunk.size(); r++) {
			if (!FlatVector::IsNull(chunk.data[c], r)) {
				new_columns.push_back(unchecked_columns[c]);
				unchecked_columns[c] = DConstants::INVALID_INDEX;
				break;
			}
		}
	}
	return !new_columns.empty();
}

void PostgresWriteCheck::Run(ClientContext &context, PostgresConnection &con) {
	PostgresColumnCheck::DescribeTable(context, con, bind_data->Cast<PostgresBindData>(), new_columns);
	new_columns.clear();
}

} // namespace duckdb
