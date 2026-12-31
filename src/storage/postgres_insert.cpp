#include "storage/postgres_insert.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/planner/logical_operator.hpp"
#include "storage/postgres_catalog.hpp"
#include "storage/postgres_copy_database.hpp"
#include "storage/postgres_transaction.hpp"
#include "duckdb/planner/operator/logical_insert.hpp"
#include "duckdb/planner/operator/logical_create_table.hpp"
#include "storage/postgres_table_entry.hpp"
#include "duckdb/planner/parsed_data/bound_create_table_info.hpp"
#include "duckdb/execution/operator/projection/physical_projection.hpp"
#include "duckdb/execution/operator/scan/physical_table_scan.hpp"
#include "duckdb/common/types/column/column_data_collection.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "postgres_column_check.hpp"
#include "postgres_connection.hpp"
#include "postgres_scanner.hpp"

namespace duckdb {

PostgresInsert::PostgresInsert(PhysicalPlan &physical_plan, PostgresCatalog &pg_catalog, ClientContext &context,
                               LogicalOperator &op, TableCatalogEntry &table)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXTENSION, op.types, 1), table(&table), schema(nullptr),
      use_plain_inserts(UsePlainInserts(pg_catalog, context)) {
}

PostgresInsert::PostgresInsert(PhysicalPlan &physical_plan, PostgresCatalog &pg_catalog, ClientContext &context,
                               LogicalOperator &op, SchemaCatalogEntry &schema, unique_ptr<BoundCreateTableInfo> info)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXTENSION, op.types, 1), table(nullptr), schema(&schema),
      info(std::move(info)), use_plain_inserts(UsePlainInserts(pg_catalog, context)) {
}

//===--------------------------------------------------------------------===//
// Insert Columns
//===--------------------------------------------------------------------===//
//! The input of the insert contains every physical column of the table. Columns with a Postgres-side default receive
//! NULL when they were not specified by the user, so such NULL values are replaced with the Postgres-side default
struct PostgresInsertColumns {
	explicit PostgresInsertColumns(const PostgresTableEntry &table) {
		for (auto &col : table.GetColumns().Physical()) {
			auto logical_index = col.Logical().index;
			names.push_back(table.postgres_names[logical_index]);
			defaults.push_back(table.column_defaults[logical_index]);
		}
	}

	//! Postgres names of the input columns
	vector<string> names;
	//! How Postgres fills in each input column
	vector<PostgresColumnDefault> defaults;

	//! See PostgresInsert::copy_database
	void SetCopyDatabase(const unordered_set<idx_t> &unspecified_columns) {
		for (idx_t c = 0; c < defaults.size(); c++) {
			// a column that is always filled in by Postgres is handled as a generated one
			defaults[c] =
			    unspecified_columns.count(c) > 0 ? PostgresColumnDefault::GENERATED : PostgresColumnDefault::NONE;
		}
	}

	void CheckGeneratedColumns(DataChunk &chunk) const {
		if (chunk.ColumnCount() != defaults.size()) {
			throw InternalException("PostgresInsert: expected %llu input columns, got %llu", defaults.size(),
			                        chunk.ColumnCount());
		}
		for (idx_t c = 0; c < chunk.ColumnCount(); c++) {
			if (defaults[c] != PostgresColumnDefault::GENERATED) {
				continue;
			}
			for (idx_t r = 0; r < chunk.size(); r++) {
				if (!FlatVector::IsNull(chunk.data[c], r)) {
					throw InvalidInputException("Cannot insert into a generated column \"%s\"", names[c]);
				}
			}
		}
	}

	//! Whether the value of column "c" in row "r" of the (flattened) input is filled in by Postgres
	bool UsePostgresDefault(DataChunk &chunk, idx_t c, idx_t r) const {
		switch (defaults[c]) {
		case PostgresColumnDefault::GENERATED:
			return true;
		case PostgresColumnDefault::DEFAULT_VALUE:
			return FlatVector::IsNull(chunk.data[c], r);
		default:
			return false;
		}
	}
};

//! Insert "count" rows that consist only of Postgres-side defaults
static void InsertDefaultRows(ClientContext &context, PostgresConnection &connection, PostgresTableEntry &table,
                              idx_t count) {
	string query = "INSERT INTO ";
	query += PostgresUtils::WriteIdentifier(table.schema.name.GetIdentifierName());
	query += ".";
	query += PostgresUtils::WriteIdentifier(table.name.GetIdentifierName());
	query += " SELECT FROM generate_series(1, " + to_string(count) + ")";
	connection.Execute(context, query);
}

//===--------------------------------------------------------------------===//
// States
//===--------------------------------------------------------------------===//
class PostgresInsertGlobalState : public GlobalSinkState {
public:
	//! The rows buffered until Finalize, see PostgresInsert::buffer_rows - spills to disk if required
	unique_ptr<ColumnDataCollection> buffered_rows;
	ColumnDataAppendState buffer_append_state;
	//! Not used by CREATE TABLE AS: it creates the columns itself
	PostgresWriteCheck write_check;
};

class PostgresInsertCopyGlobalState : public PostgresInsertGlobalState {
public:
	explicit PostgresInsertCopyGlobalState(ClientContext &context, PostgresTableEntry &table, PostgresCopyFormat format)
	    : table(table), columns(table), insert_count(0), format(format) {
	}

	PostgresTableEntry &table;
	PostgresInsertColumns columns;
	PostgresCopyState copy_state;
	DataChunk varchar_chunk;
	idx_t insert_count;
	PostgresCopyFormat format;
	bool copy_is_active = false;
	//! For each input column, whether it is filled in by Postgres in the active COPY
	vector<bool> copy_uses_default;

	void FinishCopyTo(ClientContext &context, PostgresConnection &connection) {
		if (!copy_is_active) {
			return;
		}
		connection.FinishCopyTo(context, copy_state);
		copy_is_active = false;
	}
};

class PostgresInsertPlainGlobalState : public PostgresInsertGlobalState {
public:
	explicit PostgresInsertPlainGlobalState(ClientContext &context, PostgresTableEntry &table)
	    : table(table), columns(table), insert_count(0) {
		vector<LogicalType> varchar_types(columns.names.size(), LogicalType::VARCHAR);
		varchar_chunk.Initialize(context, varchar_types);
	}

	PostgresTableEntry &table;
	PostgresInsertColumns columns;
	DataChunk varchar_chunk;
	idx_t insert_count;
	string base_insert_query;
	string insert_values;
};

//! The chunks have all the physical columns of the table
static PostgresWriteCheck GetWriteCheck(ClientContext &context, PostgresTableEntry &table, bool text_format) {
	vector<PhysicalIndex> columns;
	for (auto &column : table.GetColumns().Physical()) {
		columns.push_back(column.Physical());
	}
	return PostgresWriteCheck(context, table, columns, text_format);
}

unique_ptr<GlobalSinkState> PostgresInsert::GetGlobalSinkStateCopy(ClientContext &context) const {
	optional_ptr<PostgresTableEntry> insert_table;
	if (!table) {
		auto &schema_ref = *schema.get_mutable();
		insert_table =
		    &schema_ref.CreateTable(schema_ref.GetCatalogTransaction(context), *info)->Cast<PostgresTableEntry>();
	} else {
		insert_table = &table.get_mutable()->Cast<PostgresTableEntry>();
	}
	auto format = insert_table->GetCopyFormat(context);
	auto result = make_uniq<PostgresInsertCopyGlobalState>(context, *insert_table, format);
	if (copy_database) {
		result->columns.SetCopyDatabase(unspecified_columns);
	} else if (table) {
		result->write_check = GetWriteCheck(context, *insert_table, format == PostgresCopyFormat::TEXT);
	}
	return std::move(result);
}

static string GetBaseInsertQuery(const PostgresTableEntry &table, const PostgresInsertColumns &columns) {
	vector<string> column_names;
	for (idx_t c = 0; c < columns.names.size(); c++) {
		if (columns.defaults[c] != PostgresColumnDefault::GENERATED) {
			column_names.push_back(columns.names[c]);
		}
	}
	string query;
	query += "INSERT INTO ";
	query += PostgresUtils::WriteIdentifier(table.schema.name.GetIdentifierName());
	query += ".";
	query += PostgresUtils::WriteIdentifier(table.name.GetIdentifierName());
	query += " ";
	if (!column_names.empty()) {
		query += "(";
		for (idx_t c = 0; c < column_names.size(); c++) {
			if (c > 0) {
				query += ", ";
			}
			query += PostgresUtils::WriteIdentifier(column_names[c]);
		}
		query += ")";
	}
	query += " VALUES ";
	return query;
}

unique_ptr<GlobalSinkState> PostgresInsert::GetGlobalSinkStatePlain(ClientContext &context) const {
	PostgresTableEntry *insert_table;
	if (!table) {
		auto &schema_ref = *schema.get_mutable();
		insert_table =
		    &schema_ref.CreateTable(schema_ref.GetCatalogTransaction(context), *info)->Cast<PostgresTableEntry>();
	} else {
		insert_table = &table.get_mutable()->Cast<PostgresTableEntry>();
	}
	auto result = make_uniq<PostgresInsertPlainGlobalState>(context, *insert_table);
	if (copy_database) {
		result->columns.SetCopyDatabase(unspecified_columns);
	}
	result->base_insert_query = GetBaseInsertQuery(*insert_table, result->columns);
	if (table) {
		result->write_check = GetWriteCheck(context, *insert_table, true);
	}
	return std::move(result);
}

//===--------------------------------------------------------------------===//
// Sink
//===--------------------------------------------------------------------===//
SinkResultType PostgresInsert::SinkCopy(ClientContext &context, DataChunk &chunk, GlobalSinkState &gstate_p) const {
	auto &gstate = gstate_p.Cast<PostgresInsertCopyGlobalState>();
	auto &transaction = PostgresTransaction::Get(context, gstate.table.catalog);
	auto &connection = transaction.GetConnection(context);
	auto &columns = gstate.columns;
	chunk.Flatten();
	columns.CheckGeneratedColumns(chunk);
	if (gstate.write_check.HasNewColumns(chunk)) {
		gstate.FinishCopyTo(context, connection);
		gstate.write_check.Run(context, connection);
	}

	// COPY cannot use the Postgres-side default for individual rows - the columns that are filled in by Postgres have
	// to be left out of the COPY column list instead
	// split the chunk into runs of rows that leave out the same columns, and start a new COPY when this changes
	vector<bool> uses_default(chunk.ColumnCount());
	idx_t start = 0;
	while (start < chunk.size()) {
		for (idx_t c = 0; c < chunk.ColumnCount(); c++) {
			uses_default[c] = columns.UsePostgresDefault(chunk, c, start);
		}
		idx_t end = start + 1;
		for (; end < chunk.size(); end++) {
			bool same_defaults = true;
			for (idx_t c = 0; c < chunk.ColumnCount(); c++) {
				if (columns.UsePostgresDefault(chunk, c, end) != uses_default[c]) {
					same_defaults = false;
					break;
				}
			}
			if (!same_defaults) {
				break;
			}
		}
		if (gstate.copy_is_active && gstate.copy_uses_default != uses_default) {
			gstate.FinishCopyTo(context, connection);
		}

		vector<column_t> column_ids;
		vector<string> column_names;
		vector<LogicalType> column_types;
		for (idx_t c = 0; c < chunk.ColumnCount(); c++) {
			if (!uses_default[c]) {
				column_ids.push_back(c);
				column_names.push_back(columns.names[c]);
				column_types.push_back(chunk.data[c].GetType());
			}
		}
		if (column_ids.empty()) {
			// every column is filled in by Postgres - COPY needs at least one column
			InsertDefaultRows(context, connection, gstate.table, end - start);
			start = end;
			continue;
		}
		if (!gstate.copy_is_active) {
			connection.BeginCopyTo(context, gstate.copy_state, gstate.format,
			                       gstate.table.schema.name.GetIdentifierName(), gstate.table.name.GetIdentifierName(),
			                       column_names);
			gstate.copy_is_active = true;
			gstate.copy_uses_default = uses_default;
			// the varchar chunk is initialized for the columns of the COPY
			gstate.varchar_chunk.Destroy();
		}
		DataChunk copy_chunk;
		copy_chunk.InitializeEmpty(column_types);
		copy_chunk.ReferenceColumns(chunk, column_ids);
		copy_chunk.Slice(start, end - start);
		connection.CopyChunk(context, gstate.copy_state, copy_chunk, gstate.varchar_chunk);
		start = end;
	}
	gstate.insert_count += chunk.size();
	if (!keep_copy_alive) {
		// if we are can't keep the copy alive we need to restart the copy during every sink
		gstate.FinishCopyTo(context, connection);
	}
	return SinkResultType::NEED_MORE_INPUT;
}

static void PostgresCastBlob(const Vector &input, Vector &result, idx_t count) {
	static constexpr const char *HEX_TABLE = "0123456789ABCDEF";
	auto input_data = FlatVector::GetData<string_t>(input);
	auto result_data = FlatVector::GetDataMutable<string_t>(result);
	for (idx_t r = 0; r < count; r++) {
		if (FlatVector::IsNull(input, r)) {
			FlatVector::SetNull(result, r, true);
			continue;
		}
		auto blob_data = const_data_ptr_cast(input_data[r].GetData());
		auto blob_size = input_data[r].GetSize();
		if (blob_size == 0) {
			result_data[r] = StringVector::AddString(result, "''");
			continue;
		}
		string result_blob = "'\\x";
		for (idx_t b = 0; b < blob_size; b++) {
			auto blob_entry = blob_data[b];
			auto byte_a = blob_entry >> 4;
			auto byte_b = blob_entry & 0x0F;
			result_blob += string(1, HEX_TABLE[byte_a]);
			result_blob += string(1, HEX_TABLE[byte_b]);
		}
		result_blob += "'::BYTEA";
		result_data[r] = StringVector::AddString(result, result_blob);
	}
}

SinkResultType PostgresInsert::SinkPlain(ClientContext &context, DataChunk &chunk, GlobalSinkState &gstate_p) const {
	static constexpr const idx_t INSERT_FLUSH_SIZE = 8000;

	auto &gstate = gstate_p.Cast<PostgresInsertPlainGlobalState>();
	auto &transaction = PostgresTransaction::Get(context, gstate.table.catalog);
	auto &con = transaction.GetConnection(context);
	auto &columns = gstate.columns;
	// cast to varchar
	if (chunk.ColumnCount() != gstate.varchar_chunk.ColumnCount()) {
		throw InternalException("PostgresInsert: expected %llu input columns, got %llu",
		                        gstate.varchar_chunk.ColumnCount(), chunk.ColumnCount());
	}
	chunk.Flatten();
	columns.CheckGeneratedColumns(chunk);
	if (gstate.write_check.HasNewColumns(chunk)) {
		gstate.write_check.Run(context, con);
	}
	bool has_insert_columns = false;
	for (auto column_default : columns.defaults) {
		if (column_default != PostgresColumnDefault::GENERATED) {
			has_insert_columns = true;
		}
	}
	if (!has_insert_columns) {
		// every column is generated - VALUES needs at least one column
		InsertDefaultRows(context, con, gstate.table, chunk.size());
		gstate.insert_count += chunk.size();
		return SinkResultType::NEED_MORE_INPUT;
	}
	gstate.varchar_chunk.Reset();
	for (idx_t c = 0; c < chunk.ColumnCount(); c++) {
		switch (chunk.data[c].GetType().id()) {
		case LogicalTypeId::BLOB:
			PostgresCastBlob(chunk.data[c], gstate.varchar_chunk.data[c], chunk.size());
			break;
		case LogicalTypeId::TIMESTAMP_TZ: {
			Vector timestamp_vector(LogicalType::TIMESTAMP);
			timestamp_vector.Reinterpret(chunk.data[c]);
			VectorOperations::Cast(context, timestamp_vector, gstate.varchar_chunk.data[c], chunk.size());
			break;
		}
		default:
			VectorOperations::Cast(context, chunk.data[c], gstate.varchar_chunk.data[c], chunk.size());
			break;
		}
	}
	gstate.varchar_chunk.SetChildCardinality(chunk.size());
	// for each column type check if we need to add quotes or not
	vector<bool> add_quotes;
	for (idx_t c = 0; c < chunk.ColumnCount(); c++) {
		bool add_quotes_for_type;
		switch (chunk.data[c].GetType().id()) {
		case LogicalTypeId::BOOLEAN:
		case LogicalTypeId::TINYINT:
		case LogicalTypeId::SMALLINT:
		case LogicalTypeId::INTEGER:
		case LogicalTypeId::BIGINT:
		case LogicalTypeId::UTINYINT:
		case LogicalTypeId::USMALLINT:
		case LogicalTypeId::UINTEGER:
		case LogicalTypeId::UBIGINT:
		case LogicalTypeId::FLOAT:
		case LogicalTypeId::DOUBLE:
		case LogicalTypeId::BLOB:
			add_quotes_for_type = false;
			break;
		case LogicalTypeId::ARRAY:
		case LogicalTypeId::LIST:
		case LogicalTypeId::STRUCT:
			throw InvalidInputException("Insertion of '%s' columns is not supported with compatibility mode enabled "
			                            "('pg_use_text_protocol' option)",
			                            chunk.data[c].GetType().ToString());
		default:
			add_quotes_for_type = true;
			break;
		}
		add_quotes.push_back(add_quotes_for_type);
	}

	// generate INSERT INTO statements
	for (idx_t r = 0; r < chunk.size(); r++) {
		if (!gstate.insert_values.empty()) {
			gstate.insert_values += ", ";
		}
		gstate.insert_values += "(";
		bool first_value = true;
		for (idx_t c = 0; c < gstate.varchar_chunk.ColumnCount(); c++) {
			if (columns.defaults[c] == PostgresColumnDefault::GENERATED) {
				continue;
			}
			if (!first_value) {
				gstate.insert_values += ", ";
			}
			first_value = false;
			if (columns.UsePostgresDefault(chunk, c, r)) {
				gstate.insert_values += "DEFAULT";
			} else if (FlatVector::IsNull(gstate.varchar_chunk.data[c], r)) {
				gstate.insert_values += "NULL";
			} else {
				auto data = FlatVector::GetDataMutable<string_t>(gstate.varchar_chunk.data[c]);
				if (add_quotes[c]) {
					gstate.insert_values += PostgresUtils::WriteLiteral(data[r].GetString());
				} else {
					gstate.insert_values += data[r].GetString();
				}
			}
		}
		gstate.insert_values += ")";
		if (gstate.insert_values.size() >= INSERT_FLUSH_SIZE) {
			// perform the actual insert
			con.Execute(context, gstate.base_insert_query + gstate.insert_values);
			// reset the to-be-inserted values
			gstate.insert_values = string();
		}
	}
	gstate.insert_count += chunk.size();
	return SinkResultType::NEED_MORE_INPUT;
}

SinkResultType PostgresInsert::SinkBuffer(ClientContext &context, DataChunk &chunk, GlobalSinkState &gstate_p) const {
	auto &gstate = gstate_p.Cast<PostgresInsertGlobalState>();
	if (!gstate.buffered_rows) {
		gstate.buffered_rows = make_uniq<ColumnDataCollection>(context, chunk.GetTypes(),
		                                                       ColumnDataAllocatorType::BUFFER_MANAGER_ALLOCATOR);
		gstate.buffered_rows->InitializeAppend(gstate.buffer_append_state);
	}
	gstate.buffered_rows->Append(gstate.buffer_append_state, chunk);
	return SinkResultType::NEED_MORE_INPUT;
}

void PostgresInsert::WriteBufferedRows(ClientContext &context, GlobalSinkState &gstate_p) const {
	auto &gstate = gstate_p.Cast<PostgresInsertGlobalState>();
	if (!gstate.buffered_rows) {
		return;
	}
	for (auto &chunk : gstate.buffered_rows->Chunks()) {
		// the rows are written in Finalize, the executor does not check for interrupts between these chunks
		context.InterruptCheck();
		WriteChunk(context, chunk, gstate);
	}
	gstate.buffered_rows.reset();
}

//===--------------------------------------------------------------------===//
// Finalize
//===--------------------------------------------------------------------===//
SinkFinalizeType PostgresInsert::FinalizeCopy(Pipeline &pipeline, Event &event, ClientContext &context,
                                              OperatorSinkFinalizeInput &input) const {
	WriteBufferedRows(context, input.global_state);
	auto &gstate = input.global_state.Cast<PostgresInsertCopyGlobalState>();
	auto &transaction = PostgresTransaction::Get(context, gstate.table.catalog);
	auto &connection = transaction.GetConnection(context);
	gstate.FinishCopyTo(context, connection);
	// update the approx_num_pages - approximately 8 bytes per column per row
	idx_t bytes_per_page = 8192;
	idx_t bytes_per_row = gstate.table.GetColumns().LogicalColumnCount() * 8;
	idx_t rows_per_page = MaxValue<idx_t>(1, bytes_per_page / bytes_per_row);
	gstate.table.approx_num_pages.fetch_add(gstate.insert_count / rows_per_page, std::memory_order_acq_rel);
	return SinkFinalizeType::READY;
}

SinkFinalizeType PostgresInsert::FinalizePlain(Pipeline &pipeline, Event &event, ClientContext &context,
                                               OperatorSinkFinalizeInput &input) const {
	WriteBufferedRows(context, input.global_state);
	auto &gstate = input.global_state.Cast<PostgresInsertPlainGlobalState>();
	if (!gstate.insert_values.empty()) {
		// perform the final insert
		auto &transaction = PostgresTransaction::Get(context, gstate.table.catalog);
		auto &con = transaction.GetConnection(context);
		con.Execute(context, gstate.base_insert_query + gstate.insert_values);
	}
	return SinkFinalizeType::READY;
}

//===--------------------------------------------------------------------===//
// GetData
//===--------------------------------------------------------------------===//
SourceResultType PostgresInsert::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                 OperatorSourceInput &input) const {
	idx_t insert_count = 0;
	if (use_plain_inserts) {
		auto &insert_gstate = sink_state->Cast<PostgresInsertPlainGlobalState>();
		insert_count = insert_gstate.insert_count;
	} else {
		auto &insert_gstate = sink_state->Cast<PostgresInsertCopyGlobalState>();
		insert_count = insert_gstate.insert_count;
	}
	chunk.SetChildCardinality(1);
	chunk.data[0].SetValue(0, Value::BIGINT(insert_count));

	return SourceResultType::FINISHED;
}

//===--------------------------------------------------------------------===//
// Helpers
//===--------------------------------------------------------------------===//
string PostgresInsert::GetName() const {
	return table ? "PG_INSERT" : "PG_CREATE_TABLE_AS";
}

InsertionOrderPreservingMap<string> PostgresInsert::ParamsToString() const {
	InsertionOrderPreservingMap<string> result;
	result["Table Name"] = table ? table->name.GetIdentifierName() : info->Base().GetTableName().GetIdentifierName();
	return result;
}

bool PostgresInsert::UsePlainInserts(PostgresCatalog &pg_catalog, ClientContext &context) {
	return pg_catalog.UseTextProtocol(PostgresUtils::ExtractQueryMode(context),
	                                  PostgresUtils::ExtractUseTextProtocol(context));
}

//===--------------------------------------------------------------------===//
// Plan
//===--------------------------------------------------------------------===//
PhysicalOperator &AddCastToPostgresTypes(ClientContext &context, PhysicalPlanGenerator &planner,
                                         PhysicalOperator &plan) {
	// check if we need to cast anything
	bool require_cast = false;
	auto &child_types = plan.GetTypes();
	for (auto &type : child_types) {
		auto postgres_type = PostgresUtils::ToPostgresType(type);
		if (postgres_type != type) {
			require_cast = true;
			break;
		}
	}
	if (!require_cast) {
		return plan;
	}

	vector<LogicalType> postgres_types;
	vector<unique_ptr<Expression>> select_list;
	for (idx_t i = 0; i < child_types.size(); i++) {
		auto &type = child_types[i];
		unique_ptr<Expression> expr;
		expr = make_uniq<BoundReferenceExpression>(type, i);

		auto postgres_type = PostgresUtils::ToPostgresType(type);
		if (postgres_type != type) {
			// add a cast
			expr = BoundCastExpression::AddCastToType(context, std::move(expr), postgres_type);
		}
		postgres_types.push_back(std::move(postgres_type));
		select_list.push_back(std::move(expr));
	}

	// we need to cast: add casts
	auto &proj =
	    planner.Make<PhysicalProjection>(std::move(postgres_types), std::move(select_list), plan.estimated_cardinality);
	proj.children.push_back(plan);
	return proj;
}

bool PostgresCatalog::IsPostgresScan(const string &name) {
	return name == "postgres_scan" || name == "postgres_query";
}

void PostgresCatalog::MaterializePostgresScans(PhysicalOperator &op) {
	if (op.type == PhysicalOperatorType::TABLE_SCAN) {
		auto &table_scan = op.Cast<PhysicalTableScan>();
		if (PostgresCatalog::IsPostgresScan(table_scan.function.GetName().GetIdentifierName())) {
			auto &bind_data = table_scan.bind_data.write().Cast<PostgresBindData>();
			bind_data.requires_materialization = true;
			bind_data.max_threads = 1;
			bind_data.can_use_main_thread = true;
			bind_data.emit_ctid = true;
		}
	}
	for (auto &child : op.children) {
		MaterializePostgresScans(child);
	}
}

//! Whether the sub-tree contains a scan of the database
static bool HasPostgresScan(const PhysicalOperator &op, const PostgresCatalog &catalog) {
	if (op.type == PhysicalOperatorType::TABLE_SCAN) {
		auto &table_scan = op.Cast<PhysicalTableScan>();
		if (PostgresCatalog::IsPostgresScan(table_scan.function.GetName().GetIdentifierName()) &&
		    table_scan.bind_data->Cast<PostgresBindData>().catalog_name == catalog.GetName()) {
			return true;
		}
	}
	for (auto &child : op.GetChildren()) {
		if (HasPostgresScan(child.get(), catalog)) {
			return true;
		}
	}
	return false;
}

bool PostgresCatalog::ReinitializesPostgresScans(const PhysicalOperator &op) const {
	if (op.type == PhysicalOperatorType::RECURSIVE_CTE || op.type == PhysicalOperatorType::RECURSIVE_KEY_CTE) {
		return HasPostgresScan(op, *this);
	}
	for (auto &child : op.GetChildren()) {
		if (ReinitializesPostgresScans(child.get())) {
			return true;
		}
	}
	return false;
}

PhysicalOperator &PostgresCatalog::PlanInsert(ClientContext &context, PhysicalPlanGenerator &planner, LogicalInsert &op,
                                              optional_ptr<PhysicalOperator> plan) {
	if (op.return_chunk) {
		throw BinderException("RETURNING clause not yet supported for insertion into Postgres table");
	}
	if (op.on_conflict_info.action_type != OnConflictAction::THROW) {
		throw BinderException("ON CONFLICT clause not yet supported for insertion into Postgres table");
	}

	if (!plan) {
		throw InternalException("PostgresCatalog::PlanInsert: insert without a child plan");
	}
	MaterializePostgresScans(*plan);
	auto &inner_plan = AddCastToPostgresTypes(context, planner, *plan);

	auto &insert = planner.Make<PostgresInsert>(*this, context, op, op.table).Cast<PostgresInsert>();
	insert.buffer_rows = ReinitializesPostgresScans(inner_plan);
	auto copy_insert = dynamic_cast<LogicalPostgresCopyInsert *>(&op);
	if (copy_insert) {
		insert.copy_database = true;
		insert.unspecified_columns = copy_insert->unspecified_columns;
	}
	insert.children.push_back(inner_plan);
	return insert;
}

PhysicalOperator &PostgresCatalog::PlanCreateTableAs(ClientContext &context, PhysicalPlanGenerator &planner,
                                                     LogicalCreateTable &op, PhysicalOperator &plan) {
	auto &inner_plan = AddCastToPostgresTypes(context, planner, plan);
	MaterializePostgresScans(inner_plan);

	auto &insert =
	    planner.Make<PostgresInsert>(*this, context, op, op.schema, std::move(op.info)).Cast<PostgresInsert>();
	insert.buffer_rows = ReinitializesPostgresScans(inner_plan);
	insert.children.push_back(inner_plan);
	return insert;
}

} // namespace duckdb
