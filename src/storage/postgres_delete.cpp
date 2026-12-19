#include "storage/postgres_delete.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/planner/logical_operator.hpp"

#include "storage/postgres_table_entry.hpp"
#include "duckdb/planner/operator/logical_delete.hpp"
#include "storage/postgres_catalog.hpp"
#include "storage/postgres_transaction.hpp"
#include "postgres_connection.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"

namespace duckdb {

PostgresDelete::PostgresDelete(PhysicalPlan &physical_plan, LogicalOperator &op, TableCatalogEntry &table,
                               idx_t row_id_index, optional_idx table_oid_index)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXTENSION, op.types, 1), table(table),
      row_id_index(row_id_index), table_oid_index(table_oid_index) {
}

//===--------------------------------------------------------------------===//
// States
//===--------------------------------------------------------------------===//
string GetDeleteSQL(const PostgresTableEntry &table, optional_idx table_oid, const string &ctid_list) {
	string result;
	result = "DELETE FROM ";
	result += PostgresUtils::WriteIdentifier(table.schema.name.GetIdentifierName()) + ".";
	result += PostgresUtils::QuotePostgresIdentifier(table.name.GetIdentifierName());
	result += " WHERE ";
	if (table_oid.IsValid()) {
		// a ctid is the position of a row in the table that stores it: the table can be a partition or a child
		result += "tableoid = '" + to_string(table_oid.GetIndex()) + "'::oid AND ";
	}
	result += "ctid IN (" + ctid_list + ")";
	return result;
}

//! The rows to delete from one table: the target of the statement, or one of its partitions (children)
struct PostgresDeleteBatch {
	string ctid_list;
	idx_t row_count = 0;
};

class PostgresDeleteGlobalState : public GlobalSinkState {
public:
	explicit PostgresDeleteGlobalState(PostgresTableEntry &table) : table(table), delete_count(0) {
	}

	PostgresTableEntry &table;
	//! The rows to delete by the OID of the table that stores them
	unordered_map<idx_t, PostgresDeleteBatch> batches;
	//! The rows to delete when the row id does not have the OID of the table
	PostgresDeleteBatch target_batch;
	idx_t delete_count;

	void Flush(ClientContext &context, optional_idx table_oid, PostgresDeleteBatch &batch) {
		if (batch.ctid_list.empty()) {
			return;
		}
		auto &transaction = PostgresTransaction::Get(context, table.catalog);
		auto result = transaction.Query(context, GetDeleteSQL(table, table_oid, batch.ctid_list));
		table.VerifyAffectedRows("DELETE", result->AffectedRows(), batch.row_count);
		batch.ctid_list = "";
		batch.row_count = 0;
	}

	void Flush(ClientContext &context) {
		Flush(context, optional_idx(), target_batch);
		for (auto &entry : batches) {
			Flush(context, entry.first, entry.second);
		}
		batches.clear();
	}
};

unique_ptr<GlobalSinkState> PostgresDelete::GetGlobalSinkState(ClientContext &context) const {
	auto &postgres_table = table.Cast<PostgresTableEntry>();

	auto &transaction = PostgresTransaction::Get(context, postgres_table.catalog);
	auto result = make_uniq<PostgresDeleteGlobalState>(postgres_table);
	return std::move(result);
}

//===--------------------------------------------------------------------===//
// Sink
//===--------------------------------------------------------------------===//
SinkResultType PostgresDelete::Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const {
	auto &gstate = input.global_state.Cast<PostgresDeleteGlobalState>();

	chunk.Flatten();
	auto &row_identifiers = chunk.data[row_id_index];
	auto row_data = FlatVector::GetDataMutable<row_t>(row_identifiers);
	int64_t *table_oid_data = nullptr;
	if (table_oid_index.IsValid()) {
		table_oid_data = FlatVector::GetDataMutable<int64_t>(chunk.data[table_oid_index.GetIndex()]);
	}
	for (idx_t i = 0; i < chunk.size(); i++) {
		optional_idx table_oid;
		if (table_oid_data) {
			table_oid = NumericCast<idx_t>(table_oid_data[i]);
		}
		auto &batch = table_oid.IsValid() ? gstate.batches[table_oid.GetIndex()] : gstate.target_batch;
		if (!batch.ctid_list.empty()) {
			batch.ctid_list += ",";
		}
		// extract the ctid from the row id
		auto row_in_page = row_data[i] & 0xFFFF;
		auto page_index = row_data[i] >> 16;
		batch.ctid_list += "'(";
		batch.ctid_list += to_string(page_index);
		batch.ctid_list += ",";
		batch.ctid_list += to_string(row_in_page);
		batch.ctid_list += ")'";
		batch.row_count++;
		if (batch.ctid_list.size() > 3000) {
			// avoid making too long SQL statements
			gstate.Flush(context.client, table_oid, batch);
		}
	}
	gstate.delete_count += chunk.size();
	return SinkResultType::NEED_MORE_INPUT;
}

//===--------------------------------------------------------------------===//
// Finalize
//===--------------------------------------------------------------------===//
SinkFinalizeType PostgresDelete::Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
                                          OperatorSinkFinalizeInput &input) const {
	auto &gstate = input.global_state.Cast<PostgresDeleteGlobalState>();
	gstate.Flush(context);
	return SinkFinalizeType::READY;
}

//===--------------------------------------------------------------------===//
// GetData
//===--------------------------------------------------------------------===//
SourceResultType PostgresDelete::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                 OperatorSourceInput &input) const {
	auto &insert_gstate = sink_state->Cast<PostgresDeleteGlobalState>();
	chunk.SetChildCardinality(1);
	chunk.data[0].SetValue(0, Value::BIGINT(insert_gstate.delete_count));

	return SourceResultType::FINISHED;
}

//===--------------------------------------------------------------------===//
// Helpers
//===--------------------------------------------------------------------===//
string PostgresDelete::GetName() const {
	return "PG_DELETE";
}

InsertionOrderPreservingMap<string> PostgresDelete::ParamsToString() const {
	InsertionOrderPreservingMap<string> result;
	result["Table Name"] = table.name.GetIdentifierName();
	return result;
}

//===--------------------------------------------------------------------===//
// Plan
//===--------------------------------------------------------------------===//
PhysicalOperator &PostgresCatalog::PlanDelete(ClientContext &context, PhysicalPlanGenerator &planner, LogicalDelete &op,
                                              PhysicalOperator &plan) {
	if (op.return_chunk) {
		throw BinderException("RETURNING clause not yet supported for deletion of a Postgres table");
	}
	// the row id columns in the order of PostgresTableEntry::GetRowIdColumns
	auto &bound_ref = op.expressions[0]->Cast<BoundReferenceExpression>();
	optional_idx table_oid_index;
	if (op.table.Cast<PostgresTableEntry>().HasTableOidRowId()) {
		if (op.expressions.size() < 2) {
			throw InternalException("DELETE of a Postgres table: the table OID of the rows is not in the plan");
		}
		table_oid_index = op.expressions[1]->Cast<BoundReferenceExpression>().Index();
	}
	PostgresCatalog::MaterializePostgresScans(plan);

	auto &delete_op = planner.Make<PostgresDelete>(op, op.table, bound_ref.Index(), table_oid_index);
	delete_op.children.push_back(plan);
	return delete_op;
}

} // namespace duckdb
