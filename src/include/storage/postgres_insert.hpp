//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/postgres_insert.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/unordered_set.hpp"
#include "duckdb/execution/physical_operator.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/planner/parsed_data/bound_create_table_info.hpp"
#include "duckdb/planner/logical_operator.hpp"
#include "storage/postgres_catalog.hpp"

namespace duckdb {

class PostgresInsert : public PhysicalOperator {
public:
	//! INSERT INTO
	PostgresInsert(PhysicalPlan &physical_plan, PostgresCatalog &pg_catalog, ClientContext &context,
	               LogicalOperator &op, TableCatalogEntry &table);
	//! CREATE TABLE AS
	PostgresInsert(PhysicalPlan &physical_plan, PostgresCatalog &pg_catalog, ClientContext &context,
	               LogicalOperator &op, SchemaCatalogEntry &schema, unique_ptr<BoundCreateTableInfo> info);

	//! The table to insert into
	optional_ptr<TableCatalogEntry> table;
	//! Table schema, in case of CREATE TABLE AS
	optional_ptr<SchemaCatalogEntry> schema;
	//! Create table info, in case of CREATE TABLE AS
	unique_ptr<BoundCreateTableInfo> info;
	//! Whether or not we can keep the copy alive during Sink calls
	bool keep_copy_alive = true;
	//! Whether to use plain INSERTs instead of COPY
	bool use_plain_inserts = false;
	//! Whether to buffer the rows and only write them in Finalize - the input re-initializes scans of the database
	//! while it runs (see ReinitializesPostgresScans), which must not interleave with the writes
	bool buffer_rows = false;

public:
	// Source interface
	SourceResultType GetDataInternal(ExecutionContext &context, DataChunk &chunk,
	                                 OperatorSourceInput &input) const override;

	bool IsSource() const override {
		return true;
	}

public:
	// Sink interface
	unique_ptr<GlobalSinkState> GetGlobalSinkState(ClientContext &context) const override {
		if (use_plain_inserts) {
			return GetGlobalSinkStatePlain(context);
		} else {
			return GetGlobalSinkStateCopy(context);
		}
	}

	SinkResultType Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const override {
		if (buffer_rows) {
			return SinkBuffer(context.client, chunk, input.global_state);
		}
		return WriteChunk(context.client, chunk, input.global_state);
	}

	SinkFinalizeType Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
	                          OperatorSinkFinalizeInput &input) const override {
		if (use_plain_inserts) {
			return FinalizePlain(pipeline, event, context, input);
		} else {
			return FinalizeCopy(pipeline, event, context, input);
		}
	}

	bool IsSink() const override {
		return true;
	}

	//! COPY FROM DATABASE: the values are copied as they are, a NULL is not replaced with the default value of its
	//! column. All the rows are sent in one COPY: a row can have a foreign key to a later row of the same table
	bool copy_database = false;
	//! COPY FROM DATABASE: the physical columns that the source does not have, these get their default values
	unordered_set<idx_t> unspecified_columns;

	bool ParallelSink() const override {
		return false;
	}

	string GetName() const override;
	InsertionOrderPreservingMap<string> ParamsToString() const override;

private:
	static bool UsePlainInserts(PostgresCatalog &pg_catalog, ClientContext &context);
	SinkResultType WriteChunk(ClientContext &context, DataChunk &chunk, GlobalSinkState &gstate) const {
		if (use_plain_inserts) {
			return SinkPlain(context, chunk, gstate);
		} else {
			return SinkCopy(context, chunk, gstate);
		}
	}
	SinkResultType SinkBuffer(ClientContext &context, DataChunk &chunk, GlobalSinkState &gstate) const;
	//! Writes the rows buffered by SinkBuffer
	void WriteBufferedRows(ClientContext &context, GlobalSinkState &gstate) const;
	unique_ptr<GlobalSinkState> GetGlobalSinkStateCopy(ClientContext &context) const;
	unique_ptr<GlobalSinkState> GetGlobalSinkStatePlain(ClientContext &context) const;
	SinkResultType SinkCopy(ClientContext &context, DataChunk &chunk, GlobalSinkState &gstate) const;
	SinkResultType SinkPlain(ClientContext &context, DataChunk &chunk, GlobalSinkState &gstate) const;
	SinkFinalizeType FinalizeCopy(Pipeline &pipeline, Event &event, ClientContext &context,
	                              OperatorSinkFinalizeInput &input) const;
	SinkFinalizeType FinalizePlain(Pipeline &pipeline, Event &event, ClientContext &context,
	                               OperatorSinkFinalizeInput &input) const;
};

} // namespace duckdb
