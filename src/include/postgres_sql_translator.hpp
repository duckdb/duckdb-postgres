//===----------------------------------------------------------------------===//
//                         DuckDB
//
// postgres_sql_translator.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb.hpp"
#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/parser/parsed_expression.hpp"
#include "duckdb/parser/statement/select_statement.hpp"

namespace duckdb {

//! The operators of Postgres for which the types of the operands decide what the same operator has to be in DuckDB.
//! The SQL that Postgres prints does not have the types, but the stored expression trees have the OIDs of the operators
struct PostgresOperatorInfo {
	//! The divisions of integers: a / b is a // b in DuckDB
	unordered_set<string> integer_divisions;
	//! The other divisions
	unordered_set<string> other_divisions;
	//! Operators that exist in DuckDB, but do something else with the same operands, e.g. JSONB || JSONB
	unordered_map<string, string> unsupported;
};

//! Converts the SQL that Postgres prints for the objects in its catalog (pg_get_viewdef, pg_get_expr, ...) to DuckDB.
//! DuckDB can parse most of it, the parts with another meaning are replaced in the result of the parser. An exception
//! is thrown for what has no equivalent. Functions that do not exist in DuckDB are only found when the result is bound.
class PostgresSQLTranslator {
public:
	//! "tree" is the stored expression tree of the SQL (pg_node_tree)
	PostgresSQLTranslator(const PostgresOperatorInfo &operators, const string &tree);

	unique_ptr<SelectStatement> TranslateQuery(const string &sql);
	unique_ptr<ParsedExpression> TranslateExpression(const string &sql);

	//! What is translated, but does not always have the same result in DuckDB
	const case_insensitive_set_t &AmbiguousFunctions() const {
		return ambiguous_functions;
	}

private:
	enum class Division : uint8_t { NONE, INTEGER, OTHER, MIXED };

	//! Checks the parts of the SQL that the parser does not preserve, and rewrites the ones that it cannot parse
	static string Preprocess(const string &sql);

	void TranslateNode(QueryNode &node);
	void Translate(unique_ptr<ParsedExpression> &expr);
	void TranslateFunction(unique_ptr<ParsedExpression> &expr);
	void TranslateCast(unique_ptr<ParsedExpression> &expr);
	static void SetNullOrder(vector<OrderByNode> &orders);

private:
	Division division = Division::NONE;
	string unsupported_operator;
	case_insensitive_set_t ambiguous_functions;
	//! The calls in FROM: set returning functions are different in other places
	unordered_set<const ParsedExpression *> table_functions;
};

} // namespace duckdb
