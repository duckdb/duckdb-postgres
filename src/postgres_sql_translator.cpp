#include "postgres_sql_translator.hpp"

#include "duckdb/common/operator/cast_operators.hpp"
#include "duckdb/parser/expression/list.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/query_node.hpp"
#include "duckdb/parser/result_modifier.hpp"
#include "duckdb/parser/tableref/table_function_ref.hpp"

#include "storage/postgres_capabilities.hpp"

namespace duckdb {

//===--------------------------------------------------------------------===//
// Expression Trees
//===--------------------------------------------------------------------===//
PostgresSQLTranslator::PostgresSQLTranslator(const PostgresOperatorInfo &operators, const string &tree) {
	static const string OPERATOR_FIELD = ":opno ";
	bool has_integer = false;
	bool has_other = false;
	for (auto pos = tree.find(OPERATOR_FIELD); pos != string::npos; pos = tree.find(OPERATOR_FIELD, pos)) {
		pos += OPERATOR_FIELD.size();
		auto end = pos;
		while (end < tree.size() && StringUtil::CharacterIsDigit(tree[end])) {
			end++;
		}
		auto oid = tree.substr(pos, end - pos);
		has_integer = has_integer || operators.integer_divisions.count(oid) > 0;
		has_other = has_other || operators.other_divisions.count(oid) > 0;
		auto unsupported = operators.unsupported.find(oid);
		if (unsupported != operators.unsupported.end()) {
			unsupported_operator = unsupported->second;
		}
	}
	if (has_integer) {
		division = has_other ? Division::MIXED : Division::INTEGER;
	} else if (has_other) {
		division = Division::OTHER;
	}
}

//===--------------------------------------------------------------------===//
// Text
//===--------------------------------------------------------------------===//
static bool IsWordStart(char c) {
	return StringUtil::CharacterIsAlpha(c) || c == '_' || static_cast<unsigned char>(c) >= 0x80;
}

//! Returns the end of the quoted text that starts at pos
static idx_t SkipQuoted(const string &sql, idx_t pos, bool backslash_escapes) {
	auto quote = sql[pos];
	for (pos++; pos < sql.size(); pos++) {
		if (backslash_escapes && sql[pos] == '\\') {
			pos++;
		} else if (sql[pos] == quote) {
			if (pos + 1 < sql.size() && sql[pos + 1] == quote) {
				pos++;
				continue;
			}
			return pos + 1;
		}
	}
	return pos;
}

string PostgresSQLTranslator::Preprocess(const string &sql) {
	// the values of the session: these are other values in DuckDB
	static const case_insensitive_set_t SESSION_VALUES = {
	    "current_user", "session_user", "user", "current_role", "system_user", "current_catalog", "current_schema"};
	// functions with the name of a function of DuckDB that does something else, or that depend on the session
	static const case_insensitive_set_t OTHER_FUNCTIONS = {"current_database",
	                                                       "current_schemas",
	                                                       "current_setting",
	                                                       "decode",
	                                                       "encode",
	                                                       "format",
	                                                       "make_interval",
	                                                       "regexp_matches",
	                                                       "row_to_json",
	                                                       "set_config",
	                                                       "similar_to_escape",
	                                                       "to_char",
	                                                       "to_date",
	                                                       "to_number",
	                                                       "version"};
	string result;
	string previous_word;
	bool after_literal = false;
	bool precision_of_literal = false;
	idx_t pos = 0;
	while (pos < sql.size()) {
		auto c = sql[pos];
		if (c == '\'' || c == '"') {
			bool escapes = c == '\'' && StringUtil::CIEquals(previous_word, "e") && !result.empty() &&
			               (result.back() == 'E' || result.back() == 'e');
			auto end = SkipQuoted(sql, pos, escapes);
			result += sql.substr(pos, end - pos);
			pos = end;
			after_literal = c == '\'';
			previous_word.clear();
			continue;
		}
		if (IsWordStart(c)) {
			auto end = pos;
			while (end < sql.size() &&
			       (IsWordStart(sql[end]) || StringUtil::CharacterIsDigit(sql[end]) || sql[end] == '$')) {
				end++;
			}
			auto word = sql.substr(pos, end - pos);
			bool is_field = !result.empty() && result.back() == '.';
			bool is_qualifier = end < sql.size() && sql[end] == '.';
			if (!is_field && !is_qualifier) {
				// Postgres quotes the names of columns that are one of the reserved words
				bool is_call = end < sql.size() && sql[end] == '(';
				if (SESSION_VALUES.count(word) > 0) {
					throw NotImplementedException("%s cannot be translated to DuckDB", word);
				}
				if (is_call && (OTHER_FUNCTIONS.count(word) > 0 || StringUtil::StartsWith(word, "pg_"))) {
					throw NotImplementedException("the function %s cannot be translated to DuckDB", word);
				}
			}
			precision_of_literal = after_literal && StringUtil::EndsWith(result, "'::");
			after_literal = false;
			previous_word = word;
			result += word;
			pos = end;
			continue;
		}
		if (c == '(' && (StringUtil::EndsWith(result, "time") || StringUtil::EndsWith(result, "timestamp")) &&
		    (previous_word == "time" || previous_word == "timestamp")) {
			auto end = sql.find(')', pos);
			auto digits = end == string::npos ? string() : sql.substr(pos + 1, end - pos - 1);
			if (digits.size() == 1 && StringUtil::CharacterIsDigit(digits[0])) {
				if (!precision_of_literal && digits != "6") {
					throw NotImplementedException("%s(%s) cannot be translated to DuckDB", previous_word, digits);
				}
				// the literal is already rounded
				pos = end + 1;
				previous_word.clear();
				continue;
			}
		}
		if (!StringUtil::CharacterIsSpace(c) && c != ':') {
			after_literal = false;
		}
		if (!StringUtil::CharacterIsSpace(c)) {
			previous_word.clear();
		}
		result += c;
		pos++;
	}
	return result;
}

//===--------------------------------------------------------------------===//
// Constants
//===--------------------------------------------------------------------===//
static bool TryGetString(const ParsedExpression &expr, string &result) {
	if (expr.GetExpressionClass() != ExpressionClass::CONSTANT) {
		return false;
	}
	auto value = expr.Cast<ConstantExpression>().GetLiteral().ToValue();
	if (value.IsNull() || value.type().id() != LogicalTypeId::VARCHAR) {
		return false;
	}
	result = StringValue::Get(value);
	return true;
}

static unique_ptr<ParsedExpression> TranslateBytea(const string &text) {
	if (!StringUtil::StartsWith(text, "\\x") || text.size() % 2 != 0) {
		throw NotImplementedException("the BYTEA value '%s' cannot be translated to DuckDB", text);
	}
	string blob;
	for (idx_t i = 2; i < text.size(); i += 2) {
		blob += "\\x" + text.substr(i, 2);
	}
	return make_uniq<CastExpression>(LogicalType::BLOB, ConstantExpression::String(std::move(blob)));
}

//! Parses an array literal: {1,2}, {{a,"b c"},{NULL,d}}
class ArrayLiteralParser {
public:
	explicit ArrayLiteralParser(const string &text) : text(text) {
	}

	unique_ptr<ParsedExpression> Parse() {
		auto result = ParseArray();
		if (pos != text.size()) {
			ThrowInvalid();
		}
		return result;
	}

private:
	[[noreturn]] void ThrowInvalid() {
		throw NotImplementedException("the array '%s' cannot be translated to DuckDB", text);
	}

	char Peek() {
		if (pos >= text.size()) {
			ThrowInvalid();
		}
		return text[pos];
	}

	unique_ptr<ParsedExpression> ParseArray() {
		// other lower bounds than 1 are not supported: [2:3]={1,2}
		if (Peek() != '{') {
			ThrowInvalid();
		}
		pos++;
		vector<unique_ptr<ParsedExpression>> children;
		if (Peek() == '}') {
			pos++;
			return make_uniq<OperatorExpression>(ExpressionType::ARRAY_CONSTRUCTOR, std::move(children));
		}
		while (true) {
			children.push_back(Peek() == '{' ? ParseArray() : ParseElement());
			auto separator = Peek();
			pos++;
			if (separator == '}') {
				break;
			}
			if (separator != ',') {
				ThrowInvalid();
			}
		}
		return make_uniq<OperatorExpression>(ExpressionType::ARRAY_CONSTRUCTOR, std::move(children));
	}

	unique_ptr<ParsedExpression> ParseElement() {
		string element;
		if (Peek() != '"') {
			while (Peek() != ',' && Peek() != '}') {
				if (Peek() == '\\') {
					pos++;
				}
				element += Peek();
				pos++;
			}
			if (StringUtil::CIEquals(element, "null")) {
				return ConstantExpression::Null();
			}
			return ConstantExpression::String(std::move(element));
		}
		for (pos++; Peek() != '"'; pos++) {
			if (Peek() == '\\') {
				pos++;
			}
			element += Peek();
		}
		pos++;
		return ConstantExpression::String(std::move(element));
	}

private:
	const string &text;
	idx_t pos = 0;
};

//===--------------------------------------------------------------------===//
// Casts
//===--------------------------------------------------------------------===//
static bool IsType(const TypeExpression &type, const char *name) {
	return type.GetTypeName() == name;
}

static bool TryGetInteger(const ParsedExpression &expr, int64_t &result) {
	if (expr.GetExpressionClass() != ExpressionClass::CONSTANT) {
		return false;
	}
	auto value = expr.Cast<ConstantExpression>().GetLiteral().ToValue();
	return !value.IsNull() && value.type().IsIntegral() && value.DefaultTryCastAs(LogicalType::BIGINT) &&
	       (result = value.GetValue<int64_t>(), true);
}

//! NUMERIC has any precision in Postgres, and DECIMAL(18, 3) is the default in DuckDB
static bool IsUnboundedNumeric(const TypeExpression &type) {
	static constexpr int64_t MAX_WIDTH = 38;
	if (!IsType(type, "DECIMAL") && !IsType(type, "NUMERIC")) {
		return false;
	}
	int64_t width;
	int64_t scale = 0;
	auto &children = type.GetChildren();
	if (children.empty() || !TryGetInteger(*children[0], width)) {
		return true;
	}
	if (children.size() > 1 && !TryGetInteger(*children[1], scale)) {
		return true;
	}
	// Postgres also allows a scale that is negative or larger than the precision
	return width > MAX_WIDTH || scale < 0 || scale > width;
}

static void TranslateType(TypeExpression &type) {
	if (IsUnboundedNumeric(type)) {
		type.GetChildren().clear();
		type.SetQualifiedName(QualifiedName(Identifier("DOUBLE")));
	} else if (IsType(type, "jsonb")) {
		type.SetQualifiedName(QualifiedName(Identifier("JSON")));
	} else if (IsType(type, "name") || IsType(type, "char") || IsType(type, "unknown")) {
		type.SetQualifiedName(QualifiedName(Identifier("VARCHAR")));
	}
	for (auto &child : type.GetChildren()) {
		if (child->GetExpressionClass() == ExpressionClass::TYPE) {
			TranslateType(child->Cast<TypeExpression>());
		}
	}
}

//! The type of a number that has all of its digits
static LogicalType GetNumberType(const string &text) {
	idx_t digits = 0;
	idx_t scale = 0;
	bool after_point = false;
	for (auto c : text) {
		if (StringUtil::CharacterIsDigit(c)) {
			digits++;
			scale += after_point ? 1 : 0;
		} else if (c == '.' && !after_point) {
			after_point = true;
		} else if (c != '-' && c != '+') {
			return LogicalType::DOUBLE;
		}
	}
	if (digits == 0 || digits > DecimalType::MaxWidth()) {
		return LogicalType::DOUBLE;
	}
	return LogicalType::DECIMAL(NumericCast<uint8_t>(digits), NumericCast<uint8_t>(scale));
}

void PostgresSQLTranslator::TranslateCast(unique_ptr<ParsedExpression> &expr) {
	auto &cast = expr->Cast<CastExpression>();
	auto &type = cast.TargetTypeMutable();
	auto &child = cast.ChildMutable();
	string text;
	bool is_string = TryGetString(*child, text);
	if (type.GetCatalog().empty() && type.GetSchema() == "pg_catalog") {
		type.SetSchema(Identifier());
	}
	if (is_string && (IsType(type, "bytea") || IsType(type, "BLOB"))) {
		expr = TranslateBytea(text);
		return;
	}
	if (is_string && IsType(type, "list") && type.GetSchema().empty()) {
		child = ArrayLiteralParser(text).Parse();
		TranslateType(type);
		return;
	}
	if (IsUnboundedNumeric(type) && child->GetExpressionClass() == ExpressionClass::CONSTANT) {
		auto value = child->Cast<ConstantExpression>().GetLiteral().ToValue();
		if (!value.IsNull()) {
			auto number = value.ToString();
			expr = make_uniq<CastExpression>(GetNumberType(number), ConstantExpression::String(number));
			return;
		}
	}
	if (IsType(type, "BIT") && !is_string) {
		throw NotImplementedException("the cast to BIT cannot be translated to DuckDB");
	}
	if (IsType(type, "VARCHAR") && !type.GetChildren().empty()) {
		// DuckDB does not limit the length of strings
		vector<unique_ptr<ParsedExpression>> arguments;
		auto length = type.GetChildren()[0]->Copy();
		type.GetChildren().clear();
		auto location = expr->GetAlias();
		arguments.push_back(std::move(expr));
		arguments.push_back(std::move(length));
		expr = make_uniq<FunctionExpression>(Identifier("left"), std::move(arguments));
		expr->SetAlias(location);
		return;
	}
	TranslateType(type);
	if (!is_string) {
		return;
	}
	if (IsType(type, "INTERVAL")) {
		// DuckDB does not accept the signs in '1 day +02:00:00'
		text = StringUtil::Replace(text, " +", " ");
		if (StringUtil::StartsWith(text, "+")) {
			text = text.substr(1);
		}
		child = ConstantExpression::String(text);
	}
	if (!type.GetSchema().empty()) {
		return;
	}
	// find values that DuckDB does not support now: the query can be bound, but fails when it is used
	auto resolved = PostgresCapabilities::ResolveType(type);
	Value value(text);
	if (resolved.id() != LogicalTypeId::INVALID && resolved.id() != LogicalTypeId::VARCHAR &&
	    !value.DefaultTryCastAs(resolved)) {
		throw NotImplementedException("the value %s cannot be translated to DuckDB", expr->ToString());
	}
}

//===--------------------------------------------------------------------===//
// Functions
//===--------------------------------------------------------------------===//
void PostgresSQLTranslator::TranslateFunction(unique_ptr<ParsedExpression> &expr) {
	static const case_insensitive_map_t<string> RENAMED = {{"btrim", "trim"},
	                                                       {"clock_timestamp", "now"},
	                                                       {"statement_timestamp", "now"},
	                                                       {"uuid_generate_v4", "gen_random_uuid"},
	                                                       {"uuidv4", "gen_random_uuid"},
	                                                       {"cardinality", "len"},
	                                                       {"every", "bool_and"}};
	static const case_insensitive_set_t AMBIGUOUS = {"age",
	                                                 "array_length",
	                                                 "array_to_string",
	                                                 "json_agg",
	                                                 "json_build_object",
	                                                 "justify_days",
	                                                 "justify_hours",
	                                                 "justify_interval",
	                                                 "regexp_replace",
	                                                 "regexp_split_to_array",
	                                                 "regexp_split_to_table",
	                                                 "round",
	                                                 "string_to_array",
	                                                 "to_json"};
	static const unordered_map<string, string> LIKE_FUNCTIONS = {
	    {"~~", "like_escape"}, {"!~~", "not_like_escape"}, {"~~*", "ilike_escape"}, {"!~~*", "not_ilike_escape"}};
	auto &function = expr->Cast<FunctionExpression>();
	auto &arguments = function.GetArgumentsMutable();
	if (function.OrderBy()) {
		SetNullOrder(function.OrderByMutable()->orders);
	}
	auto &schema = function.GetQualifiedName().Schema();
	if (schema == "pg_catalog") {
		function.SetQualifiedName(QualifiedName(function.FunctionName()));
	} else if (!schema.empty()) {
		throw NotImplementedException("it uses the function %s.%s", schema.GetIdentifierName(),
		                              function.FunctionName().GetIdentifierName());
	}
	auto name = StringUtil::Lower(function.FunctionName().GetIdentifierName());

	if (name == "/" && arguments.size() == 2) {
		switch (division) {
		case Division::INTEGER:
			function.SetFunctionName("//");
			break;
		case Division::OTHER:
			break;
		default:
			// which of them is a division of integers is not known
			throw NotImplementedException("it divides both integers and other numbers");
		}
		return;
	}
	auto like = LIKE_FUNCTIONS.find(name);
	if (like != LIKE_FUNCTIONS.end() && arguments.size() == 2) {
		auto pattern = std::move(arguments[1].GetExpressionMutable());
		unique_ptr<ParsedExpression> escape = ConstantExpression::String("\\");
		if (pattern->GetExpressionClass() == ExpressionClass::FUNCTION &&
		    pattern->Cast<FunctionExpression>().FunctionName() == Identifier("like_escape") &&
		    pattern->Cast<FunctionExpression>().GetArguments().size() == 2) {
			auto &escape_arguments = pattern->Cast<FunctionExpression>().GetArgumentsMutable();
			escape = std::move(escape_arguments[1].GetExpressionMutable());
			auto inner = std::move(escape_arguments[0].GetExpressionMutable());
			pattern = std::move(inner);
		} else {
			// Postgres has an escape character by default, DuckDB does not
			const_reference<ParsedExpression> constant = *pattern;
			if (constant.get().GetExpressionClass() == ExpressionClass::CAST) {
				constant = constant.get().Cast<CastExpression>().Child();
			}
			string text;
			if (TryGetString(constant.get(), text) && !StringUtil::Contains(text, "\\")) {
				arguments[1].GetExpressionMutable() = std::move(pattern);
				return;
			}
		}
		arguments[1].GetExpressionMutable() = std::move(pattern);
		arguments.emplace_back(std::move(escape));
		function.SetFunctionName(like->second);
		function.IsOperatorMutable() = false;
		return;
	}
	auto renamed = RENAMED.find(name);
	if (renamed != RENAMED.end()) {
		function.SetFunctionName(renamed->second);
		return;
	}
	if (name == "regexp_matches") {
		// written as an operator: the function of Postgres is not supported
		ambiguous_functions.insert("~");
		return;
	}
	if (name == "generate_series" && table_functions.count(expr.get()) == 0) {
		throw NotImplementedException("generate_series is only supported in FROM");
	}
	if (AMBIGUOUS.count(name) > 0) {
		ambiguous_functions.insert(name);
		return;
	}
	if (name == "substring" || name == "substr") {
		int64_t start;
		if (arguments.size() < 2 || !TryGetInteger(arguments[1].GetExpression(), start) || start < 1) {
			ambiguous_functions.insert(name);
		}
		return;
	}
	if (name == "date_part" && arguments.size() == 2) {
		string part;
		const_reference<ParsedExpression> constant = arguments[0].GetExpression();
		if (constant.get().GetExpressionClass() == ExpressionClass::CAST) {
			constant = constant.get().Cast<CastExpression>().Child();
		}
		if (!TryGetString(constant.get(), part) || StringUtil::Contains(StringUtil::Lower(part), "second")) {
			// without the fraction of the second in DuckDB
			ambiguous_functions.insert("extract");
		}
	}
}

//===--------------------------------------------------------------------===//
// Expressions
//===--------------------------------------------------------------------===//
void PostgresSQLTranslator::SetNullOrder(vector<OrderByNode> &orders) {
	for (auto &order : orders) {
		if (order.null_order == OrderByNullType::ORDER_DEFAULT) {
			order.null_order =
			    order.type == OrderType::DESCENDING ? OrderByNullType::NULLS_FIRST : OrderByNullType::NULLS_LAST;
		}
	}
}

void PostgresSQLTranslator::Translate(unique_ptr<ParsedExpression> &expr) {
	if (expr->GetExpressionClass() == ExpressionClass::FUNCTION) {
		auto &function = expr->Cast<FunctionExpression>();
		auto &name = function.FunctionName();
		auto &arguments = function.GetArgumentsMutable();
		if (name == Identifier("nextval") && arguments.size() == 1 &&
		    arguments[0].GetExpression().GetExpressionClass() == ExpressionClass::CAST) {
			// nextval('sequence'::regclass)
			auto &argument = arguments[0].GetExpressionMutable();
			auto child = std::move(argument->Cast<CastExpression>().ChildMutable());
			argument = std::move(child);
			return;
		}
	}
	if (expr->GetExpressionClass() == ExpressionClass::SUBQUERY) {
		TranslateNode(*expr->Cast<SubqueryExpression>().SubqueryMutable()->node);
	}
	std::function<void(unique_ptr<ParsedExpression> &)> translate_child = [&](unique_ptr<ParsedExpression> &child) {
		Translate(child);
	};
	ParsedExpressionIterator::EnumerateChildren(*expr, translate_child);

	auto alias = expr->GetAlias();
	switch (expr->GetExpressionClass()) {
	case ExpressionClass::FUNCTION:
		TranslateFunction(expr);
		break;
	case ExpressionClass::CAST:
		TranslateCast(expr);
		break;
	case ExpressionClass::WINDOW: {
		auto &window = expr->Cast<WindowExpression>();
		SetNullOrder(window.OrderByMutable());
		SetNullOrder(window.ArgOrdersMutable());
		break;
	}
	case ExpressionClass::COLLATE: {
		auto &collate = expr->Cast<CollateExpression>();
		auto collation = collate.Collation();
		static const string CATALOG_PREFIX = "pg_catalog.";
		if (StringUtil::StartsWith(collation, CATALOG_PREFIX)) {
			collation = collation.substr(CATALOG_PREFIX.size());
		}
		if (collation != "C" && collation != "POSIX" && collation != "ucs_basic" && collation != "default" &&
		    collation != "pg_c_utf8") {
			throw NotImplementedException("it uses the collation \"%s\"", collation);
		}
		auto child = std::move(collate.ChildMutable());
		expr = std::move(child);
		break;
	}
	default:
		break;
	}
	expr->SetAlias(alias);
}

void PostgresSQLTranslator::TranslateNode(QueryNode &root) {
	std::function<void(unique_ptr<ParsedExpression> &)> translate_expression = [&](unique_ptr<ParsedExpression> &expr) {
		Translate(expr);
	};
	std::function<void(TableRef &)> visit_table_ref = [&](TableRef &ref) {
		if (ref.type == TableReferenceType::TABLE_FUNCTION) {
			table_functions.insert(ref.Cast<TableFunctionRef>().function.get());
		}
	};
	std::function<void(QueryNode &)> visit_node = [&](QueryNode &node) {
		for (auto &modifier : node.modifiers) {
			if (modifier->type == ResultModifierType::ORDER_MODIFIER) {
				SetNullOrder(modifier->Cast<OrderModifier>().orders);
			}
		}
	};
	// the function calls are visited before their table references, so these are collected first
	ParsedExpressionIterator::EnumerateAllQueryNodeChildren(
	    root, [](unique_ptr<ParsedExpression> &) {}, visit_table_ref, [](QueryNode &) {});
	ParsedExpressionIterator::EnumerateAllQueryNodeChildren(
	    root, translate_expression, [](TableRef &) {}, visit_node);
}

unique_ptr<SelectStatement> PostgresSQLTranslator::TranslateQuery(const string &sql) {
	if (!unsupported_operator.empty()) {
		throw NotImplementedException("the operator %s cannot be translated to DuckDB", unsupported_operator);
	}
	auto parser = Parser::GetBuiltinParser();
	parser.ParseQuery(Preprocess(sql));
	if (parser.statements.size() != 1 || parser.statements[0]->type != StatementType::SELECT_STATEMENT) {
		throw ParserException("not a SELECT statement");
	}
	auto result = unique_ptr_cast<SQLStatement, SelectStatement>(std::move(parser.statements[0]));
	TranslateNode(*result->node);
	return result;
}

unique_ptr<ParsedExpression> PostgresSQLTranslator::TranslateExpression(const string &sql) {
	if (!unsupported_operator.empty()) {
		throw NotImplementedException("the operator %s cannot be translated to DuckDB", unsupported_operator);
	}
	auto parser = Parser::GetBuiltinParser();
	auto expressions = parser.ParseExpressionList(Preprocess(sql));
	if (expressions.size() != 1) {
		throw ParserException("not a single expression");
	}
	Translate(expressions[0]);
	return std::move(expressions[0]);
}

} // namespace duckdb
