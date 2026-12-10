#include "duckdb/common/multi_file/path_template.hpp"

#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/common/exception/binder_exception.hpp"
#include "duckdb/common/multi_file/multi_file_list.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/date.hpp"
#include "duckdb/common/types/time.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/planner/expression/bound_between_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"

#include "re2/re2.h"

#include <array>
#include <functional>

namespace duckdb {

namespace {

//! A piece of the template below its root
struct Atom {
	enum class Kind : uint8_t { CHAR, STAR, DOUBLE_STAR, QUESTION, SLOT };
	Kind kind;
	char c = '\0';
	PathTemplate::Slot slot {0, PathTemplate::SlotKind::TEXT};
};

//! The parts of a time: year, month, day, hour, minute, second
constexpr idx_t TIME_PARTS = 6;
//! What strptime gives a part the format does not spell
constexpr int32_t PART_DEFAULT[TIME_PARTS] = {1900, 1, 1, 0, 0, 0};
constexpr int32_t PART_MIN[TIME_PARTS] = {0, 1, 1, 0, 0, 0};
constexpr int32_t PART_MAX[TIME_PARTS] = {9999, 12, 31, 23, 59, 59};

idx_t PartIndex(PathTemplate::SlotKind kind) {
	D_ASSERT(kind != PathTemplate::SlotKind::TEXT);
	return static_cast<idx_t>(kind) - 1;
}

bool IsIdentifier(const string &name) {
	if (name.empty() || !(StringUtil::CharacterIsAlpha(name[0]) || name[0] == '_')) {
		return false;
	}
	for (auto c : name) {
		if (!(StringUtil::CharacterIsAlpha(c) || StringUtil::CharacterIsDigit(c) || c == '_')) {
			return false;
		}
	}
	return true;
}

string SlotRegex(PathTemplate::SlotKind kind) {
	switch (kind) {
	case PathTemplate::SlotKind::TEXT:
		return "([^/]+)";
	case PathTemplate::SlotKind::YEAR:
		return "(\\d{4})";
	default:
		return "(\\d{2})";
	}
}

//! The regex matching atoms [begin, end), with one group per slot, in order
string AtomsRegex(const vector<Atom> &atoms, idx_t begin, idx_t end, vector<PathTemplate::Slot> &slots) {
	string regex;
	for (idx_t i = begin; i < end; i++) {
		auto &atom = atoms[i];
		switch (atom.kind) {
		case Atom::Kind::CHAR:
			regex += duckdb_re2::RE2::QuoteMeta(duckdb_re2::StringPiece(&atom.c, 1));
			break;
		case Atom::Kind::STAR:
			regex += "[^/]*";
			break;
		case Atom::Kind::QUESTION:
			regex += "[^/]";
			break;
		case Atom::Kind::DOUBLE_STAR:
			// "**/" stands for any number of folders, this one included
			if (i + 1 < end && atoms[i + 1].kind == Atom::Kind::CHAR && atoms[i + 1].c == '/') {
				i++;
			}
			regex += "(?:[^/]+/)*";
			break;
		case Atom::Kind::SLOT:
			regex += SlotRegex(atom.slot.kind);
			slots.push_back(atom.slot);
			break;
		}
	}
	return regex;
}

unique_ptr<duckdb_re2::RE2> CompileRegex(const string &regex) {
	duckdb_re2::RE2::Options options;
	options.set_log_errors(false);
	auto result = make_uniq<duckdb_re2::RE2>(regex, options);
	if (!result->ok()) {
		throw InternalException("path template produced an invalid regex \"%s\": %s", regex, result->error());
	}
	return result;
}

//! Match "text" against "regex", returning the text of each group
bool MatchGroups(const string &text, const duckdb_re2::RE2 &regex, vector<string> &groups) {
	auto group_count = NumericCast<idx_t>(regex.NumberOfCapturingGroups());
	vector<duckdb_re2::StringPiece> pieces(group_count);
	vector<duckdb_re2::RE2::Arg> args(group_count);
	vector<const duckdb_re2::RE2::Arg *> arg_pointers(group_count);
	for (idx_t i = 0; i < group_count; i++) {
		args[i] = &pieces[i];
		arg_pointers[i] = &args[i];
	}
	if (!duckdb_re2::RE2::FullMatchN(text, regex, arg_pointers.data(), NumericCast<int>(group_count))) {
		return false;
	}
	groups.clear();
	for (auto &piece : pieces) {
		groups.emplace_back(piece.data(), piece.size());
	}
	return true;
}

//! Split "path" into its folders, keeping empty ones
vector<string> SplitFolders(const string &path) {
	vector<string> result;
	idx_t start = 0;
	for (idx_t i = 0; i <= path.size(); i++) {
		if (i == path.size() || path[i] == '/') {
			result.push_back(path.substr(start, i - start));
			start = i + 1;
		}
	}
	return result;
}

} // namespace

LogicalType PathTemplate::Column::GetType() const {
	return is_timestamp ? LogicalType::TIMESTAMP_TZ : LogicalType::VARCHAR;
}

PathTemplate::PathTemplate() {
}

PathTemplate::~PathTemplate() {
}

shared_ptr<PathTemplate> PathTemplate::Parse(const string &path_template) {
	auto result = shared_ptr<PathTemplate>(new PathTemplate());
	result->path_template = path_template;

	// tokenize the template into atoms
	vector<Atom> atoms;
	case_insensitive_set_t names;
	bool previous_is_placeholder = false;
	for (idx_t i = 0; i < path_template.size(); i++) {
		auto c = path_template[i];
		if (c == '{') {
			auto close = path_template.find_first_of("{}", i + 1);
			if (close == string::npos || path_template[close] != '}') {
				throw BinderException("path_template: unbalanced braces in path");
			}
			if (previous_is_placeholder) {
				throw BinderException("path_template: placeholders must be separated by literal text");
			}
			auto body = path_template.substr(i + 1, close - i - 1);
			i = close;
			previous_is_placeholder = true;

			string name = body;
			string format;
			bool is_timestamp = false;
			auto colon = body.find(':');
			if (colon != string::npos) {
				name = body.substr(0, colon);
				format = body.substr(colon + 1);
				is_timestamp = true;
			}
			if (!IsIdentifier(name)) {
				throw BinderException("path_template: placeholder names must be valid SQL identifiers");
			}
			if (!names.insert(name).second) {
				throw BinderException("path_template: placeholder names must be unique");
			}
			auto column_index = result->columns.size();
			result->columns.push_back(Column {name, is_timestamp});
			if (!is_timestamp) {
				Atom atom {Atom::Kind::SLOT};
				atom.slot = Slot {column_index, SlotKind::TEXT};
				atoms.push_back(atom);
				continue;
			}
			bool has_code = false;
			for (idx_t f = 0; f < format.size(); f++) {
				auto fc = format[f];
				if (fc == '*' || fc == '?' || fc == '[' || fc == ']' || fc == '\\') {
					throw BinderException("path_template: timestamp formats can't contain *, ?, [, ] or \\");
				}
				if (fc != '%') {
					Atom atom {Atom::Kind::CHAR};
					atom.c = fc;
					atoms.push_back(atom);
					continue;
				}
				if (f + 1 >= format.size()) {
					throw BinderException(
					    "path_template: unsupported format code %%: use %%Y, %%m, %%d, %%H, %%M or %%S");
				}
				auto code = format[++f];
				SlotKind kind;
				switch (code) {
				case 'Y':
					kind = SlotKind::YEAR;
					break;
				case 'm':
					kind = SlotKind::MONTH;
					break;
				case 'd':
					kind = SlotKind::DAY;
					break;
				case 'H':
					kind = SlotKind::HOUR;
					break;
				case 'M':
					kind = SlotKind::MINUTE;
					break;
				case 'S':
					kind = SlotKind::SECOND;
					break;
				case '%': {
					Atom atom {Atom::Kind::CHAR};
					atom.c = '%';
					atoms.push_back(atom);
					continue;
				}
				default:
					throw BinderException(
					    "path_template: unsupported format code %%%c: use %%Y, %%m, %%d, %%H, %%M or %%S", code);
				}
				has_code = true;
				Atom atom {Atom::Kind::SLOT};
				atom.slot = Slot {column_index, kind};
				atoms.push_back(atom);
			}
			if (!has_code) {
				throw BinderException("path_template: timestamp placeholders need at least one format code");
			}
			continue;
		}
		if (c == '}') {
			throw BinderException("path_template: unbalanced braces in path");
		}
		previous_is_placeholder = false;
		if (c == '[' || c == ']' || c == '\\') {
			throw BinderException("path_template: paths can't contain [, ] or \\");
		}
		if (c == '*') {
			if (i + 1 < path_template.size() && path_template[i + 1] == '*') {
				i++;
				atoms.push_back(Atom {Atom::Kind::DOUBLE_STAR});
			} else {
				atoms.push_back(Atom {Atom::Kind::STAR});
			}
		} else if (c == '?') {
			atoms.push_back(Atom {Atom::Kind::QUESTION});
		} else {
			Atom atom {Atom::Kind::CHAR};
			atom.c = c;
			atoms.push_back(atom);
		}
	}

	// the root: the folders before the first placeholder or wildcard
	idx_t literal_end = 0;
	while (literal_end < atoms.size() && atoms[literal_end].kind == Atom::Kind::CHAR) {
		literal_end++;
	}
	idx_t root_end = 0;
	for (idx_t i = 0; i < literal_end; i++) {
		result->root += atoms[i].c;
		if (atoms[i].c == '/') {
			root_end = i + 1;
		}
	}
	result->root = result->root.substr(0, root_end);

	// split the rest into folders and check their shape
	vector<std::pair<idx_t, idx_t>> segment_bounds;
	idx_t segment_start = root_end;
	for (idx_t i = root_end; i <= atoms.size(); i++) {
		if (i == atoms.size() || (atoms[i].kind == Atom::Kind::CHAR && atoms[i].c == '/')) {
			segment_bounds.emplace_back(segment_start, i);
			segment_start = i + 1;
		}
	}
	for (idx_t s = 0; s < segment_bounds.size(); s++) {
		auto begin = segment_bounds[s].first;
		auto end = segment_bounds[s].second;
		bool is_file = s + 1 == segment_bounds.size();
		if (begin == end) {
			if (is_file) {
				throw BinderException("path_template: path must end with a file name or pattern, such as "
				                      "events/**/*.parquet");
			}
			throw BinderException("path_template: paths can't contain empty segments");
		}
		bool has_double_star = false;
		string literal;
		bool all_literal = true;
		for (idx_t i = begin; i < end; i++) {
			if (atoms[i].kind == Atom::Kind::DOUBLE_STAR) {
				has_double_star = true;
			}
			if (atoms[i].kind == Atom::Kind::CHAR) {
				literal += atoms[i].c;
			} else {
				all_literal = false;
			}
		}
		if (has_double_star && (is_file || end - begin != 1)) {
			throw BinderException("path_template: ** can only be a whole folder name");
		}
		if (all_literal && (literal == "." || literal == "..")) {
			throw BinderException("path_template: paths can't contain . or .. segments");
		}
	}

	// the glob
	result->glob = result->root;
	for (idx_t i = root_end; i < atoms.size(); i++) {
		auto &atom = atoms[i];
		switch (atom.kind) {
		case Atom::Kind::CHAR:
			result->glob += atom.c;
			break;
		case Atom::Kind::QUESTION:
			result->glob += '?';
			break;
		case Atom::Kind::DOUBLE_STAR:
			result->glob += "**";
			break;
		case Atom::Kind::STAR:
		case Atom::Kind::SLOT:
			if (result->glob.empty() || result->glob.back() != '*') {
				result->glob += '*';
			}
			break;
		}
	}

	// the regex matching a whole path below the root
	result->regex = CompileRegex(AtomsRegex(atoms, root_end, atoms.size(), result->slots));

	// the regexes matching its folders, one at a time, up to the file name or a "**" folder
	for (idx_t s = 0; s < segment_bounds.size(); s++) {
		auto begin = segment_bounds[s].first;
		auto end = segment_bounds[s].second;
		if (s + 1 == segment_bounds.size()) {
			result->segments_reach_file = true;
			break;
		}
		if (atoms[begin].kind == Atom::Kind::DOUBLE_STAR) {
			break;
		}
		Segment segment;
		segment.regex = CompileRegex(AtomsRegex(atoms, begin, end, segment.slots));
		result->segments.push_back(std::move(segment));
	}
	return result;
}

optional_idx PathTemplate::FindColumn(const string &name) const {
	for (idx_t i = 0; i < columns.size(); i++) {
		if (StringUtil::CIEquals(columns[i].name, name)) {
			return i;
		}
	}
	return optional_idx();
}

Value PathTemplate::TimestampValue(const int32_t parts[6]) {
	date_t date;
	if (!Date::TryFromDate(parts[0], parts[1], parts[2], date)) {
		return Value(LogicalType::TIMESTAMP_TZ);
	}
	if (parts[3] > 23 || parts[4] > 59 || parts[5] > 59) {
		return Value(LogicalType::TIMESTAMP_TZ);
	}
	timestamp_t result;
	if (!Timestamp::TryFromDatetime(date, Time::FromTime(parts[3], parts[4], parts[5]), result)) {
		return Value(LogicalType::TIMESTAMP_TZ);
	}
	return Value::TIMESTAMPTZ(timestamp_tz_t(result));
}

vector<Value> PathTemplate::GetValues(const string &path) const {
	vector<Value> result;
	for (auto &column : columns) {
		result.emplace_back(column.GetType());
	}
	if (!StringUtil::StartsWith(path, root)) {
		return result;
	}
	vector<string> groups;
	if (!MatchGroups(path.substr(root.size()), *regex, groups)) {
		return result;
	}
	vector<std::array<int32_t, TIME_PARTS>> times(columns.size());
	for (auto &time : times) {
		std::copy(PART_DEFAULT, PART_DEFAULT + TIME_PARTS, time.begin());
	}
	for (idx_t i = 0; i < slots.size(); i++) {
		auto &slot = slots[i];
		if (slot.kind == SlotKind::TEXT) {
			result[slot.column] = Value(groups[i]);
		} else {
			times[slot.column][PartIndex(slot.kind)] = std::stoi(groups[i]);
		}
	}
	for (idx_t c = 0; c < columns.size(); c++) {
		if (columns[c].is_timestamp) {
			result[c] = TimestampValue(times[c].data());
		}
	}
	return result;
}

PathTemplate::DirectoryMatch PathTemplate::GetDirectoryDomains(const string &directory,
                                                               vector<ColumnDomain> &domains) const {
	domains.clear();
	domains.resize(columns.size());
	if (!StringUtil::StartsWith(directory, root)) {
		return DirectoryMatch::UNKNOWN;
	}
	auto relative = directory.substr(root.size());
	while (!relative.empty() && relative.back() == '/') {
		relative.pop_back();
	}
	if (relative.empty()) {
		return DirectoryMatch::UNKNOWN;
	}
	auto folders = SplitFolders(relative);
	if (folders.size() > segments.size()) {
		// below the folder of the file name there is nothing the template matches; below a "**" folder, anything
		return segments_reach_file ? DirectoryMatch::MISMATCH : DirectoryMatch::UNKNOWN;
	}

	// the parts of each timestamp the folders spell, and which ones the template spells at all
	vector<std::array<int32_t, TIME_PARTS>> known_values(columns.size());
	vector<std::array<bool, TIME_PARTS>> known(columns.size());
	vector<std::array<bool, TIME_PARTS>> present(columns.size());
	for (idx_t c = 0; c < columns.size(); c++) {
		known[c].fill(false);
		present[c].fill(false);
	}
	for (auto &slot : slots) {
		if (slot.kind != SlotKind::TEXT) {
			present[slot.column][PartIndex(slot.kind)] = true;
		}
	}
	vector<string> groups;
	for (idx_t f = 0; f < folders.size(); f++) {
		if (folders[f].empty()) {
			return DirectoryMatch::UNKNOWN;
		}
		auto &segment = segments[f];
		if (!MatchGroups(folders[f], *segment.regex, groups)) {
			return DirectoryMatch::MISMATCH;
		}
		for (idx_t i = 0; i < segment.slots.size(); i++) {
			auto &slot = segment.slots[i];
			auto &domain = domains[slot.column];
			if (slot.kind == SlotKind::TEXT) {
				domain.kind = ColumnDomain::Kind::EXACT;
				domain.value = Value(groups[i]);
			} else {
				auto part = PartIndex(slot.kind);
				known[slot.column][part] = true;
				known_values[slot.column][part] = std::stoi(groups[i]);
			}
		}
	}

	for (idx_t c = 0; c < columns.size(); c++) {
		if (!columns[c].is_timestamp) {
			continue;
		}
		bool any_known = false;
		for (idx_t p = 0; p < TIME_PARTS; p++) {
			any_known = any_known || known[c][p];
		}
		if (!any_known) {
			continue;
		}
		auto &domain = domains[c];
		// a part the folders spell out of range rules out every file below
		bool out_of_range = false;
		for (idx_t p = 0; p < TIME_PARTS; p++) {
			if (known[c][p] && (known_values[c][p] < PART_MIN[p] || known_values[c][p] > PART_MAX[p])) {
				out_of_range = true;
			}
		}
		if (out_of_range) {
			domain.kind = ColumnDomain::Kind::NULL_ONLY;
			continue;
		}
		int32_t low[TIME_PARTS];
		int32_t high[TIME_PARTS];
		for (idx_t p = 0; p < TIME_PARTS; p++) {
			if (known[c][p]) {
				low[p] = high[p] = known_values[c][p];
			} else if (present[c][p]) {
				low[p] = PART_MIN[p];
				high[p] = PART_MAX[p];
			} else {
				low[p] = high[p] = PART_DEFAULT[p];
			}
		}
		if (present[c][2] && !known[c][2]) {
			// the last day of the latest month the files can be in
			if (known[c][0] || !present[c][0]) {
				high[2] = Date::MonthDays(high[0], high[1]);
			} else {
				high[2] = high[1] == 2 ? 29 : Date::MonthDays(2001, high[1]);
			}
		}
		auto low_value = TimestampValue(low);
		auto high_value = TimestampValue(high);
		if (low_value.IsNull() || high_value.IsNull()) {
			// not a range that is simple to tell - leave the column unknown
			continue;
		}
		domain.kind = ColumnDomain::Kind::RANGE;
		domain.min = timestamp_t(low_value.GetValue<timestamp_tz_t>().value);
		domain.max = timestamp_t(high_value.GetValue<timestamp_tz_t>().value);
	}
	return DirectoryMatch::MATCH;
}

//===--------------------------------------------------------------------===//
// Directory filter
//===--------------------------------------------------------------------===//
namespace {

class PathTemplateDirectoryFilter : public GlobDirectoryFilter {
public:
	PathTemplateDirectoryFilter(shared_ptr<const PathTemplate> path_template_p, ClientContext &context_p,
	                            TableIndex table_index_p, unordered_map<idx_t, idx_t> template_columns_p)
	    : path_template(std::move(path_template_p)), context(context_p), table_index(table_index_p),
	      template_columns(std::move(template_columns_p)) {
	}

	//! Keep "filter" if it is false for a file whose template columns are all NULL - a file below a folder is either
	//! one whose values the folder tells about, or one that does not match the template at all
	bool AddFilter(const Expression &filter) {
		bool references_template = false;
		bool references_other = false;
		ExpressionIterator::VisitExpression<BoundColumnRefExpression>(filter, [&](const BoundColumnRefExpression &ref) {
			if (TemplateColumn(ref).IsValid()) {
				references_template = true;
			} else {
				references_other = true;
			}
		});
		if (!references_template || references_other) {
			return false;
		}
		auto copy = filter.Copy();
		vector<PathTemplate::ColumnDomain> null_domains(path_template->GetColumns().size());
		for (auto &domain : null_domains) {
			domain.kind = PathTemplate::ColumnDomain::Kind::NULL_ONLY;
		}
		if (!CannotBeTrueWithConstants(*copy, null_domains)) {
			return false;
		}
		filters.push_back(filter.Copy());
		return true;
	}

	bool MayContainMatches(const string &directory) const override {
		vector<PathTemplate::ColumnDomain> domains;
		auto match = path_template->GetDirectoryDomains(directory, domains);
		switch (match) {
		case PathTemplate::DirectoryMatch::UNKNOWN:
			return true;
		case PathTemplate::DirectoryMatch::MISMATCH:
			// every filter we kept is false when the template columns are NULL
			return filters.empty();
		case PathTemplate::DirectoryMatch::MATCH:
			break;
		}
		for (auto &filter : filters) {
			if (CannotBeTrue(*filter, domains)) {
				return false;
			}
		}
		return true;
	}

	bool Empty() const {
		return filters.empty();
	}

private:
	optional_idx TemplateColumn(const Expression &expr) const {
		if (expr.GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
			return optional_idx();
		}
		auto &ref = expr.Cast<BoundColumnRefExpression>();
		if (ref.Depth() != 0 || ref.Binding().table_index != table_index) {
			return optional_idx();
		}
		auto entry = template_columns.find(ref.Binding().column_index.GetIndex());
		if (entry == template_columns.end()) {
			return optional_idx();
		}
		return entry->second;
	}

	bool TryGetConstant(const Expression &expr, Value &result) const {
		if (!expr.IsFoldable()) {
			return false;
		}
		return ExpressionExecutor::TryEvaluateScalar(context, expr, result);
	}

	//! Whether "column <comparison> constant" is false or NULL for every value in the range
	static bool RangeCannotSatisfy(const PathTemplate::ColumnDomain &domain, ExpressionType comparison,
	                               const Value &constant) {
		if (constant.IsNull()) {
			return comparison != ExpressionType::COMPARE_DISTINCT_FROM &&
			       comparison != ExpressionType::COMPARE_NOT_DISTINCT_FROM;
		}
		if (constant.type().id() != LogicalTypeId::TIMESTAMP_TZ) {
			return false;
		}
		auto value = timestamp_t(constant.GetValue<timestamp_tz_t>().value);
		auto &min = domain.min;
		auto &max = domain.max;
		switch (comparison) {
		case ExpressionType::COMPARE_EQUAL:
		case ExpressionType::COMPARE_NOT_DISTINCT_FROM:
			return value < min || value > max;
		case ExpressionType::COMPARE_NOTEQUAL:
			return min == max && min == value;
		case ExpressionType::COMPARE_LESSTHAN:
			return min >= value;
		case ExpressionType::COMPARE_LESSTHANOREQUALTO:
			return min > value;
		case ExpressionType::COMPARE_GREATERTHAN:
			return max <= value;
		case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
			return max < value;
		default:
			return false;
		}
	}

	static ExpressionType FlipComparison(ExpressionType type) {
		switch (type) {
		case ExpressionType::COMPARE_LESSTHAN:
			return ExpressionType::COMPARE_GREATERTHAN;
		case ExpressionType::COMPARE_GREATERTHAN:
			return ExpressionType::COMPARE_LESSTHAN;
		case ExpressionType::COMPARE_LESSTHANOREQUALTO:
			return ExpressionType::COMPARE_GREATERTHANOREQUALTO;
		case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
			return ExpressionType::COMPARE_LESSTHANOREQUALTO;
		default:
			return type;
		}
	}

	//! Whether "column <comparison> constant" can't be true, for a column whose domain is a range
	bool ComparisonCannotBeTrue(const Expression &column, ExpressionType comparison, const Expression &constant,
	                            const vector<PathTemplate::ColumnDomain> &domains, bool &decided) const {
		decided = false;
		auto column_index = TemplateColumn(column);
		if (!column_index.IsValid()) {
			return false;
		}
		auto &domain = domains[column_index.GetIndex()];
		Value constant_value;
		if (domain.kind == PathTemplate::ColumnDomain::Kind::NULL_ONLY) {
			decided = comparison != ExpressionType::COMPARE_DISTINCT_FROM &&
			          comparison != ExpressionType::COMPARE_NOT_DISTINCT_FROM;
			return decided;
		}
		if (domain.kind != PathTemplate::ColumnDomain::Kind::RANGE || !TryGetConstant(constant, constant_value)) {
			return false;
		}
		decided = true;
		return RangeCannotSatisfy(domain, comparison, constant_value);
	}

	//! Whether "expr" is false or NULL for every file below a folder whose columns hold "domains"
	bool CannotBeTrue(const Expression &expr, const vector<PathTemplate::ColumnDomain> &domains) const {
		auto type = expr.GetExpressionType();
		if (expr.GetExpressionClass() == ExpressionClass::BOUND_CONJUNCTION) {
			auto &conjunction = expr.Cast<BoundConjunctionExpression>();
			if (type == ExpressionType::CONJUNCTION_AND) {
				for (auto &child : conjunction.GetChildren()) {
					if (CannotBeTrue(*child, domains)) {
						return true;
					}
				}
				return false;
			}
			if (type == ExpressionType::CONJUNCTION_OR) {
				for (auto &child : conjunction.GetChildren()) {
					if (!CannotBeTrue(*child, domains)) {
						return false;
					}
				}
				return true;
			}
		}
		if (BoundComparisonExpression::IsComparison(expr)) {
			auto &comparison = expr.Cast<BoundFunctionExpression>();
			auto &left = BoundComparisonExpression::Left(comparison);
			auto &right = BoundComparisonExpression::Right(comparison);
			bool decided;
			auto result = ComparisonCannotBeTrue(left, type, right, domains, decided);
			if (decided) {
				return result;
			}
			result = ComparisonCannotBeTrue(right, FlipComparison(type), left, domains, decided);
			if (decided) {
				return result;
			}
		}
		if (type == ExpressionType::COMPARE_BETWEEN && expr.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
			auto &between = expr.Cast<BoundFunctionExpression>();
			auto &input = BoundBetweenExpression::Input(between);
			bool decided;
			if (ComparisonCannotBeTrue(input, BoundBetweenExpression::LowerComparisonType(between),
			                           BoundBetweenExpression::LowerBound(between), domains, decided) &&
			    decided) {
				return true;
			}
			if (ComparisonCannotBeTrue(input, BoundBetweenExpression::UpperComparisonType(between),
			                           BoundBetweenExpression::UpperBound(between), domains, decided) &&
			    decided) {
				return true;
			}
		}
		if (type == ExpressionType::COMPARE_IN && expr.GetExpressionClass() == ExpressionClass::BOUND_OPERATOR) {
			auto &children = expr.Cast<BoundOperatorExpression>().GetChildren();
			bool all_decided = true;
			bool none_can_be_true = true;
			for (idx_t i = 1; i < children.size() && all_decided; i++) {
				bool decided;
				auto cannot =
				    ComparisonCannotBeTrue(*children[0], ExpressionType::COMPARE_EQUAL, *children[i], domains, decided);
				all_decided = decided;
				none_can_be_true = none_can_be_true && cannot;
			}
			if (all_decided && children.size() > 1) {
				return none_can_be_true;
			}
		}
		// anything else: substitute the values the folder fixes, and evaluate
		auto copy = expr.Copy();
		return CannotBeTrueWithConstants(*copy, domains);
	}

	//! Replace the template columns of "expr" with the values the domains fix, and evaluate it
	bool CannotBeTrueWithConstants(Expression &expr, const vector<PathTemplate::ColumnDomain> &domains) const {
		bool substituted_all = true;
		std::function<void(unique_ptr<Expression> &)> substitute = [&](unique_ptr<Expression> &child) {
			auto column_index = TemplateColumn(*child);
			if (!column_index.IsValid()) {
				ExpressionIterator::EnumerateChildren(*child, substitute);
				return;
			}
			auto &domain = domains[column_index.GetIndex()];
			auto type = child->GetReturnType();
			switch (domain.kind) {
			case PathTemplate::ColumnDomain::Kind::EXACT:
				child = make_uniq<BoundConstantExpression>(domain.value.DefaultCastAs(type));
				break;
			case PathTemplate::ColumnDomain::Kind::NULL_ONLY:
				child = make_uniq<BoundConstantExpression>(Value(type));
				break;
			case PathTemplate::ColumnDomain::Kind::RANGE:
				if (domain.min == domain.max) {
					child = make_uniq<BoundConstantExpression>(
					    Value::TIMESTAMPTZ(timestamp_tz_t(domain.min)).DefaultCastAs(type));
					break;
				}
				substituted_all = false;
				break;
			default:
				substituted_all = false;
				break;
			}
		};
		// the expression itself can be a column reference
		auto root = expr.Copy();
		substitute(root);
		if (!substituted_all || !root->IsFoldable()) {
			return false;
		}
		Value result;
		if (!ExpressionExecutor::TryEvaluateScalar(context, *root, result)) {
			return false;
		}
		if (result.IsNull()) {
			return true;
		}
		auto as_boolean = result.DefaultTryCastAs(LogicalType::BOOLEAN);
		if (!as_boolean) {
			return false;
		}
		return !BooleanValue::Get(*as_boolean);
	}

private:
	shared_ptr<const PathTemplate> path_template;
	ClientContext &context;
	TableIndex table_index;
	//! Projection index -> template column
	unordered_map<idx_t, idx_t> template_columns;
	vector<unique_ptr<Expression>> filters;
};

} // namespace

shared_ptr<GlobDirectoryFilter> PathTemplate::CreateDirectoryFilter(shared_ptr<const PathTemplate> path_template,
                                                                    ClientContext &context,
                                                                    const MultiFilePushdownInfo &info,
                                                                    const vector<unique_ptr<Expression>> &filters) {
	unordered_map<idx_t, idx_t> template_columns;
	for (idx_t i = 0; i < info.column_ids.size(); i++) {
		if (IsVirtualColumn(info.column_ids[i])) {
			continue;
		}
		auto &name = info.column_names[info.column_ids[i]];
		auto column = path_template->FindColumn(name.GetIdentifierName());
		if (column.IsValid()) {
			template_columns[i] = column.GetIndex();
		}
	}
	if (template_columns.empty()) {
		return nullptr;
	}
	auto result = make_shared_ptr<PathTemplateDirectoryFilter>(std::move(path_template), context, info.table_index,
	                                                           std::move(template_columns));
	for (auto &filter : filters) {
		result->AddFilter(*filter);
	}
	if (result->Empty()) {
		return nullptr;
	}
	return result;
}

} // namespace duckdb
