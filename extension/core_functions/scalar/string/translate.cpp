#include "core_functions/scalar/string_functions.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/common/vector_operations/ternary_executor.hpp"
#include "utf8proc.hpp"
#include "utf8proc_wrapper.hpp"

#include <string.h>
#include <ctype.h>
#include <unordered_map>
#include <unordered_set>

namespace duckdb {

struct TranslateMapping {
	TranslateMapping(const string_t &needle, const string_t &thread);
	unordered_map<int32_t, int32_t> to_replace;
	unordered_set<int32_t> to_delete;
};

TranslateMapping::TranslateMapping(const string_t &needle, const string_t &thread) {
	auto input_needle = needle.GetData();
	auto size_needle = needle.GetSize();

	auto input_thread = thread.GetData();
	auto size_thread = thread.GetSize();

	idx_t i = 0, j = 0;
	int32_t sz = 0;

	while (i < size_needle && j < size_thread) {
		auto codepoint_needle = Utf8Proc::UTF8ToCodepoint(input_needle, sz, size_needle - i);
		input_needle += sz;
		i += UnsafeNumericCast<idx_t>(sz);
		auto codepoint_thread = Utf8Proc::UTF8ToCodepoint(input_thread, sz, size_thread - j);
		input_thread += sz;
		j += UnsafeNumericCast<idx_t>(sz);
		// The first occurrence of a character wins.
		if (to_replace.count(codepoint_needle) == 0) {
			to_replace[codepoint_needle] = codepoint_thread;
		}
	}

	while (i < size_needle) {
		auto codepoint_needle = Utf8Proc::UTF8ToCodepoint(input_needle, sz, size_needle - i);
		input_needle += sz;
		i += UnsafeNumericCast<idx_t>(sz);
		if (to_replace.count(codepoint_needle) == 0) {
			to_delete.insert(codepoint_needle);
		}
	}
}

static string_t TranslateScalarFunction(const string_t &haystack, const TranslateMapping &mapping,
                                        vector<char> &result) {
	auto input_haystack = haystack.GetData();
	auto size_haystack = haystack.GetSize();
	result.clear();
	result.reserve(size_haystack);

	int32_t sz = 0, c_sz = 0;
	char c[5] = {'\0', '\0', '\0', '\0', '\0'};
	for (idx_t i = 0; i < size_haystack; i += UnsafeNumericCast<idx_t>(sz)) {
		auto codepoint_haystack = Utf8Proc::UTF8ToCodepoint(input_haystack, sz, size_haystack - i);
		auto replacement = mapping.to_replace.find(codepoint_haystack);
		if (replacement != mapping.to_replace.end()) {
			Utf8Proc::CodepointToUtf8(replacement->second, c_sz, c);
			result.insert(result.end(), c, c + c_sz);
		} else if (mapping.to_delete.count(codepoint_haystack) == 0) {
			result.insert(result.end(), input_haystack, input_haystack + sz);
		}
		input_haystack += sz;
	}

	if (result.size() > string_t::MAX_STRING_SIZE) {
		throw OutOfRangeException(
		    "Cannot create a string of size: '%d' in TRANSLATE, the maximum supported string size is: '%d'",
		    result.size(), string_t::MAX_STRING_SIZE);
	}
	return string_t(result.data(), UnsafeNumericCast<uint32_t>(result.size()));
}

static void TranslateFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	const auto &haystack_vector = args.data[0];
	const auto &needle_vector = args.data[1];
	const auto &thread_vector = args.data[2];

	const bool constant_mapping = needle_vector.GetVectorType() == VectorType::CONSTANT_VECTOR &&
	                              thread_vector.GetVectorType() == VectorType::CONSTANT_VECTOR;
	optional<TranslateMapping> mapping;
	vector<char> buffer;
	auto &heap = StringVector::GetStringHeap(result);
	TernaryExecutor::Execute<string_t, string_t, string_t, string_t>(
	    haystack_vector, needle_vector, thread_vector, result,
	    [&](string_t input_string, string_t needle_string, string_t thread_string) {
		    if (!constant_mapping || !mapping) {
			    mapping.emplace(needle_string, thread_string);
		    }
		    return heap.AddString(TranslateScalarFunction(input_string, *mapping, buffer));
	    });
}

ScalarFunction TranslateFun::GetFunction() {
	ScalarFunction fun({}, LogicalType::VARCHAR, TranslateFunction);
	fun.GetSignature()
	    .AddParameter("string", LogicalType::VARCHAR)
	    .AddParameter("from", LogicalType::VARCHAR)
	    .AddParameter("to", LogicalType::VARCHAR);
	fun.SetFallible();
	return fun;
}

} // namespace duckdb
