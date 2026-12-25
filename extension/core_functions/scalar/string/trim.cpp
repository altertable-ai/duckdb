#include "core_functions/scalar/string_functions.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/common/vector_operations/unary_executor.hpp"
#include "duckdb/function/scalar/string_common.hpp"
#include "utf8proc.hpp"

#include <string.h>

namespace duckdb {

template <bool LTRIM, bool RTRIM>
struct TrimOperator {
	template <class INPUT_TYPE, class RESULT_TYPE>
	static RESULT_TYPE Operation(INPUT_TYPE input, StringHeap &heap) {
		return Trim(input, heap,
		            [](int32_t codepoint) { return utf8proc_category(codepoint) == UTF8PROC_CATEGORY_ZS; });
	}

	template <class PREDICATE>
	static string_t Trim(string_t input, StringHeap &heap, PREDICATE should_trim) {
		auto data = input.GetData();
		idx_t begin = 0;
		idx_t end = input.GetSize();
		int32_t codepoint;
		if (LTRIM) {
			while (begin < end) {
				auto bytes = DecodeCodepoint(data + begin, end - begin, codepoint);
				if (!should_trim(codepoint)) {
					break;
				}
				begin += bytes;
			}
		}

		if (RTRIM) {
			while (end > begin) {
				// Skip UTF-8 continuation bytes to find the start of the final codepoint.
				auto pos = end - 1;
				while (pos > begin && !IsCharacter(data[pos])) {
					pos--;
				}
				DecodeCodepoint(data + pos, end - pos, codepoint);
				if (!should_trim(codepoint)) {
					break;
				}
				end = pos;
			}
		}

		// Copy the trimmed string
		auto target = heap.EmptyString(end - begin);
		auto output = target.GetDataWriteable();
		memcpy(output, data + begin, end - begin);

		target.Finalize();
		return target;
	}
};

template <bool LTRIM, bool RTRIM>
static void UnaryTrimFunction(DataChunk &args, ExpressionState &state, Vector &result) {
	UnaryExecutor::ExecuteString<string_t, string_t, TrimOperator<LTRIM, RTRIM>>(args.data[0], result);
}

static void GetIgnoredCodepoints(string_t ignored, unordered_set<int32_t> &ignored_codepoints) {
	auto dataptr = ignored.GetData();
	auto size = ignored.GetSize();
	idx_t pos = 0;
	while (pos < size) {
		int32_t codepoint;
		pos += DecodeCodepoint(dataptr + pos, size - pos, codepoint);
		ignored_codepoints.insert(codepoint);
	}
}

template <bool LTRIM, bool RTRIM>
static void BinaryTrimFunction(DataChunk &input, ExpressionState &state, Vector &result) {
	const bool constant = input.data[1].GetVectorType() == VectorType::CONSTANT_VECTOR;
	unordered_set<int32_t> constant_codepoints;
	bool initialized = false;
	auto &heap = StringVector::GetStringHeap(result);
	BinaryExecutor::Execute<string_t, string_t, string_t>(
	    input.data[0], input.data[1], result, [&](string_t value, string_t ignored) {
		    unordered_set<int32_t> row_codepoints;
		    auto &codepoints = constant ? constant_codepoints : row_codepoints;
		    if (!initialized) {
			    GetIgnoredCodepoints(ignored, codepoints);
			    initialized = constant;
		    }
		    return TrimOperator<LTRIM, RTRIM>::Trim(
		        value, heap, [&](int32_t codepoint) { return codepoints.find(codepoint) != codepoints.end(); });
	    });
}

ScalarFunctionSet TrimFun::GetFunctions() {
	ScalarFunctionSet trim;
	ScalarFunction unary({}, LogicalType::VARCHAR, UnaryTrimFunction<true, true>);
	unary.GetSignature().AddParameter("string", LogicalType::VARCHAR);
	trim.AddFunction(unary);

	ScalarFunction binary({}, LogicalType::VARCHAR, BinaryTrimFunction<true, true>);
	binary.GetSignature().AddParameter("string", LogicalType::VARCHAR).AddParameter("characters", LogicalType::VARCHAR);
	trim.AddFunction(binary);
	return trim;
}

ScalarFunctionSet LtrimFun::GetFunctions() {
	ScalarFunctionSet ltrim;
	ScalarFunction unary({}, LogicalType::VARCHAR, UnaryTrimFunction<true, false>);
	unary.GetSignature().AddParameter("string", LogicalType::VARCHAR);
	ltrim.AddFunction(unary);

	ScalarFunction binary({}, LogicalType::VARCHAR, BinaryTrimFunction<true, false>);
	binary.GetSignature().AddParameter("string", LogicalType::VARCHAR).AddParameter("characters", LogicalType::VARCHAR);
	ltrim.AddFunction(binary);
	return ltrim;
}

ScalarFunctionSet RtrimFun::GetFunctions() {
	ScalarFunctionSet rtrim;
	ScalarFunction unary({}, LogicalType::VARCHAR, UnaryTrimFunction<false, true>);
	unary.GetSignature().AddParameter("string", LogicalType::VARCHAR);
	rtrim.AddFunction(unary);

	ScalarFunction binary({}, LogicalType::VARCHAR, BinaryTrimFunction<false, true>);
	binary.GetSignature().AddParameter("string", LogicalType::VARCHAR).AddParameter("characters", LogicalType::VARCHAR);
	rtrim.AddFunction(binary);
	return rtrim;
}

} // namespace duckdb
