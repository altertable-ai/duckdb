//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/multi_file/path_template.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/enums/file_glob_options.hpp"

namespace duckdb_re2 {
class RE2;
}

namespace duckdb {
class ClientContext;
class Expression;
struct MultiFilePushdownInfo;

//! A path whose folders and file names hold column values, e.g. "s3://bucket/logs/{service}/{ts:%Y/%m/%d}/*.json".
//! A placeholder is "{name}" - a VARCHAR column holding the text in its place - or "{name:format}" - a TIMESTAMP WITH
//! TIME ZONE column holding the UTC time spelled by the format, made of %Y, %m, %d, %H, %M, %S and literal text. The
//! rest of the path is a glob. A file whose path does not match the template has NULL in every column.
//!
//! Filters on the columns skip folders as well as files: a folder whose name rules out every file below it is not
//! listed at all (see PathTemplate::CreateDirectoryFilter).
class PathTemplate {
public:
	enum class SlotKind : uint8_t { TEXT, YEAR, MONTH, DAY, HOUR, MINUTE, SECOND };
	//! A value spelled in the path: the text of a VARCHAR column, or one part of the time of a timestamp column
	struct Slot {
		idx_t column;
		SlotKind kind;
	};
	struct Column {
		string name;
		bool is_timestamp;
		LogicalType GetType() const;
	};
	//! What the files under a folder can hold in one column
	struct ColumnDomain {
		enum class Kind : uint8_t {
			//! Anything - the folder does not tell
			UNKNOWN,
			//! Exactly "value", or NULL
			EXACT,
			//! A timestamp in [min, max], or NULL
			RANGE,
			//! NULL only
			NULL_ONLY
		};
		Kind kind = Kind::UNKNOWN;
		Value value;
		timestamp_t min;
		timestamp_t max;
	};
	enum class DirectoryMatch : uint8_t {
		//! The folder says nothing about the columns (it is not below the template's root, or not a folder the
		//! template describes)
		UNKNOWN,
		//! The folder matches the start of the template - see the domains
		MATCH,
		//! No file below the folder matches the template - all of its columns are NULL
		MISMATCH
	};

public:
	//! Parse a template - throws a BinderException describing what is wrong with it
	static shared_ptr<PathTemplate> Parse(const string &path_template);
	~PathTemplate();

	const string &GetTemplate() const {
		return path_template;
	}
	//! The glob listing every file the template can match
	const string &GetGlob() const {
		return glob;
	}
	const vector<Column> &GetColumns() const {
		return columns;
	}
	//! The index of the column with this name (case-insensitive), if any
	optional_idx FindColumn(const string &name) const;
	//! The value of every column for a file - all NULL when the path does not match the template
	vector<Value> GetValues(const string &path) const;
	//! What the files below a folder ("dir" or "dir/") can hold in each column
	DirectoryMatch GetDirectoryDomains(const string &directory, vector<ColumnDomain> &domains) const;

	//! A filter that skips the folders that can't hold a file for which all of "filters" are true. nullptr when the
	//! filters say nothing about the template's columns.
	static shared_ptr<GlobDirectoryFilter> CreateDirectoryFilter(shared_ptr<const PathTemplate> path_template,
	                                                             ClientContext &context,
	                                                             const MultiFilePushdownInfo &info,
	                                                             const vector<unique_ptr<Expression>> &filters);

private:
	PathTemplate();

	struct Segment {
		unique_ptr<duckdb_re2::RE2> regex;
		vector<Slot> slots;
	};

	static Value TimestampValue(const int32_t parts[6]);

private:
	string path_template;
	string glob;
	//! The folders before the first placeholder or wildcard - every path the template matches starts with it
	string root;
	vector<Column> columns;
	//! The template below the root
	unique_ptr<duckdb_re2::RE2> regex;
	vector<Slot> slots;
	//! The folders below the root, up to the file name or a "**" folder (which can stand for any number of folders)
	vector<Segment> segments;
	//! Whether "segments" ends at the file name - a folder that many levels deep is not one the template describes
	bool segments_reach_file = false;
};

} // namespace duckdb
