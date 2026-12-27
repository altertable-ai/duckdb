//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/enums/file_glob_options.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/constants.hpp"
#include "duckdb/common/shared_ptr.hpp"

namespace duckdb {

enum class FileGlobOptions : uint8_t { DISALLOW_EMPTY = 0, ALLOW_EMPTY = 1, FALLBACK_GLOB = 2 };

//! Tells a glob which folders it can skip: none of the files below them are wanted. It is a hint - a file system
//! that lists every folder anyway returns the same files, and the caller filters the files again.
class GlobDirectoryFilter {
public:
	virtual ~GlobDirectoryFilter() = default;
	//! Whether a wanted file can be below "directory": the full path of a folder the glob is about to list, in the
	//! form the glob returns paths in, with or without a trailing separator
	virtual bool MayContainMatches(const string &directory) const = 0;
};

struct FileGlobInput {
	FileGlobInput(FileGlobOptions options) // NOLINT: allow implicit conversion from FileGlobOptions
	    : behavior(options), allow_empty(options == FileGlobOptions::ALLOW_EMPTY) {
	}
	FileGlobInput(FileGlobOptions options, string extension_p)
	    : behavior(options), allow_empty(options == FileGlobOptions::ALLOW_EMPTY), extension(std::move(extension_p)) {
	}

	bool AllowsEmpty() const {
		return allow_empty || behavior == FileGlobOptions::ALLOW_EMPTY;
	}

	FileGlobOptions behavior;
	bool allow_empty;
	string extension;
	//! (Optional) The folders the glob can skip
	shared_ptr<GlobDirectoryFilter> directory_filter;
};

} // namespace duckdb
