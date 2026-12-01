#pragma once

#include "duckdb.hpp"

#include <jni.h>
#include <memory>
#include <string>
#include <vector>

// Value of the 'allowed_directories' or 'allowed_paths' option, these options
// can only be applied after the database is started
struct AllowedPathsOption {
	std::string key;
	duckdb::vector<std::string> paths;
};

std::unique_ptr<duckdb::DBConfig> create_db_config(JNIEnv *env, jboolean read_only, jobject java_config,
                                                   std::vector<AllowedPathsOption> &allowed_paths_options);

void apply_allowed_paths_options(duckdb::DatabaseInstance &db,
                                 const std::vector<AllowedPathsOption> &allowed_paths_options);
