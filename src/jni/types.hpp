#pragma once

#include "duckdb.hpp"

#include <jni.h>

std::string type_to_jduckdb_type(duckdb::LogicalType logical_type);

/*
 * With a context the value is a bound parameter, its width is checked against the max_decimal_width setting of
 * the session. Without a context the width is not checked, such a value is cast to an existing type (appender).
 */
duckdb::Value create_value_from_bigdecimal(JNIEnv *env, jobject decimal,
                                           duckdb::optional_ptr<duckdb::ClientContext> context = nullptr);

duckdb::Value to_duckdb_value(JNIEnv *env, jobject param, duckdb::ClientContext &context);
