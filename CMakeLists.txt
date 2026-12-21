# Java and JNI

# Two JDKs are used by the build, they can be the same one:
# - JAVA_JNI: JDK 8+, it compiles the driver, the JNI bindings and the tests, and it has the JNI headers of the native
#   library. It is the JDK of the JAVA_JNI_HOME environment variable, otherwise the JDK that CMake detects (JAVA_HOME).
# - JAVA_FFM: JDK 25+, it compiles the FFM bindings. It is the JDK of the JAVA_FFM_HOME environment variable,
#   otherwise JAVA_JNI. The configuration fails when it is older than JDK 25 or older than JAVA_JNI.
# The class files have the version of the JDK that compiles them: the driver runs on the JDK of JAVA_JNI and later
# ones, it uses the FFM bindings on the JDK of JAVA_FFM and later ones.

set(JAVA_FFM_MIN_VERSION 25)

if(NOT "$ENV{JAVA_JNI_HOME}" STREQUAL "")
  # JAVA_HOME is the variable that the Java and JNI modules of CMake read
  file(TO_CMAKE_PATH "$ENV{JAVA_JNI_HOME}" JAVA_HOME)
  if(NOT IS_DIRECTORY "${JAVA_HOME}")
    message(FATAL_ERROR "JAVA_JNI_HOME is not a directory: ${JAVA_HOME}")
  endif()
  # the compiler of the Java language of the project is detected with the environment variable
  set(ENV{JAVA_HOME} "${JAVA_HOME}")
endif()

find_package(Java 1.8)

set(JAVA_AWT_LIBRARY NotNeeded)
set(JAVA_JVM_LIBRARY NotNeeded)

find_package(JNI)

cmake_minimum_required(VERSION 3.5...3.29)
set(CMAKE_CXX_STANDARD "17" CACHE STRING "C++ standard to enforce")
set(CMAKE_VERBOSE_MAKEFILE OFF)
set(CMAKE_POSITION_INDEPENDENT_CODE ON)
set(CMAKE_MSVC_RUNTIME_LIBRARY "MultiThreaded$<$<CONFIG:Debug>:Debug>")

option(ENABLE_ADDRESS_SANITIZER "Enable address sanitizer." FALSE)

if(NOT JNI_FOUND OR NOT Java_FOUND)
  message(FATAL_ERROR "JAVA_JNI is not found: set JAVA_JNI_HOME to JDK 8 or later")
endif()

set(JAVAC_JNI ${Java_JAVAC_EXECUTABLE})
set(JAR_JNI ${Java_JAR_EXECUTABLE})
if(Java_VERSION_MAJOR STREQUAL "1")
  set(JAVA_JNI_VERSION ${Java_VERSION_MINOR})
else()
  set(JAVA_JNI_VERSION ${Java_VERSION_MAJOR})
endif()

if(NOT JAVA_JNI_VERSION EQUAL 8)
  message(WARNING "JDK ${Java_VERSION} is used as JAVA_JNI to compile the driver, resulting binaries will NOT be compatible with JDK 8.")
endif()

# JAVA_FFM_HOME is kept in the cache, so the variable is not required when the build directory is configured again
if(NOT "$ENV{JAVA_FFM_HOME}" STREQUAL "")
  file(TO_CMAKE_PATH "$ENV{JAVA_FFM_HOME}" JAVA_FFM_HOME_ENV)
  set(JAVA_FFM_HOME "${JAVA_FFM_HOME_ENV}" CACHE PATH "JDK that compiles the FFM bindings" FORCE)
endif()
if(JAVA_FFM_HOME)
  set(JAVA_FFM_EXE_SUFFIX "")
  if(CMAKE_HOST_WIN32)
    set(JAVA_FFM_EXE_SUFFIX ".exe")
  endif()
  set(JAVAC_FFM "${JAVA_FFM_HOME}/bin/javac${JAVA_FFM_EXE_SUFFIX}")
  set(JAR_FFM "${JAVA_FFM_HOME}/bin/jar${JAVA_FFM_EXE_SUFFIX}")
  if(NOT EXISTS "${JAVAC_FFM}")
    message(FATAL_ERROR "JAVA_FFM_HOME has no Java compiler: ${JAVAC_FFM}")
  endif()
  # javac prints its version as "javac 25.0.1", JDK 8 prints "javac 1.8.0_472" to stderr
  execute_process(COMMAND ${JAVAC_FFM} -version OUTPUT_VARIABLE JAVAC_FFM_VERSION ERROR_VARIABLE JAVAC_FFM_VERSION)
  string(STRIP "${JAVAC_FFM_VERSION}" JAVAC_FFM_VERSION)
  if(NOT JAVAC_FFM_VERSION MATCHES "javac ([0-9]+)")
    message(FATAL_ERROR "Cannot detect the version of the JDK of JAVA_FFM_HOME: '${JAVAC_FFM_VERSION}' (${JAVAC_FFM})")
  endif()
  set(JAVA_FFM_VERSION ${CMAKE_MATCH_1})
  if(JAVA_FFM_VERSION LESS JAVA_FFM_MIN_VERSION)
    message(FATAL_ERROR "JDK ${JAVA_FFM_MIN_VERSION} or later is required as JAVA_FFM to compile the FFM bindings, JAVA_FFM_HOME is '${JAVAC_FFM_VERSION}' (${JAVAC_FFM})")
  endif()
else()
  set(JAVAC_FFM ${JAVAC_JNI})
  set(JAR_FFM ${JAR_JNI})
  set(JAVA_FFM_VERSION ${JAVA_JNI_VERSION})
  if(JAVA_FFM_VERSION LESS JAVA_FFM_MIN_VERSION)
    message(FATAL_ERROR "JDK ${JAVA_FFM_MIN_VERSION} or later is required as JAVA_FFM to compile the FFM bindings, JAVA_JNI is JDK ${Java_VERSION} (${JAVAC_JNI}): set JAVA_FFM_HOME to JDK ${JAVA_FFM_MIN_VERSION} or later")
  endif()
endif()

if(JAVA_FFM_VERSION LESS JAVA_JNI_VERSION)
  message(FATAL_ERROR "JAVA_FFM must not be older than JAVA_JNI: JAVA_FFM is JDK ${JAVA_FFM_VERSION} (${JAVAC_FFM}), JAVA_JNI is JDK ${JAVA_JNI_VERSION} (${JAVAC_JNI})")
endif()

if(JAVA_FFM_VERSION GREATER JAVA_FFM_MIN_VERSION)
  message(WARNING "JDK ${JAVA_FFM_VERSION} is used as JAVA_FFM to compile the FFM bindings, resulting binaries will NOT use the FFM bindings on JDK older than ${JAVA_FFM_VERSION}.")
endif()

include(UseJava)

set(CMAKE_OSX_DEPLOYMENT_TARGET "11.0" CACHE STRING "Minimum macOS version")

# project definition

project(DuckDBJava C CXX Java)

if (NOT CMAKE_BUILD_TYPE OR CMAKE_BUILD_TYPE STREQUAL "")
    set(CMAKE_BUILD_TYPE "Release" CACHE STRING "" FORCE)
endif()


# variables set by vendor.py

set(DUCKDB_INCLUDE_DIRS
  src/duckdb/extension/core_functions/include
  src/duckdb/extension/icu/collation/include
  src/duckdb/extension/icu/datetime/include
  src/duckdb/extension/icu/include
  src/duckdb/extension/json/include
  src/duckdb/extension/parquet/include
  src/duckdb/src/include
  src/duckdb/third_party/brotli/common
  src/duckdb/third_party/brotli/common
  src/duckdb/third_party/brotli/dec
  src/duckdb/third_party/brotli/dec
  src/duckdb/third_party/brotli/enc
  src/duckdb/third_party/brotli/enc
  src/duckdb/third_party/brotli/include
  src/duckdb/third_party/brotli/include
  src/duckdb/third_party/concurrentqueue
  src/duckdb/third_party/fast_float
  src/duckdb/third_party/fmt/include
  src/duckdb/third_party/fsst
  src/duckdb/third_party/httplib
  src/duckdb/third_party/hyperloglog
  src/duckdb/third_party/jaro_winkler
  src/duckdb/third_party/jaro_winkler
  src/duckdb/third_party/jaro_winkler/details
  src/duckdb/third_party/lz4
  src/duckdb/third_party/lz4
  src/duckdb/third_party/mbedtls
  src/duckdb/third_party/mbedtls/include
  src/duckdb/third_party/mbedtls/include
  src/duckdb/third_party/mbedtls/library
  src/duckdb/third_party/parquet
  src/duckdb/third_party/pcg
  src/duckdb/third_party/pdqsort
  src/duckdb/third_party/re2
  src/duckdb/third_party/ska_sort
  src/duckdb/third_party/skiplist
  src/duckdb/third_party/snappy
  src/duckdb/third_party/tdigest
  src/duckdb/third_party/thrift
  src/duckdb/third_party/utf8proc
  src/duckdb/third_party/utf8proc/include
  src/duckdb/third_party/vergesort
  src/duckdb/third_party/yyjson/include
  src/duckdb/third_party/zstd/include
  src/duckdb/third_party/zstd/include
  src/duckdb/tools/cpp)

set(JEMALLOC_INCLUDE_DIRS
  src/duckdb/third_party/jemalloc/include)

set(DUCKDB_DEFINITIONS
  -DDUCKDB_EXTENSION_CORE_FUNCTIONS_LINKED
  -DDUCKDB_EXTENSION_PARQUET_LINKED
  -DDUCKDB_EXTENSION_ICU_LINKED
  -DDUCKDB_EXTENSION_JSON_LINKED)

set(DUCKDB_SRC_FILES 
  src/duckdb/extension/core_functions/aggregate/variant/variant_group_object.cpp
  src/duckdb/extension/core_functions/core_functions_extension.cpp
  src/duckdb/extension/core_functions/function_list.cpp
  src/duckdb/extension/core_functions/lambda_functions.cpp
  src/duckdb/extension/core_functions/scalar/bit/bitstring.cpp
  src/duckdb/extension/core_functions/scalar/enum/enum_functions.cpp
  src/duckdb/extension/core_functions/scalar/math/numeric.cpp
  src/duckdb/extension/core_functions/scalar/operators/bitwise.cpp
  src/duckdb/extension/icu/collation/collation_collator.cpp
  src/duckdb/extension/icu/collation/collation_loader.cpp
  src/duckdb/extension/icu/collation/collation_normalizer.cpp
  src/duckdb/extension/icu/collation/generated/collation_data.cpp
  src/duckdb/extension/icu/datetime/astronomy.cpp
  src/duckdb/extension/icu/datetime/calendar.cpp
  src/duckdb/extension/icu/datetime/chinese.cpp
  src/duckdb/extension/icu/datetime/coptic.cpp
  src/duckdb/extension/icu/datetime/generated/tz_data.cpp
  src/duckdb/extension/icu/datetime/grego.cpp
  src/duckdb/extension/icu/datetime/gregorian.cpp
  src/duckdb/extension/icu/datetime/hebrew.cpp
  src/duckdb/extension/icu/datetime/islamic.cpp
  src/duckdb/extension/icu/datetime/japanese.cpp
  src/duckdb/extension/icu/datetime/persian.cpp
  src/duckdb/extension/icu/datetime/timezone.cpp
  src/duckdb/extension/icu/datetime/tz_loader.cpp
  src/duckdb/extension/icu/icu-dateadd.cpp
  src/duckdb/extension/icu/icu-datefunc.cpp
  src/duckdb/extension/icu/icu-datepart.cpp
  src/duckdb/extension/icu/icu-datesub.cpp
  src/duckdb/extension/icu/icu-datetime.cpp
  src/duckdb/extension/icu/icu-datetrunc.cpp
  src/duckdb/extension/icu/icu-list-range.cpp
  src/duckdb/extension/icu/icu-makedate.cpp
  src/duckdb/extension/icu/icu-strptime.cpp
  src/duckdb/extension/icu/icu-strtime.cpp
  src/duckdb/extension/icu/icu-table-range.cpp
  src/duckdb/extension/icu/icu-timebucket.cpp
  src/duckdb/extension/icu/icu-timezone.cpp
  src/duckdb/extension/icu/icu_common.cpp
  src/duckdb/extension/icu/icu_extension.cpp
  src/duckdb/extension/json/json_common.cpp
  src/duckdb/extension/json/json_deserializer.cpp
  src/duckdb/extension/json/json_enums.cpp
  src/duckdb/extension/json/json_extension.cpp
  src/duckdb/extension/json/json_functions.cpp
  src/duckdb/extension/json/json_reader.cpp
  src/duckdb/extension/json/json_scan.cpp
  src/duckdb/extension/json/json_schema_inference.cpp
  src/duckdb/extension/json/json_serializer.cpp
  src/duckdb/extension/json/serialize_json.cpp
  src/duckdb/extension/loader/static_extension_autoregister.cpp
  src/duckdb/extension/parquet/column_reader.cpp
  src/duckdb/extension/parquet/column_writer.cpp
  src/duckdb/extension/parquet/parquet_column_schema.cpp
  src/duckdb/extension/parquet/parquet_compression.cpp
  src/duckdb/extension/parquet/parquet_crypto.cpp
  src/duckdb/extension/parquet/parquet_extension.cpp
  src/duckdb/extension/parquet/parquet_field_id.cpp
  src/duckdb/extension/parquet/parquet_file_metadata_cache.cpp
  src/duckdb/extension/parquet/parquet_float16.cpp
  src/duckdb/extension/parquet/parquet_geometry.cpp
  src/duckdb/extension/parquet/parquet_int96.cpp
  src/duckdb/extension/parquet/parquet_metadata.cpp
  src/duckdb/extension/parquet/parquet_multi_file_info.cpp
  src/duckdb/extension/parquet/parquet_page_index.cpp
  src/duckdb/extension/parquet/parquet_prefetch_cost_model.cpp
  src/duckdb/extension/parquet/parquet_reader.cpp
  src/duckdb/extension/parquet/parquet_shredding.cpp
  src/duckdb/extension/parquet/parquet_statistics.cpp
  src/duckdb/extension/parquet/parquet_timestamp.cpp
  src/duckdb/extension/parquet/parquet_writer.cpp
  src/duckdb/extension/parquet/read_single_parquet_file.cpp
  src/duckdb/extension/parquet/reader/variant/parquet_variant_shredding.cpp
  src/duckdb/extension/parquet/serialize_parquet.cpp
  src/duckdb/generated_extension_loader_package_build.cpp
  src/duckdb/src/common/adbc/adbc.cpp
  src/duckdb/src/common/crypto/md5.cpp
  src/duckdb/src/common/enum_util.cpp
  src/duckdb/src/common/util/util_parsed_expression.cpp
  src/duckdb/src/common/value_operations/comparison_operations.cpp
  src/duckdb/src/common/vector_operations/boolean_operators.cpp
  src/duckdb/src/common/vector_operations/comparison_operators.cpp
  src/duckdb/src/common/vector_operations/generators.cpp
  src/duckdb/src/common/vector_operations/is_distinct_from.cpp
  src/duckdb/src/common/vector_operations/null_operations.cpp
  src/duckdb/src/common/vector_operations/numeric_inplace_operators.cpp
  src/duckdb/src/common/vector_operations/scalar_executor.cpp
  src/duckdb/src/common/vector_operations/string_comparison.cpp
  src/duckdb/src/common/vector_operations/vector_cast.cpp
  src/duckdb/src/common/vector_operations/vector_copy.cpp
  src/duckdb/src/common/vector_operations/vector_hash.cpp
  src/duckdb/src/common/vector_operations/vector_storage.cpp
  src/duckdb/src/execution/operator/csv_scanner/encode/csv_encoder.cpp
  src/duckdb/src/function/cast/union/from_struct.cpp
  src/duckdb/src/function/scalar/date/strftime.cpp
  src/duckdb/src/function/scalar/geometry/geometry_functions.cpp
  src/duckdb/src/function/scalar/map/map_contains.cpp
  src/duckdb/src/function/scalar/sequence/nextval.cpp
  src/duckdb/src/function/table/version/pragma_version.cpp
  src/duckdb/src/function/variant/variant_shredding.cpp
  src/duckdb/src/main/capi/v1/aggregate_function-c.cpp
  src/duckdb/src/main/capi/v1/appender-c.cpp
  src/duckdb/src/main/capi/v1/arrow-c.cpp
  src/duckdb/src/main/capi/v1/cast/from_decimal-c.cpp
  src/duckdb/src/main/capi/v1/cast/utils-c.cpp
  src/duckdb/src/main/capi/v1/cast_function-c.cpp
  src/duckdb/src/main/capi/v1/catalog-c.cpp
  src/duckdb/src/main/capi/v1/config-c.cpp
  src/duckdb/src/main/capi/v1/config_options-c.cpp
  src/duckdb/src/main/capi/v1/copy_function-c.cpp
  src/duckdb/src/main/capi/v1/data_chunk-c.cpp
  src/duckdb/src/main/capi/v1/datetime-c.cpp
  src/duckdb/src/main/capi/v1/duckdb-c.cpp
  src/duckdb/src/main/capi/v1/duckdb_value-c.cpp
  src/duckdb/src/main/capi/v1/error_data-c.cpp
  src/duckdb/src/main/capi/v1/expression-c.cpp
  src/duckdb/src/main/capi/v1/file_system-c.cpp
  src/duckdb/src/main/capi/v1/helper-c.cpp
  src/duckdb/src/main/capi/v1/hugeint-c.cpp
  src/duckdb/src/main/capi/v1/logging-c.cpp
  src/duckdb/src/main/capi/v1/logical_types-c.cpp
  src/duckdb/src/main/capi/v1/pending-c.cpp
  src/duckdb/src/main/capi/v1/prepared-c.cpp
  src/duckdb/src/main/capi/v1/profiling_info-c.cpp
  src/duckdb/src/main/capi/v1/replacement_scan-c.cpp
  src/duckdb/src/main/capi/v1/result-c.cpp
  src/duckdb/src/main/capi/v1/scalar_function-c.cpp
  src/duckdb/src/main/capi/v1/stream-c.cpp
  src/duckdb/src/main/capi/v1/table_description-c.cpp
  src/duckdb/src/main/capi/v1/table_function-c.cpp
  src/duckdb/src/main/capi/v1/threading-c.cpp
  src/duckdb/src/main/capi/v1/value-c.cpp
  src/duckdb/src/main/extension/extension_alias.cpp
  src/duckdb/src/main/extension/extension_helper.cpp
  src/duckdb/src/main/extension/extension_install.cpp
  src/duckdb/src/main/extension/extension_install_dynamic.cpp
  src/duckdb/src/main/extension/extension_load.cpp
  src/duckdb/src/main/extension/extension_load_dynamic.cpp
  src/duckdb/src/main/extension/extension_loader.cpp
  src/duckdb/src/main/extension/extension_repository_manager.cpp
  src/duckdb/src/main/extension/external_extension_provider.cpp
  src/duckdb/src/main/extension/linked_extension_registry.cpp
  src/duckdb/src/main/http/http_client_httplib.cpp
  src/duckdb/src/main/settings/autogenerated_settings.cpp
  src/duckdb/src/main/settings/autogenerated_settings_registry.cpp
  src/duckdb/src/main/settings/custom_settings.cpp
  src/duckdb/src/main/settings/settings.cpp
  src/duckdb/src/optimizer/matcher/expression_matcher.cpp
  src/duckdb/src/storage/block_allocator/block_allocator.cpp
  src/duckdb/third_party/brotli/common/constants.cpp
  src/duckdb/third_party/brotli/common/context.cpp
  src/duckdb/third_party/brotli/common/dictionary.cpp
  src/duckdb/third_party/brotli/common/platform.cpp
  src/duckdb/third_party/brotli/common/shared_dictionary.cpp
  src/duckdb/third_party/brotli/common/transform.cpp
  src/duckdb/third_party/brotli/dec/bit_reader.cpp
  src/duckdb/third_party/brotli/dec/decode.cpp
  src/duckdb/third_party/brotli/dec/huffman.cpp
  src/duckdb/third_party/brotli/dec/state.cpp
  src/duckdb/third_party/brotli/enc/backward_references.cpp
  src/duckdb/third_party/brotli/enc/backward_references_hq.cpp
  src/duckdb/third_party/brotli/enc/bit_cost.cpp
  src/duckdb/third_party/brotli/enc/block_splitter.cpp
  src/duckdb/third_party/brotli/enc/brotli_bit_stream.cpp
  src/duckdb/third_party/brotli/enc/cluster.cpp
  src/duckdb/third_party/brotli/enc/command.cpp
  src/duckdb/third_party/brotli/enc/compound_dictionary.cpp
  src/duckdb/third_party/brotli/enc/compress_fragment.cpp
  src/duckdb/third_party/brotli/enc/compress_fragment_two_pass.cpp
  src/duckdb/third_party/brotli/enc/dictionary_hash.cpp
  src/duckdb/third_party/brotli/enc/encode.cpp
  src/duckdb/third_party/brotli/enc/encoder_dict.cpp
  src/duckdb/third_party/brotli/enc/entropy_encode.cpp
  src/duckdb/third_party/brotli/enc/fast_log.cpp
  src/duckdb/third_party/brotli/enc/histogram.cpp
  src/duckdb/third_party/brotli/enc/literal_cost.cpp
  src/duckdb/third_party/brotli/enc/memory.cpp
  src/duckdb/third_party/brotli/enc/metablock.cpp
  src/duckdb/third_party/brotli/enc/static_dict.cpp
  src/duckdb/third_party/brotli/enc/utf8_util.cpp
  src/duckdb/third_party/fmt/format.cc
  src/duckdb/third_party/fsst/libfsst.cpp
  src/duckdb/third_party/hyperloglog/hyperloglog.cpp
  src/duckdb/third_party/hyperloglog/sds.cpp
  src/duckdb/third_party/lz4/lz4.cpp
  src/duckdb/third_party/mbedtls/library/aes.cpp
  src/duckdb/third_party/mbedtls/library/asn1parse.cpp
  src/duckdb/third_party/mbedtls/library/asn1write.cpp
  src/duckdb/third_party/mbedtls/library/base64.cpp
  src/duckdb/third_party/mbedtls/library/bignum.cpp
  src/duckdb/third_party/mbedtls/library/bignum_core.cpp
  src/duckdb/third_party/mbedtls/library/cipher.cpp
  src/duckdb/third_party/mbedtls/library/cipher_wrap.cpp
  src/duckdb/third_party/mbedtls/library/constant_time.cpp
  src/duckdb/third_party/mbedtls/library/gcm.cpp
  src/duckdb/third_party/mbedtls/library/md.cpp
  src/duckdb/third_party/mbedtls/library/oid.cpp
  src/duckdb/third_party/mbedtls/library/pem.cpp
  src/duckdb/third_party/mbedtls/library/pk.cpp
  src/duckdb/third_party/mbedtls/library/pk_wrap.cpp
  src/duckdb/third_party/mbedtls/library/pkparse.cpp
  src/duckdb/third_party/mbedtls/library/platform.cpp
  src/duckdb/third_party/mbedtls/library/platform_util.cpp
  src/duckdb/third_party/mbedtls/library/rsa.cpp
  src/duckdb/third_party/mbedtls/library/rsa_alt_helpers.cpp
  src/duckdb/third_party/mbedtls/library/sha1.cpp
  src/duckdb/third_party/mbedtls/library/sha256.cpp
  src/duckdb/third_party/mbedtls/mbedtls_wrapper.cpp
  src/duckdb/third_party/parquet/parquet_types.cpp
  src/duckdb/third_party/re2/re2/bitmap256.cc
  src/duckdb/third_party/re2/re2/bitstate.cc
  src/duckdb/third_party/re2/re2/compile.cc
  src/duckdb/third_party/re2/re2/dfa.cc
  src/duckdb/third_party/re2/re2/filtered_re2.cc
  src/duckdb/third_party/re2/re2/mimics_pcre.cc
  src/duckdb/third_party/re2/re2/nfa.cc
  src/duckdb/third_party/re2/re2/onepass.cc
  src/duckdb/third_party/re2/re2/parse.cc
  src/duckdb/third_party/re2/re2/perl_groups.cc
  src/duckdb/third_party/re2/re2/prefilter.cc
  src/duckdb/third_party/re2/re2/prefilter_tree.cc
  src/duckdb/third_party/re2/re2/prog.cc
  src/duckdb/third_party/re2/re2/re2.cc
  src/duckdb/third_party/re2/re2/regexp.cc
  src/duckdb/third_party/re2/re2/set.cc
  src/duckdb/third_party/re2/re2/simplify.cc
  src/duckdb/third_party/re2/re2/stringpiece.cc
  src/duckdb/third_party/re2/re2/tostring.cc
  src/duckdb/third_party/re2/re2/unicode_casefold.cc
  src/duckdb/third_party/re2/re2/unicode_groups.cc
  src/duckdb/third_party/re2/util/rune.cc
  src/duckdb/third_party/re2/util/strutil.cc
  src/duckdb/third_party/skiplist/SkipList.cpp
  src/duckdb/third_party/snappy/snappy-sinksource.cc
  src/duckdb/third_party/snappy/snappy.cc
  src/duckdb/third_party/thrift/thrift/protocol/TProtocol.cpp
  src/duckdb/third_party/thrift/thrift/transport/TBufferTransports.cpp
  src/duckdb/third_party/thrift/thrift/transport/TTransportException.cpp
  src/duckdb/third_party/utf8proc/utf8proc.cpp
  src/duckdb/third_party/utf8proc/utf8proc_wrapper.cpp
  src/duckdb/third_party/yyjson/yyjson.cpp
  src/duckdb/third_party/zstd/common/debug.cpp
  src/duckdb/third_party/zstd/common/entropy_common.cpp
  src/duckdb/third_party/zstd/common/error_private.cpp
  src/duckdb/third_party/zstd/common/fse_decompress.cpp
  src/duckdb/third_party/zstd/common/pool.cpp
  src/duckdb/third_party/zstd/common/threading.cpp
  src/duckdb/third_party/zstd/common/xxhash.cpp
  src/duckdb/third_party/zstd/common/zstd_common.cpp
  src/duckdb/third_party/zstd/compress/fse_compress.cpp
  src/duckdb/third_party/zstd/compress/hist.cpp
  src/duckdb/third_party/zstd/compress/huf_compress.cpp
  src/duckdb/third_party/zstd/compress/zstd_compress.cpp
  src/duckdb/third_party/zstd/compress/zstd_compress_literals.cpp
  src/duckdb/third_party/zstd/compress/zstd_compress_sequences.cpp
  src/duckdb/third_party/zstd/compress/zstd_compress_superblock.cpp
  src/duckdb/third_party/zstd/compress/zstd_double_fast.cpp
  src/duckdb/third_party/zstd/compress/zstd_fast.cpp
  src/duckdb/third_party/zstd/compress/zstd_lazy.cpp
  src/duckdb/third_party/zstd/compress/zstd_ldm.cpp
  src/duckdb/third_party/zstd/compress/zstd_opt.cpp
  src/duckdb/third_party/zstd/compress/zstdmt_compress.cpp
  src/duckdb/third_party/zstd/decompress/huf_decompress.cpp
  src/duckdb/third_party/zstd/decompress/zstd_ddict.cpp
  src/duckdb/third_party/zstd/decompress/zstd_decompress.cpp
  src/duckdb/third_party/zstd/decompress/zstd_decompress_block.cpp
  src/duckdb/third_party/zstd/deprecated/zbuff_common.cpp
  src/duckdb/third_party/zstd/deprecated/zbuff_compress.cpp
  src/duckdb/third_party/zstd/deprecated/zbuff_decompress.cpp
  src/duckdb/third_party/zstd/dict/cover.cpp
  src/duckdb/third_party/zstd/dict/divsufsort.cpp
  src/duckdb/third_party/zstd/dict/fastcover.cpp
  src/duckdb/third_party/zstd/dict/zdict.cpp
  src/duckdb/tools/cpp/duckdb_cpp.cpp
  src/duckdb/ub_extension_core_functions_aggregate_algebraic.cpp
  src/duckdb/ub_extension_core_functions_aggregate_distributive.cpp
  src/duckdb/ub_extension_core_functions_aggregate_holistic.cpp
  src/duckdb/ub_extension_core_functions_aggregate_nested.cpp
  src/duckdb/ub_extension_core_functions_aggregate_regression.cpp
  src/duckdb/ub_extension_core_functions_scalar_array.cpp
  src/duckdb/ub_extension_core_functions_scalar_blob.cpp
  src/duckdb/ub_extension_core_functions_scalar_date.cpp
  src/duckdb/ub_extension_core_functions_scalar_debug.cpp
  src/duckdb/ub_extension_core_functions_scalar_generic.cpp
  src/duckdb/ub_extension_core_functions_scalar_list.cpp
  src/duckdb/ub_extension_core_functions_scalar_map.cpp
  src/duckdb/ub_extension_core_functions_scalar_random.cpp
  src/duckdb/ub_extension_core_functions_scalar_string.cpp
  src/duckdb/ub_extension_core_functions_scalar_struct.cpp
  src/duckdb/ub_extension_core_functions_scalar_union.cpp
  src/duckdb/ub_extension_json_json_functions.cpp
  src/duckdb/ub_extension_parquet_decoder.cpp
  src/duckdb/ub_extension_parquet_reader.cpp
  src/duckdb/ub_extension_parquet_writer.cpp
  src/duckdb/ub_extension_parquet_writer_variant.cpp
  src/duckdb/ub_src_catalog.cpp
  src/duckdb/ub_src_catalog_catalog_entry.cpp
  src/duckdb/ub_src_catalog_catalog_entry_dependency.cpp
  src/duckdb/ub_src_catalog_default.cpp
  src/duckdb/ub_src_common.cpp
  src/duckdb/ub_src_common_adbc_nanoarrow.cpp
  src/duckdb/ub_src_common_allocator.cpp
  src/duckdb/ub_src_common_arrow.cpp
  src/duckdb/ub_src_common_arrow_appender.cpp
  src/duckdb/ub_src_common_compression.cpp
  src/duckdb/ub_src_common_enums.cpp
  src/duckdb/ub_src_common_exception.cpp
  src/duckdb/ub_src_common_gzip.cpp
  src/duckdb/ub_src_common_multi_file.cpp
  src/duckdb/ub_src_common_operator.cpp
  src/duckdb/ub_src_common_progress_bar.cpp
  src/duckdb/ub_src_common_row_operations.cpp
  src/duckdb/ub_src_common_serializer.cpp
  src/duckdb/ub_src_common_sort.cpp
  src/duckdb/ub_src_common_tree_renderer.cpp
  src/duckdb/ub_src_common_types.cpp
  src/duckdb/ub_src_common_types_column.cpp
  src/duckdb/ub_src_common_types_row.cpp
  src/duckdb/ub_src_common_types_variant.cpp
  src/duckdb/ub_src_common_vector.cpp
  src/duckdb/ub_src_execution.cpp
  src/duckdb/ub_src_execution_aggregate.cpp
  src/duckdb/ub_src_execution_expression_executor.cpp
  src/duckdb/ub_src_execution_index.cpp
  src/duckdb/ub_src_execution_index_art.cpp
  src/duckdb/ub_src_execution_nested_loop_join.cpp
  src/duckdb/ub_src_execution_operator_aggregate.cpp
  src/duckdb/ub_src_execution_operator_csv_scanner_buffer_manager.cpp
  src/duckdb/ub_src_execution_operator_csv_scanner_scanner.cpp
  src/duckdb/ub_src_execution_operator_csv_scanner_sniffer.cpp
  src/duckdb/ub_src_execution_operator_csv_scanner_state_machine.cpp
  src/duckdb/ub_src_execution_operator_csv_scanner_table_function.cpp
  src/duckdb/ub_src_execution_operator_csv_scanner_util.cpp
  src/duckdb/ub_src_execution_operator_filter.cpp
  src/duckdb/ub_src_execution_operator_helper.cpp
  src/duckdb/ub_src_execution_operator_join.cpp
  src/duckdb/ub_src_execution_operator_order.cpp
  src/duckdb/ub_src_execution_operator_persistent.cpp
  src/duckdb/ub_src_execution_operator_projection.cpp
  src/duckdb/ub_src_execution_operator_scan.cpp
  src/duckdb/ub_src_execution_operator_schema.cpp
  src/duckdb/ub_src_execution_operator_set.cpp
  src/duckdb/ub_src_execution_physical_plan.cpp
  src/duckdb/ub_src_execution_sample.cpp
  src/duckdb/ub_src_function.cpp
  src/duckdb/ub_src_function_aggregate.cpp
  src/duckdb/ub_src_function_aggregate_distributive.cpp
  src/duckdb/ub_src_function_cast.cpp
  src/duckdb/ub_src_function_cast_variant.cpp
  src/duckdb/ub_src_function_pragma.cpp
  src/duckdb/ub_src_function_scalar.cpp
  src/duckdb/ub_src_function_scalar_comparison.cpp
  src/duckdb/ub_src_function_scalar_compressed_materialization.cpp
  src/duckdb/ub_src_function_scalar_generic.cpp
  src/duckdb/ub_src_function_scalar_list.cpp
  src/duckdb/ub_src_function_scalar_operator.cpp
  src/duckdb/ub_src_function_scalar_string.cpp
  src/duckdb/ub_src_function_scalar_string_regexp.cpp
  src/duckdb/ub_src_function_scalar_struct.cpp
  src/duckdb/ub_src_function_scalar_system.cpp
  src/duckdb/ub_src_function_scalar_variant.cpp
  src/duckdb/ub_src_function_table.cpp
  src/duckdb/ub_src_function_table_arrow.cpp
  src/duckdb/ub_src_function_table_system.cpp
  src/duckdb/ub_src_function_window.cpp
  src/duckdb/ub_src_logging.cpp
  src/duckdb/ub_src_main.cpp
  src/duckdb/ub_src_main_buffered_data.cpp
  src/duckdb/ub_src_main_capi_v2.cpp
  src/duckdb/ub_src_main_http.cpp
  src/duckdb/ub_src_main_profiler.cpp
  src/duckdb/ub_src_main_secret.cpp
  src/duckdb/ub_src_optimizer.cpp
  src/duckdb/ub_src_optimizer_compressed_materialization.cpp
  src/duckdb/ub_src_optimizer_duplicate_eliminated_domain.cpp
  src/duckdb/ub_src_optimizer_join_order.cpp
  src/duckdb/ub_src_optimizer_pullup.cpp
  src/duckdb/ub_src_optimizer_pushdown.cpp
  src/duckdb/ub_src_optimizer_relation_statistics.cpp
  src/duckdb/ub_src_optimizer_rule.cpp
  src/duckdb/ub_src_optimizer_statistics_expression.cpp
  src/duckdb/ub_src_optimizer_statistics_operator.cpp
  src/duckdb/ub_src_parallel.cpp
  src/duckdb/ub_src_parser.cpp
  src/duckdb/ub_src_parser_constraints.cpp
  src/duckdb/ub_src_parser_expression.cpp
  src/duckdb/ub_src_parser_parsed_data.cpp
  src/duckdb/ub_src_parser_peg.cpp
  src/duckdb/ub_src_parser_peg_keyword_helper.cpp
  src/duckdb/ub_src_parser_peg_tokenizer.cpp
  src/duckdb/ub_src_parser_peg_transformer.cpp
  src/duckdb/ub_src_parser_query_node.cpp
  src/duckdb/ub_src_parser_statement.cpp
  src/duckdb/ub_src_parser_tableref.cpp
  src/duckdb/ub_src_planner.cpp
  src/duckdb/ub_src_planner_binder_expression.cpp
  src/duckdb/ub_src_planner_binder_query_node.cpp
  src/duckdb/ub_src_planner_binder_statement.cpp
  src/duckdb/ub_src_planner_binder_tableref.cpp
  src/duckdb/ub_src_planner_expression.cpp
  src/duckdb/ub_src_planner_expression_binder.cpp
  src/duckdb/ub_src_planner_filter.cpp
  src/duckdb/ub_src_planner_operator.cpp
  src/duckdb/ub_src_planner_sql_export.cpp
  src/duckdb/ub_src_planner_subquery.cpp
  src/duckdb/ub_src_storage.cpp
  src/duckdb/ub_src_storage_buffer.cpp
  src/duckdb/ub_src_storage_checkpoint.cpp
  src/duckdb/ub_src_storage_compression.cpp
  src/duckdb/ub_src_storage_compression_alp.cpp
  src/duckdb/ub_src_storage_compression_chimp.cpp
  src/duckdb/ub_src_storage_compression_dict_fsst.cpp
  src/duckdb/ub_src_storage_compression_dictionary.cpp
  src/duckdb/ub_src_storage_compression_roaring.cpp
  src/duckdb/ub_src_storage_external_file_cache.cpp
  src/duckdb/ub_src_storage_metadata.cpp
  src/duckdb/ub_src_storage_serialization.cpp
  src/duckdb/ub_src_storage_statistics.cpp
  src/duckdb/ub_src_storage_table.cpp
  src/duckdb/ub_src_storage_table_variant.cpp
  src/duckdb/ub_src_transaction.cpp)

set(JEMALLOC_SRC_FILES 
  src/duckdb/third_party/jemalloc/src/arena.c
  src/duckdb/third_party/jemalloc/src/background_thread.c
  src/duckdb/third_party/jemalloc/src/base.c
  src/duckdb/third_party/jemalloc/src/batcher.c
  src/duckdb/third_party/jemalloc/src/bin.c
  src/duckdb/third_party/jemalloc/src/bin_info.c
  src/duckdb/third_party/jemalloc/src/bitmap.c
  src/duckdb/third_party/jemalloc/src/buf_writer.c
  src/duckdb/third_party/jemalloc/src/cache_bin.c
  src/duckdb/third_party/jemalloc/src/ckh.c
  src/duckdb/third_party/jemalloc/src/counter.c
  src/duckdb/third_party/jemalloc/src/ctl.c
  src/duckdb/third_party/jemalloc/src/decay.c
  src/duckdb/third_party/jemalloc/src/div.c
  src/duckdb/third_party/jemalloc/src/ecache.c
  src/duckdb/third_party/jemalloc/src/edata.c
  src/duckdb/third_party/jemalloc/src/edata_cache.c
  src/duckdb/third_party/jemalloc/src/ehooks.c
  src/duckdb/third_party/jemalloc/src/emap.c
  src/duckdb/third_party/jemalloc/src/eset.c
  src/duckdb/third_party/jemalloc/src/exp_grow.c
  src/duckdb/third_party/jemalloc/src/extent.c
  src/duckdb/third_party/jemalloc/src/extent_dss.c
  src/duckdb/third_party/jemalloc/src/extent_mmap.c
  src/duckdb/third_party/jemalloc/src/fxp.c
  src/duckdb/third_party/jemalloc/src/hook.c
  src/duckdb/third_party/jemalloc/src/hpa.c
  src/duckdb/third_party/jemalloc/src/hpa_hooks.c
  src/duckdb/third_party/jemalloc/src/hpdata.c
  src/duckdb/third_party/jemalloc/src/inspect.c
  src/duckdb/third_party/jemalloc/src/jemalloc.c
  src/duckdb/third_party/jemalloc/src/large.c
  src/duckdb/third_party/jemalloc/src/log.c
  src/duckdb/third_party/jemalloc/src/malloc_io.c
  src/duckdb/third_party/jemalloc/src/mutex.c
  src/duckdb/third_party/jemalloc/src/nstime.c
  src/duckdb/third_party/jemalloc/src/pa.c
  src/duckdb/third_party/jemalloc/src/pa_extra.c
  src/duckdb/third_party/jemalloc/src/pac.c
  src/duckdb/third_party/jemalloc/src/pages.c
  src/duckdb/third_party/jemalloc/src/pai.c
  src/duckdb/third_party/jemalloc/src/peak_event.c
  src/duckdb/third_party/jemalloc/src/prof.c
  src/duckdb/third_party/jemalloc/src/prof_data.c
  src/duckdb/third_party/jemalloc/src/prof_log.c
  src/duckdb/third_party/jemalloc/src/prof_recent.c
  src/duckdb/third_party/jemalloc/src/prof_stats.c
  src/duckdb/third_party/jemalloc/src/prof_sys.c
  src/duckdb/third_party/jemalloc/src/psset.c
  src/duckdb/third_party/jemalloc/src/rtree.c
  src/duckdb/third_party/jemalloc/src/safety_check.c
  src/duckdb/third_party/jemalloc/src/san.c
  src/duckdb/third_party/jemalloc/src/san_bump.c
  src/duckdb/third_party/jemalloc/src/sc.c
  src/duckdb/third_party/jemalloc/src/sec.c
  src/duckdb/third_party/jemalloc/src/stats.c
  src/duckdb/third_party/jemalloc/src/sz.c
  src/duckdb/third_party/jemalloc/src/tcache.c
  src/duckdb/third_party/jemalloc/src/test_hooks.c
  src/duckdb/third_party/jemalloc/src/thread_event.c
  src/duckdb/third_party/jemalloc/src/ticker.c
  src/duckdb/third_party/jemalloc/src/tsd.c
  src/duckdb/third_party/jemalloc/src/util.c
  src/duckdb/third_party/jemalloc/src/witness.c
  src/duckdb/third_party/jemalloc/src/zone.c)


# a few OS-specific variables

set(OS_NAME "unknown")
set(OS_ARCH "amd64")

string(TOLOWER "${CMAKE_SYSTEM_PROCESSOR}" SYSTEM_PROCESSOR_LOWER)
string(REGEX MATCH "(arm64|aarch64)" IS_ARM "${SYSTEM_PROCESSOR_LOWER}")
if(IS_ARM)
  set(OS_ARCH "arm64")
elseif(FORCE_32_BIT)
  set(OS_ARCH "i386")
endif()

if(APPLE)
  set(OS_NAME "macos")
  if(OSX_BUILD_AMD64)
    set(OS_ARCH "amd64")
  endif()
  if(OS_ARCH STREQUAL "arm64")
    SET(CMAKE_OSX_ARCHITECTURES "arm64" CACHE STRING "Build architectures for Mac OS X" FORCE)
  else()
    SET(CMAKE_OSX_ARCHITECTURES "x86_64" CACHE STRING "Build architectures for Mac OS X" FORCE)
  endif()
endif()
if(WIN32)
  set(OS_NAME "windows")
endif()
if(UNIX AND NOT APPLE)
  set(OS_NAME "linux") # sorry BSD
  set(LINUX_MUSL FALSE)
  execute_process(
    COMMAND gcc -dumpmachine
    OUTPUT_VARIABLE TARGET_TRIPLE
    OUTPUT_STRIP_TRAILING_WHITESPACE
  )
  message (STATUS "Compiler target: ${TARGET_TRIPLE}")
  if(TARGET_TRIPLE MATCHES "-musl")
    set(LINUX_MUSL TRUE)
    message(STATUS "Using Linux musl libc")
  endif()
endif()

if(OVERRIDE_JDBC_OS_NAME)
  set(OS_NAME ${OVERRIDE_JDBC_OS_NAME})
endif()

if(OVERRIDE_JDBC_OS_ARCH)
  set(OS_ARCH ${OVERRIDE_JDBC_OS_ARCH})
endif()


# Java compilation

# The driver, the JNI bindings and the tests are compiled with JAVA_JNI (add_jar uses the JDK that CMake has detected).
# The jar of the driver is an intermediate one (java_jni/duckdb_jdbc_jni.jar), the FFM bindings are added to its copies
# when the jars are packed.

file(GLOB_RECURSE JAVA_JNI_SRC_FILES src/main/java/org/duckdb/*.java)
file(GLOB_RECURSE JAVA_TEST_FILES src/test/java/org/duckdb/*.java)
set(CMAKE_JAVA_COMPILE_FLAGS -encoding utf-8 -g -Xlint:all)
message(STATUS "Driver and JNI bindings are compiled with ${JAVAC_JNI} (JDK ${JAVA_JNI_VERSION})")

add_jar(duckdb_jdbc_jni ${JAVA_JNI_SRC_FILES} META-INF/services/java.sql.Driver
        META-INF/native-image/org.duckdb/duckdb_jdbc/reachability-metadata.json
        MANIFEST META-INF/MANIFEST.MF
        OUTPUT_DIR ${CMAKE_CURRENT_BINARY_DIR}/java_jni
        GENERATE_NATIVE_HEADERS duckdb-native)
get_target_property(JAVA_JNI_JAR duckdb_jdbc_jni JAR_FILE)
add_jar(duckdb_jdbc_tests ${JAVA_TEST_FILES} INCLUDE_JARS duckdb_jdbc_jni)

# Implementation of the bindings for the JDK of JAVA_FFM and later ones: the C API of the native library is called
# directly with the Foreign Function and Memory API, without JNI. The classes are compiled with JAVA_FFM and are packed
# into the multi-release jars as META-INF/versions/<version of JAVA_FFM>, older JDKs use JNI.

file(GLOB_RECURSE JAVA_FFM_SRC_FILES src/main/java22/org/duckdb/*.java)
message(STATUS "FFM bindings are compiled with ${JAVAC_FFM} (JDK ${JAVA_FFM_VERSION})")

add_custom_command(
  OUTPUT java_ffm/classes.stamp
  DEPENDS duckdb_jdbc_jni ${JAVA_JNI_JAR} ${JAVA_FFM_SRC_FILES}
  COMMAND ${CMAKE_COMMAND} -E remove_directory java_ffm/classes
  COMMAND ${CMAKE_COMMAND} -E make_directory java_ffm/classes
  COMMAND ${JAVAC_FFM} -encoding utf-8 -g -Xlint:-restricted,-try -cp ${JAVA_JNI_JAR} -d java_ffm/classes
          ${JAVA_FFM_SRC_FILES}
  COMMAND ${CMAKE_COMMAND} -E touch java_ffm/classes.stamp)
add_custom_target(duckdb_jdbc_ffm DEPENDS java_ffm/classes.stamp)


# main shared lib compilation

# Match ENABLE_JEMALLOC in duckdb/duckdb: 64-bit glibc Linux only. On macOS jemalloc's src/zone.c
# registers a malloc zone at dlopen time, aborting threads that free during the update.
if(MSVC OR ZOS OR APPLE OR LINUX_MUSL)
  set(JEMALLOC_ENABLED FALSE)
else()
  set(JEMALLOC_ENABLED TRUE)
endif()

if(MSVC OR ZOS)
  list(APPEND DUCKDB_INCLUDE_DIRS src/stubs)
  list(APPEND DUCKDB_SRC_FILES duckdb_java.def)
endif()

if(JEMALLOC_ENABLED)
  list(APPEND DUCKDB_SRC_FILES ${JEMALLOC_SRC_FILES})
endif()

add_library(duckdb_java SHARED
  src/jni/bindings_common.cpp
  src/jni/bindings_data_chunk.cpp
  src/jni/bindings_logical_type.cpp
  src/jni/bindings_result.cpp
  src/jni/bindings_scalar_function.cpp
  src/jni/bindings_table_function.cpp
  src/jni/bindings_table_function_bind.cpp
  src/jni/bindings_table_function_init.cpp
  src/jni/arrow_export.cpp
  src/jni/bindings_v2.cpp
  src/jni/bindings_validity.cpp
  src/jni/bindings_vector.cpp
  src/jni/bindings_value.cpp
  src/jni/capi_v2.cpp
  src/jni/duckdb_java.cpp
  src/jni/holders.cpp
  src/jni/refs.cpp
  src/jni/util.cpp
  ${DUCKDB_SRC_FILES})

target_include_directories(duckdb_java PRIVATE
  ${JAVA_INCLUDE_PATH}
  ${JAVA_INCLUDE_PATH2}
  ${DUCKDB_INCLUDE_DIRS})

if(JEMALLOC_ENABLED)
  target_include_directories(duckdb_java PRIVATE
    ${JEMALLOC_INCLUDE_DIRS})
endif()

target_link_libraries(duckdb_java PRIVATE
  duckdb-native
  ${CMAKE_DL_LIBS})

if(MSVC)
  target_link_libraries(duckdb_java PRIVATE
    ws2_32
    rstrtmgr
    bcrypt)
endif()

if(MSVC)
  target_compile_options(duckdb_java PRIVATE
    /bigobj
    /utf-8
    /Zc:__cplusplus)
else()
  target_compile_options(duckdb_java PRIVATE
    -fexceptions)
endif()

target_compile_definitions(duckdb_java PRIVATE
  ${DUCKDB_DEFINITIONS}
  -DDUCKDB_BUILD_LIBRARY
  -DDUCKDB_STATIC_BUILD
  -DDUCKDB_EXTENSION_AUTOLOAD_DEFAULT
  -DDUCKDB_EXTENSION_AUTOINSTALL_DEFAULT)

if(CMAKE_BUILD_TYPE STREQUAL "Debug")
  target_compile_definitions(duckdb_java PRIVATE
    -DD_ASSERT_IS_ENABLED)
endif()

if(JEMALLOC_ENABLED)
  target_compile_definitions(duckdb_java PRIVATE
    -DDUCKDB_ENABLE_JEMALLOC)
endif()

if(CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
  target_compile_options(duckdb_java PRIVATE
    -fvisibility=hidden
    -fvisibility-inlines-hidden)
  target_link_options(duckdb_java PRIVATE
    -Wl,-Bsymbolic
    -Wl,--version-script=${CMAKE_CURRENT_LIST_DIR}/duckdb_java.map)
elseif(CMAKE_CXX_COMPILER_ID STREQUAL "AppleClang")
  target_compile_options(duckdb_java PRIVATE
    -fvisibility=hidden
    -fvisibility-inlines-hidden)
  target_link_options(duckdb_java PRIVATE
    -Wl,-exported_symbols_list,${CMAKE_CURRENT_LIST_DIR}/duckdb_java.exp)
endif()

# GCC 14 on aarch64 miscompiles the loops that compare two vectors of 128-bit integers (hugeint_t: HUGEINT, UUID
# and DECIMAL with a width of 19+) when the loop vectorizer of -O3 is on: the results of such comparisons are wrong
# when they are kept as values. GCC 13 and GCC 15+ are not affected. Linux aarch64 release builds use GCC 14, see
# duckdb-java issue 1042. The loop vectorizer is switched off only for the files that have such loops.
set(DUCKDB_NO_LOOP_VECTORIZE_GCC14_ARM_FILES
  src/duckdb/src/common/vector_operations/comparison_operators.cpp)

foreach(NO_LOOP_VECTORIZE_FILE ${DUCKDB_NO_LOOP_VECTORIZE_GCC14_ARM_FILES})
  # Vendoring can move a file into a unity build file, the option is silently not applied then
  if(NOT NO_LOOP_VECTORIZE_FILE IN_LIST DUCKDB_SRC_FILES)
    message(FATAL_ERROR "${NO_LOOP_VECTORIZE_FILE} is not in the list of DuckDB sources, "
                        "update DUCKDB_NO_LOOP_VECTORIZE_GCC14_ARM_FILES")
  endif()
endforeach()

if(IS_ARM AND CMAKE_CXX_COMPILER_ID STREQUAL "GNU"
   AND NOT CMAKE_CXX_COMPILER_VERSION VERSION_LESS 14 AND CMAKE_CXX_COMPILER_VERSION VERSION_LESS 15)
  message(STATUS "GCC ${CMAKE_CXX_COMPILER_VERSION} on aarch64: the loop vectorizer is switched off for "
                 "${DUCKDB_NO_LOOP_VECTORIZE_GCC14_ARM_FILES}")
  set_source_files_properties(${DUCKDB_NO_LOOP_VECTORIZE_GCC14_ARM_FILES} PROPERTIES
    COMPILE_OPTIONS -fno-tree-loop-vectorize)
endif()

if(${ENABLE_ADDRESS_SANITIZER})
  message(STATUS "Address Sanitizer is enabled, run with LD_PRELOAD=\"/path/to/libasan.so.8 /path/to/libstdc++.so.6\"")
  target_compile_options(duckdb_java PRIVATE
    -fsanitize=address
    -g
    -fno-omit-frame-pointer)
  if(CMAKE_BUILD_TYPE STREQUAL "Release")
    target_compile_options(duckdb_java PRIVATE
      -O2)
  endif()
endif()

string(JOIN "_" LIB_SUFFIX ".so" ${OS_NAME} ${OS_ARCH})
set_target_properties(duckdb_java PROPERTIES SUFFIX ${LIB_SUFFIX})
set_target_properties(duckdb_java PROPERTIES PREFIX "lib")


# JAR packing

# duckdb_jdbc_nolib.jar: the driver without the native library
# duckdb_jdbc.jar: the driver with the native library
# Both are multi-release jars, the FFM bindings are added to them as the classes of the version of JAVA_FFM.

add_custom_command(
  OUTPUT dummy_jdbc_target
  DEPENDS duckdb_java duckdb_jdbc_jni duckdb_jdbc_tests duckdb_jdbc_ffm
  COMMAND ${CMAKE_COMMAND} -E copy
          ${JAVA_JNI_JAR}
          duckdb_jdbc_nolib.jar
  COMMAND ${JAR_FFM} uf duckdb_jdbc_nolib.jar --release ${JAVA_FFM_VERSION} -C java_ffm/classes .
  COMMAND ${CMAKE_COMMAND} -E copy
          duckdb_jdbc_nolib.jar
          duckdb_jdbc.jar
  COMMAND ${JAR_JNI} uf duckdb_jdbc.jar -C
          $<TARGET_FILE_DIR:duckdb_java> $<TARGET_FILE_NAME:duckdb_java>)

add_custom_target(jdbc ALL DEPENDS dummy_jdbc_target)

# test resources

configure_file(
  src/test/external/spark-session-init.sql
  spark-session-init.sql)
configure_file(
  src/test/external/spark-test.sql
  spark-test.sql)
