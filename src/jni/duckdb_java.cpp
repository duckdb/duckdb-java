#include "arrow.hpp"
#include "config.hpp"
#include "duckdb.hpp"
#include "duckdb/catalog/catalog_search_path.hpp"
#include "duckdb/common/operator/cast_operators.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/vector/array_vector.hpp"
#include "duckdb/common/vector/list_vector.hpp"
#include "duckdb/common/vector/struct_vector.hpp"
#include "duckdb/function/scalar/variant_utils.hpp"
#include "duckdb/function/table/arrow.hpp"
#include "duckdb/main/appender.hpp"
#include "duckdb/main/capi_v2/capi_v2_internal.hpp"
#include "duckdb/main/capi_v2/capi_v2_result_internal.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/main/db_instance_cache.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/expression/star_expression.hpp"
#include "duckdb/parser/parsed_data/create_type_info.hpp"
#include "duckdb/parser/parsed_data/create_view_info.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/statement/create_statement.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/tableref/table_function_ref.hpp"
#include "functions.hpp"
#include "holders.hpp"
#include "refs.hpp"
#include "types.hpp"
#include "util.hpp"

#include <cstdint>
#include <limits>
#include <memory>

using namespace duckdb;
using namespace std;

static jint JNI_VERSION = JNI_VERSION_1_6;

void ThrowJNI(JNIEnv *env, const char *message) {
	D_ASSERT(J_SQLException);
	env->ThrowNew(J_SQLException, message);
}

JNIEXPORT jint JNICALL JNI_OnLoad(JavaVM *vm, void *reserved) {
	JNIEnv *env;
	if (vm->GetEnv(reinterpret_cast<void **>(&env), JNI_VERSION) != JNI_OK) {
		return JNI_ERR;
	}

	try {
		create_refs(env);
	} catch (const std::exception &e) {
		if (!env->ExceptionCheck()) {
			auto re_class = env->FindClass("java/lang/RuntimeException");
			if (nullptr != re_class) {
				env->ThrowNew(re_class, e.what());
			}
		}
		return JNI_ERR;
	}

	return JNI_VERSION;
}

JNIEXPORT void JNICALL JNI_OnUnload(JavaVM *vm, void *reserved) {
	JNIEnv *env;
	if (vm->GetEnv(reinterpret_cast<void **>(&env), JNI_VERSION) != JNI_OK) {
		return;
	}
	delete_global_refs(env);
}

//! The database instance cache, used so that multiple connections to the same file point to the same database object
duckdb::DBInstanceCache instance_cache;

jobject _duckdb_jdbc_startup(JNIEnv *env, jclass, jbyteArray database_j, jboolean read_only, jobject props,
                             jboolean cache_instance) {
	auto database = jbyteArray_to_string(env, database_j);
	std::vector<AllowedPathsOption> allowed_paths_options;
	std::unique_ptr<DBConfig> config = create_db_config(env, read_only, props, allowed_paths_options);
	bool should_cache = cache_instance && database != ":memory:" && !database.empty();
	// runs only when a new instance is created, before it is published in the instance cache
	auto on_create = [&allowed_paths_options](duckdb::DuckDB &db) {
		apply_allowed_paths_options(*db.instance, allowed_paths_options);
	};
	auto shared_db = instance_cache.GetOrCreateInstance(database, *config, should_cache, on_create);
	auto conn_ref = new ConnectionHolder(shared_db);

	return env->NewDirectByteBuffer(conn_ref, 0);
}

jobject _duckdb_jdbc_connect(JNIEnv *env, jclass, jobject conn_ref_buf) {
	auto conn_ref = get_connection_ref(env, conn_ref_buf);
	auto config = ClientConfig::GetConfig(*conn_ref->connection->context);
	auto conn = new ConnectionHolder(conn_ref->db);
	ClientConfig::GetConfig(*conn->connection->context) = config;
	return env->NewDirectByteBuffer(conn, 0);
}

jobject _duckdb_jdbc_create_db_ref(JNIEnv *env, jclass, jobject conn_ref_buf) {
	auto conn_ref = get_connection_ref(env, conn_ref_buf);
	auto db_ref = conn_ref->create_db_ref();
	return env->NewDirectByteBuffer(db_ref, 0);
}

jlong _duckdb_jdbc_db_address(JNIEnv *env, jclass, jobject conn_ref_buf) {
	auto conn_ref = get_connection_ref(env, conn_ref_buf);
	// the instance cache returns a new DuckDB handle for every cache hit, the DatabaseInstance is the shared object
	return (jlong)conn_ref->db->instance.get();
}

void _duckdb_jdbc_destroy_db_ref(JNIEnv *env, jclass, jobject db_ref_buf) {
	if (nullptr == db_ref_buf) {
		return;
	}
	auto db_ref = (DBHolder *)env->GetDirectBufferAddress(db_ref_buf);
	if (db_ref) {
		delete db_ref;
	}
}

jstring _duckdb_jdbc_get_schema(JNIEnv *env, jclass, jobject conn_ref_buf) {
	auto conn_ref = get_connection(env, conn_ref_buf);
	if (!conn_ref) {
		return nullptr;
	}

	auto entry = ClientData::Get(*conn_ref->context).catalog_search_path->GetDefault();

	return env->NewStringUTF(entry.GetSchema().c_str());
}

static void set_catalog_search_path(JNIEnv *env, jobject conn_ref_buf, CatalogSearchEntry search_entry) {
	auto conn_ref = get_connection(env, conn_ref_buf);
	if (!conn_ref) {
		return;
	}

	conn_ref->context->RunFunctionInTransaction([&]() {
		ClientData::Get(*conn_ref->context).catalog_search_path->Set(search_entry, CatalogSetPathType::SET_SCHEMA);
	});
}

void _duckdb_jdbc_set_schema(JNIEnv *env, jclass, jobject conn_ref_buf, jstring schema) {
	set_catalog_search_path(
	    env, conn_ref_buf, CatalogSearchEntry(Identifier(INVALID_CATALOG), Identifier(jstring_to_string(env, schema))));
}

void _duckdb_jdbc_set_catalog(JNIEnv *env, jclass, jobject conn_ref_buf, jstring catalog) {
	set_catalog_search_path(
	    env, conn_ref_buf, CatalogSearchEntry(Identifier(jstring_to_string(env, catalog)), Identifier(DEFAULT_SCHEMA)));
}

jstring _duckdb_jdbc_get_catalog(JNIEnv *env, jclass, jobject conn_ref_buf) {
	auto conn_ref = get_connection(env, conn_ref_buf);
	if (!conn_ref) {
		return nullptr;
	}

	auto entry = ClientData::Get(*conn_ref->context).catalog_search_path->GetDefault();
	if (entry.GetCatalog() == INVALID_CATALOG) {
		entry.SetCatalog(DatabaseManager::GetDefaultDatabase(*conn_ref->context));
	}

	return env->NewStringUTF(entry.GetCatalog().c_str());
}

void _duckdb_jdbc_set_auto_commit(JNIEnv *env, jclass, jobject conn_ref_buf, jboolean auto_commit) {
	auto conn_ref = get_connection(env, conn_ref_buf);
	if (!conn_ref) {
		return;
	}
	conn_ref->context->RunFunctionInTransaction([&]() { conn_ref->SetAutoCommit(auto_commit); });
}

jboolean _duckdb_jdbc_get_auto_commit(JNIEnv *env, jclass, jobject conn_ref_buf) {
	auto conn_ref = get_connection(env, conn_ref_buf);
	if (!conn_ref) {
		return false;
	}
	return conn_ref->IsAutoCommit();
}

void _duckdb_jdbc_interrupt(JNIEnv *env, jclass, jobject conn_ref_buf) {
	auto conn_ref = get_connection(env, conn_ref_buf);
	if (!conn_ref) {
		return;
	}
	conn_ref->Interrupt();
}

jobject _duckdb_jdbc_query_progress(JNIEnv *env, jclass, jobject conn_ref_buf) {
	auto conn_ref = get_connection(env, conn_ref_buf);
	if (!conn_ref) {
		return nullptr;
	}
	auto conn_holder = get_connection_ref(env, conn_ref_buf);
	auto conn = duckdb::capiv2::Convert(conn_holder->connection.get());
	double percentage = -1;
	uint64_t rows_processed = 0;
	uint64_t total_rows_to_process = 0;
	v2_error err;
	if (duckdb_v2_connection_progress_get(conn, &percentage, &rows_processed, &total_rows_to_process, err.out()) !=
	    DUCKDB_V2_ERROR_NONE) {
		throw InvalidInputException(err.message());
	}
	return env->NewObject(J_QueryProgress, J_QueryProgress_init, static_cast<jdouble>(percentage),
	                      uint64_to_jlong(rows_processed), uint64_to_jlong(total_rows_to_process));
}

void _duckdb_jdbc_disconnect(JNIEnv *env, jclass, jobject conn_ref_buf) {
	if (nullptr == conn_ref_buf) {
		return;
	}
	auto conn_ref = (ConnectionHolder *)env->GetDirectBufferAddress(conn_ref_buf);
	if (conn_ref) {
		delete conn_ref;
	}
}

#include "utf8proc_wrapper.hpp"

jobject _duckdb_jdbc_prepare(JNIEnv *env, jclass, jobject conn_ref_buf, jbyteArray query_j) {
	auto conn_ref = get_connection(env, conn_ref_buf);
	if (!conn_ref) {
		return nullptr;
	}

	auto query = jbyteArray_to_string(env, query_j);

	auto statements = conn_ref->ExtractStatements(query.c_str());
	if (statements.empty()) {
		throw InvalidInputException("No statements to execute.");
	}

	// preparing must not have side effects, so multiple statements are rejected instead of
	// executing all statements besides the last one
	if (statements.size() > 1) {
		throw InvalidInputException("Cannot prepare multiple statements at once, statements count: " +
		                            std::to_string(statements.size()));
	}

	auto stmt_ref = make_uniq<StatementHolder>();
	stmt_ref->stmt = conn_ref->Prepare(std::move(statements.back()));
	if (stmt_ref->stmt->HasError()) {
		string error_msg = string(stmt_ref->stmt->GetError());
		stmt_ref->stmt = nullptr;
		ThrowJNI(env, error_msg.c_str());
		return nullptr;
	}
	return env->NewDirectByteBuffer(stmt_ref.release(), 0);
}

jobject _duckdb_jdbc_pending_query(JNIEnv *env, jclass, jobject conn_ref_buf, jbyteArray query_j) {
	auto conn_ref = get_connection(env, conn_ref_buf);
	if (!conn_ref) {
		return nullptr;
	}

	auto query = jbyteArray_to_string(env, query_j);

	auto statements = conn_ref->ExtractStatements(query.c_str());
	if (statements.empty()) {
		throw InvalidInputException("No statements to execute.");
	}

	// if there are multiple statements, we directly execute the statements besides the last one
	// we only return the result of the last statement to the user, unless one of the previous statements fails
	for (idx_t i = 0; i + 1 < statements.size(); i++) {
		auto res = conn_ref->Query(std::move(statements[i]));
		if (res->HasError()) {
			res->ThrowError();
		}
	}

	Value result;
	bool stream_results =
	    conn_ref->context->TryGetCurrentSetting("jdbc_stream_results", result) ? result.GetValue<bool>() : false;

	auto pending_ref = make_uniq<PendingHolder>();
	pending_ref->pending = conn_ref->Submit(std::move(statements.back()));
	pending_ref->streaming = stream_results;

	return env->NewDirectByteBuffer(pending_ref.release(), 0);
}

template <typename T>
static void throw_execution_java_error(JNIEnv *env, T *res) {
	std::string error_msg = std::string(res->GetError());
	duckdb::ExceptionType error_type = res->GetErrorType();
	jclass exc_type = duckdb::ExceptionType::INTERRUPT == error_type ? J_SQLTimeoutException : J_SQLException;
	env->ThrowNew(exc_type, error_msg.c_str());
}

static duckdb::unique_ptr<QueryResult> execute_prepared_statement(JNIEnv *env, jobject stmt_ref_buf,
                                                                  jobjectArray params, bool stream_results) {
	auto stmt_ref = reinterpret_cast<StatementHolder *>(env->GetDirectBufferAddress(stmt_ref_buf));
	if (!stmt_ref || !stmt_ref->stmt) {
		throw InvalidInputException("Invalid statement");
	}

	duckdb::vector<Value> duckdb_params;

	idx_t param_len = env->GetArrayLength(params);

	if (param_len != stmt_ref->stmt->GetParameterCount()) {
		throw InvalidInputException("Parameter count mismatch");
	}

	auto context = stmt_ref->stmt->TryGetContext();
	if (!context) {
		throw InvalidInputException("Attempting to execute a prepared statement after its connection was closed!");
	}

	if (param_len > 0) {
		for (idx_t i = 0; i < param_len; i++) {
			auto param = env->GetObjectArrayElement(params, i);
			duckdb::Value val = to_duckdb_value(env, param, *context);
			env->DeleteLocalRef(param);
			duckdb_params.push_back(std::move(val));
		}
	}

	duckdb::unique_ptr<QueryResult> res;
	if (stream_results) {
		res = stmt_ref->stmt->Submit(duckdb_params);
	} else {
		res = stmt_ref->stmt->Execute(duckdb_params);
	}

	if (res->HasError()) {
		throw_execution_java_error(env, res.get());
		return nullptr;
	}

	return res;
}

duckdb::unique_ptr<QueryResultStream<>> complete_query_streaming(JNIEnv *env, duckdb::unique_ptr<QueryResult> pending) {
	auto stream = make_uniq<QueryResultStream<>>(std::move(pending));
	while (!duckdb::IsObservable(stream->ExecuteTask())) {
	}
	if (stream->HasError()) {
		throw_execution_java_error(env, stream.get());
		return nullptr;
	}
	return stream;
}

duckdb::unique_ptr<QueryResult> complete_query_materialized(JNIEnv *env, duckdb::unique_ptr<QueryResult> pending) {
	pending->Complete();
	if (pending->HasError()) {
		throw_execution_java_error(env, pending.get());
		return nullptr;
	}
	return pending;
}

jobject _duckdb_jdbc_execute(JNIEnv *env, jclass, jobject stmt_ref_buf, jobjectArray params) {
	auto stmt_ref = reinterpret_cast<StatementHolder *>(env->GetDirectBufferAddress(stmt_ref_buf));
	if (!stmt_ref || !stmt_ref->stmt) {
		throw InvalidInputException("Invalid statement");
	}
	auto context = stmt_ref->stmt->TryGetContext();
	if (!context) {
		throw InvalidInputException("Attempting to execute a prepared statement after its connection was closed!");
	}
	Value result;
	bool stream_results_user =
	    context->TryGetCurrentSetting("jdbc_stream_results", result) ? result.GetValue<bool>() : false;

	auto pending = execute_prepared_statement(env, stmt_ref_buf, params, stream_results_user);
	if (pending == nullptr) {
		return nullptr;
	}

	bool stream_results_stmt = StreamsByDefault(stmt_ref->stmt->GetStatementType(), *pending);
	bool stream_results = stream_results_user && stream_results_stmt;

	auto res_ref = make_uniq<ResultHolder>();

	if (stream_results) {
		auto stream = complete_query_streaming(env, std::move(pending));
		if (!stream) {
			return nullptr;
		}
		res_ref->stream = std::move(stream);
	} else {
		auto res = complete_query_materialized(env, std::move(pending));
		if (!res) {
			return nullptr;
		}
		res_ref->res = std::move(res);
	}

	return env->NewDirectByteBuffer(res_ref.release(), 0);
}

jobject _duckdb_jdbc_execute_capi(JNIEnv *env, jclass, jobject stmt_ref_buf, jobjectArray params) {
	auto stmt_ref = reinterpret_cast<StatementHolder *>(env->GetDirectBufferAddress(stmt_ref_buf));
	if (!stmt_ref || !stmt_ref->stmt) {
		throw InvalidInputException("Invalid statement");
	}

	auto pending = execute_prepared_statement(env, stmt_ref_buf, params, true);
	if (!pending) {
		return nullptr;
	}

	bool stream_results = StreamsByDefault(stmt_ref->stmt->GetStatementType(), *pending);

	// The completed result is adopted into the result state machine of the C API v2 (in the same state
	// it gets into when it is ready to be consumed) and is read through the C API v2. There is no way to
	// construct a C API v2 result from an engine result using C API v2.
	auto wrapper = make_uniq<duckdb::capiv2::ResultWrapperV2>();
	wrapper->context = stmt_ref->stmt->TryGetContext();
	wrapper->statement_type = stmt_ref->stmt->GetStatementType();
	if (stream_results) {
		auto stream = complete_query_streaming(env, std::move(pending));
		if (!stream) {
			return nullptr;
		}
		wrapper->types = stream->GetTypes();
		wrapper->names = stream->GetNames();
		wrapper->properties = stream->GetStatementProperties();
		wrapper->stream = std::move(stream);
		wrapper->stream_when_ready = true;
	} else {
		auto res = complete_query_materialized(env, std::move(pending));
		if (!res) {
			return nullptr;
		}
		wrapper->types = res->GetTypes();
		wrapper->names = res->GetNames();
		wrapper->properties = res->GetStatementProperties();
		wrapper->handle = std::move(res);
		wrapper->stream_when_ready = false;
	}
	wrapper->metadata_available = true;
	wrapper->state = duckdb::capiv2::ResultWrapperV2::State::STREAMING;

	auto out = make_uniq<ChunkedResultHolder>(duckdb::capiv2::Convert(wrapper.release()));

	return env->NewDirectByteBuffer(out.release(), 0);
}

jobject _duckdb_jdbc_execute_pending(JNIEnv *env, jclass, jobject pending_ref_buf) {
	auto pending_ref = reinterpret_cast<PendingHolder *>(env->GetDirectBufferAddress(pending_ref_buf));
	if (!pending_ref || !pending_ref->pending) {
		throw InvalidInputException("Invalid pending query");
	}

	if (pending_ref->pending->HasError()) {
		throw_execution_java_error(env, pending_ref->pending.get());
		pending_ref->pending = nullptr;
		return nullptr;
	}

	// the pending result was submitted from the SQL statement as written, so its type is the written type
	bool stream_results = StreamsByDefault(pending_ref->pending->GetStatementType(), *pending_ref->pending);
	auto res_ref = make_uniq<ResultHolder>();

	if (pending_ref->streaming && stream_results) {
		auto stream = complete_query_streaming(env, std::move(pending_ref->pending));
		if (!stream) {
			return nullptr;
		}
		res_ref->stream = std::move(stream);
	} else {
		auto res = complete_query_materialized(env, std::move(pending_ref->pending));
		if (!res) {
			return nullptr;
		}
		res_ref->res = std::move(res);
	}

	return env->NewDirectByteBuffer(res_ref.release(), 0);
}

void _duckdb_jdbc_release(JNIEnv *env, jclass, jobject stmt_ref_buf) {
	if (nullptr == stmt_ref_buf) {
		return;
	}
	auto stmt_ref = reinterpret_cast<StatementHolder *>(env->GetDirectBufferAddress(stmt_ref_buf));
	if (stmt_ref) {
		delete stmt_ref;
	}
}

void _duckdb_jdbc_release_pending(JNIEnv *env, jclass, jobject pending_ref_buf) {
	if (nullptr == pending_ref_buf) {
		return;
	}
	auto pending_ref = reinterpret_cast<PendingHolder *>(env->GetDirectBufferAddress(pending_ref_buf));
	if (pending_ref) {
		delete pending_ref;
	}
}

void _duckdb_jdbc_free_result(JNIEnv *env, jclass, jobject res_ref_buf) {
	if (nullptr == res_ref_buf) {
		return;
	}
	auto res_ref = reinterpret_cast<ResultHolder *>(env->GetDirectBufferAddress(res_ref_buf));
	if (res_ref) {
		delete res_ref;
	}
}

static jobject build_meta(JNIEnv *env, size_t column_count, size_t n_param, const duckdb::vector<Identifier> &names,
                          const duckdb::vector<LogicalType> &types, StatementProperties properties,
                          const duckdb::vector<LogicalType> &param_types) {
	auto name_array = env->NewObjectArray(column_count, J_String, nullptr);
	auto type_array = env->NewObjectArray(column_count, J_String, nullptr);
	auto type_detail_array = env->NewObjectArray(column_count, J_String, nullptr);

	for (idx_t col_idx = 0; col_idx < column_count; col_idx++) {
		std::string col_name;
		if (types[col_idx].id() == LogicalTypeId::ENUM) {
			col_name = "ENUM";
		} else {
			col_name = types[col_idx].ToString();
		}

		const std::string &sname = names[col_idx].GetIdentifierName();
		jstring jname = decode_charbuffer_to_jstring(env, sname.c_str(), sname.length());
		env->SetObjectArrayElement(name_array, col_idx, jname);
		env->DeleteLocalRef(jname);
		jstring jcolname = env->NewStringUTF(col_name.c_str());
		env->SetObjectArrayElement(type_array, col_idx, jcolname);
		env->DeleteLocalRef(jcolname);
		jstring jtype = env->NewStringUTF(type_to_jduckdb_type(types[col_idx]).c_str());
		env->SetObjectArrayElement(type_detail_array, col_idx, jtype);
		env->DeleteLocalRef(jtype);
	}

	jobjectArray param_type_array = env->NewObjectArray(n_param, J_String, nullptr);
	jobjectArray param_type_detail_array = env->NewObjectArray(n_param, J_String, nullptr);

	for (idx_t param_idx = 0; param_idx < n_param; param_idx++) {
		std::string param_name;
		if (param_types[param_idx].id() == LogicalTypeId::ENUM) {
			param_name = "ENUM";
		} else {
			param_name = param_types[param_idx].ToString();
		}

		jstring jname = env->NewStringUTF(param_name.c_str());
		env->SetObjectArrayElement(param_type_array, param_idx, jname);
		env->DeleteLocalRef(jname);
		jstring jdetail = env->NewStringUTF(type_to_jduckdb_type(param_types[param_idx]).c_str());
		env->SetObjectArrayElement(param_type_detail_array, param_idx, jdetail);
		env->DeleteLocalRef(jdetail);
	}

	jstring return_type = env->NewStringUTF(StatementReturnTypeToString(properties.return_type).c_str());

	jobject res = env->NewObject(J_DuckResultSetMeta, J_DuckResultSetMeta_init, n_param, column_count, name_array,
	                             type_array, type_detail_array, return_type, param_type_array, param_type_detail_array);
	env->DeleteLocalRef(return_type);
	env->DeleteLocalRef(param_type_detail_array);
	env->DeleteLocalRef(param_type_array);
	env->DeleteLocalRef(type_detail_array);
	env->DeleteLocalRef(type_array);
	env->DeleteLocalRef(name_array);
	return res;
}

jobject _duckdb_jdbc_query_result_meta(JNIEnv *env, jclass, jobject res_ref_buf) {
	auto res_ref = (ResultHolder *)env->GetDirectBufferAddress(res_ref_buf);
	if (!res_ref || (!res_ref->res && !res_ref->stream) || (res_ref->res && res_ref->res->HasError()) ||
	    (res_ref->stream && res_ref->stream->HasError())) {
		throw InvalidInputException("Invalid result set");
	}
	auto n_param = 0; // no params now
	duckdb::vector<LogicalType> param_types(n_param);

	if (res_ref->res) {
		auto &res = res_ref->res;
		return build_meta(env, res->ColumnCount(), n_param, res->GetNames(), res->GetTypes(),
		                  res->GetStatementProperties(), param_types);
	} else if (res_ref->stream) {
		auto &res = res_ref->stream;
		return build_meta(env, res->ColumnCount(), n_param, res->GetNames(), res->GetTypes(),
		                  res->GetStatementProperties(), param_types);
	} else {
		throw InvalidInputException("Invalid result set");
	}
}

jobject _duckdb_jdbc_prepared_statement_meta(JNIEnv *env, jclass, jobject stmt_ref_buf) {

	auto stmt_ref = reinterpret_cast<StatementHolder *>(env->GetDirectBufferAddress(stmt_ref_buf));
	if (!stmt_ref || !stmt_ref->stmt || stmt_ref->stmt->HasError()) {
		throw InvalidInputException("Invalid statement");
	}

	auto &stmt = stmt_ref->stmt;
	auto n_param = stmt->GetParameterCount();
	duckdb::vector<LogicalType> param_types(n_param);
	if (n_param > 0) {
		for (auto &it : stmt->GetNamedParameterMap()) {
			LogicalType type;
			if (stmt->TryGetParameterType(it.first, type)) {
				param_types[it.second - 1] = type;
			}
		}
	}

	return build_meta(env, stmt->ColumnCount(), n_param, stmt->GetNames(), stmt->GetTypes(),
	                  stmt->GetStatementProperties(), param_types);
}

jobject ProcessVector(JNIEnv *env, Connection *conn_ref, Vector &vec, idx_t row_count);

jobjectArray _duckdb_jdbc_fetch(JNIEnv *env, jclass, jobject res_ref_buf, jobject conn_ref_buf) {
	auto res_ref = reinterpret_cast<ResultHolder *>(env->GetDirectBufferAddress(res_ref_buf));
	if (!res_ref || (!res_ref->res && !res_ref->stream) || (res_ref->res && res_ref->res->HasError()) ||
	    (res_ref->stream && res_ref->stream->HasError())) {
		throw InvalidInputException("Invalid result set");
	}

	auto conn_ref = get_connection(env, conn_ref_buf);
	if (conn_ref == nullptr) {
		return nullptr;
	}

	if (res_ref->res) {
		res_ref->chunk = res_ref->res->Fetch();
		if (res_ref->res->HasError()) {
			throw_execution_java_error(env, res_ref->res.get());
			return nullptr;
		}
	} else if (res_ref->stream) {
		res_ref->chunk = res_ref->stream->Fetch();
		if (res_ref->stream->HasError()) {
			throw_execution_java_error(env, res_ref->stream.get());
			return nullptr;
		}
	} else {
		throw InvalidInputException("Invalid result set");
	}

	if (!res_ref->chunk) {
		res_ref->chunk = make_uniq<DataChunk>();
	}
	auto row_count = res_ref->chunk->size();
	jobjectArray vec_array =
	    reinterpret_cast<jobjectArray>(env->NewObjectArray(res_ref->chunk->ColumnCount(), J_DuckVector, nullptr));

	for (idx_t col_idx = 0; col_idx < res_ref->chunk->ColumnCount(); col_idx++) {
		auto &vec = res_ref->chunk->data[col_idx];

		jobject jvec = ProcessVector(env, conn_ref, vec, row_count);

		env->SetObjectArrayElement(vec_array, col_idx, jvec);
		env->DeleteLocalRef(jvec);
	}

	return vec_array;
}

jobjectArray _duckdb_jdbc_cast_result_to_strings(JNIEnv *env, jclass, jobject res_ref_buf, jobject conn_ref_buf,
                                                 jlong col_idx) {
	auto res_ref = reinterpret_cast<ResultHolder *>(env->GetDirectBufferAddress(res_ref_buf));
	if (!res_ref || (!res_ref->res && !res_ref->stream) || (res_ref->res && res_ref->res->HasError()) ||
	    (res_ref->stream && res_ref->stream->HasError())) {
		throw InvalidInputException("Invalid result set");
	}

	if (!res_ref->chunk) {
		return nullptr;
	}

	auto conn_ref = get_connection(env, conn_ref_buf);
	if (conn_ref == nullptr) {
		return nullptr;
	}

	auto row_count = res_ref->chunk->size();
	auto &complex_vec = res_ref->chunk->data[col_idx];
	Vector vec(LogicalType::VARCHAR);
	VectorOperations::Cast(*conn_ref->context, complex_vec, vec, row_count);

	jobjectArray string_data = env->NewObjectArray(row_count, J_String, nullptr);
	for (idx_t row_idx = 0; row_idx < row_count; row_idx++) {
		if (FlatVector::IsNull(vec, row_idx)) {
			continue;
		}
		const string_t *vec_data = FlatVector::GetData<string_t>(vec);
		auto d_str = vec_data[row_idx];
		auto j_str = decode_charbuffer_to_jstring(env, d_str.GetData(), d_str.GetSize());
		env->SetObjectArrayElement(string_data, row_idx, j_str);
	}

	return string_data;
}

template <typename T>
static jobject make_vec_data_buf(JNIEnv *env, Vector &vec, idx_t row_count) {
	T *vec_data = FlatVector::GetDataMutable<T>(vec);
	idx_t len = row_count * sizeof(T);
	return make_data_buf(env, vec_data, len);
}

static jobjectArray make_vec_byte_arrays(JNIEnv *env, Vector &vec, idx_t row_count) {
	jobjectArray varlen_data = env->NewObjectArray(row_count, J_ByteArray, nullptr);
	check_java_exception_and_rethrow(env);
	const string_t *vec_data = FlatVector::GetData<string_t>(vec);

	for (idx_t row_idx = 0; row_idx < row_count; row_idx++) {
		if (FlatVector::IsNull(vec, row_idx)) {
			continue;
		}

		const string_t d_str = vec_data[row_idx];
		auto size = static_cast<jsize>(d_str.GetSize());

		// the allocation can fail with an OutOfMemoryError
		auto j_arr = env->NewByteArray(size);
		check_java_exception_and_rethrow(env);
		// a single copy, the elements of the new array are not pinned or copied out first
		env->SetByteArrayRegion(j_arr, 0, size, reinterpret_cast<const jbyte *>(d_str.GetData()));

		env->SetObjectArrayElement(varlen_data, row_idx, j_arr);
		env->DeleteLocalRef(j_arr);
	}
	return varlen_data;
}

/*
 * The unscaled values of a DECIMAL that is wider than 38 digits are stored as BIGNUM blobs, they are passed
 * to Java as the big-endian two's-complement bytes of a java.math.BigInteger.
 */
static jobjectArray make_vec_bignum_arrays(JNIEnv *env, Vector &vec, idx_t row_count) {
	jobjectArray varlen_data = env->NewObjectArray(row_count, J_ByteArray, nullptr);
	check_java_exception_and_rethrow(env);
	const string_t *vec_data = FlatVector::GetData<string_t>(vec);

	std::vector<uint8_t> unscaled;
	for (idx_t row_idx = 0; row_idx < row_count; row_idx++) {
		if (FlatVector::IsNull(vec, row_idx)) {
			continue;
		}

		const string_t d_str = vec_data[row_idx];
		v2_error err;
		if (!bignum_storage_to_java(d_str.GetData(), d_str.GetSize(), unscaled, err)) {
			throw InvalidInputException(err.message());
		}
		auto size = static_cast<jsize>(unscaled.size());

		auto j_arr = env->NewByteArray(size);
		check_java_exception_and_rethrow(env);
		env->SetByteArrayRegion(j_arr, 0, size, reinterpret_cast<const jbyte *>(unscaled.data()));

		env->SetObjectArrayElement(varlen_data, row_idx, j_arr);
		env->DeleteLocalRef(j_arr);
	}
	return varlen_data;
}

jobject ProcessVector(JNIEnv *env, Connection *conn_ref, Vector &vec, idx_t row_count) {
	if (vec.GetVectorType() != VectorType::FLAT_VECTOR) {
		vec.Flatten();
	}
	jstring type_str = env->NewStringUTF(type_to_jduckdb_type(vec.GetType()).c_str());
	// construct nullmask
	jbooleanArray null_array = env->NewBooleanArray(row_count);
	jboolean *null_unique_array = env->GetBooleanArrayElements(null_array, nullptr);
	for (idx_t row_idx = 0; row_idx < row_count; row_idx++) {
		null_unique_array[row_idx] = FlatVector::IsNull(vec, row_idx);
	}
	env->ReleaseBooleanArrayElements(null_array, null_unique_array, 0);

	jobject jvec = env->NewObject(J_DuckVector, J_DuckVector_init, type_str, static_cast<int>(row_count), null_array);

	jobject constlen_data = nullptr;
	jobjectArray varlen_data = nullptr;
	Vector *string_vec = &vec;
	duckdb::unique_ptr<Vector> cast_vec;

	switch (vec.GetType().id()) {
	case LogicalTypeId::BOOLEAN:
		constlen_data = make_vec_data_buf<bool>(env, vec, row_count);
		break;
	case LogicalTypeId::TINYINT:
		constlen_data = make_vec_data_buf<int8_t>(env, vec, row_count);
		break;
	case LogicalTypeId::SMALLINT:
		constlen_data = make_vec_data_buf<int16_t>(env, vec, row_count);
		break;
	case LogicalTypeId::INTEGER:
		constlen_data = make_vec_data_buf<int32_t>(env, vec, row_count);
		break;
	case LogicalTypeId::BIGINT:
		constlen_data = make_vec_data_buf<int64_t>(env, vec, row_count);
		break;
	case LogicalTypeId::UTINYINT:
		constlen_data = make_vec_data_buf<uint8_t>(env, vec, row_count);
		break;
	case LogicalTypeId::USMALLINT:
		constlen_data = make_vec_data_buf<uint16_t>(env, vec, row_count);
		break;
	case LogicalTypeId::UINTEGER:
		constlen_data = make_vec_data_buf<uint32_t>(env, vec, row_count);
		break;
	case LogicalTypeId::UBIGINT:
		constlen_data = make_vec_data_buf<uint64_t>(env, vec, row_count);
		break;
	case LogicalTypeId::HUGEINT:
		constlen_data = make_vec_data_buf<hugeint_t>(env, vec, row_count);
		break;
	case LogicalTypeId::UHUGEINT:
		constlen_data = make_vec_data_buf<uhugeint_t>(env, vec, row_count);
		break;
	case LogicalTypeId::FLOAT:
		constlen_data = make_vec_data_buf<float>(env, vec, row_count);
		break;
	case LogicalTypeId::DECIMAL: {
		auto physical_type = vec.GetType().InternalType();

		switch (physical_type) {
		case PhysicalType::INT16:
			constlen_data = make_vec_data_buf<int16_t>(env, vec, row_count);
			break;
		case PhysicalType::INT32:
			constlen_data = make_vec_data_buf<int32_t>(env, vec, row_count);
			break;
		case PhysicalType::INT64:
			constlen_data = make_vec_data_buf<int64_t>(env, vec, row_count);
			break;
		case PhysicalType::INT128:
			constlen_data = make_vec_data_buf<hugeint_t>(env, vec, row_count);
			break;
		case PhysicalType::VARCHAR:
			// wider than 38 digits, the unscaled values are stored as BIGNUM blobs
			varlen_data = make_vec_bignum_arrays(env, vec, row_count);
			break;
		default:
			throw InternalException("Unimplemented physical type for decimal");
		}
		break;
	}
	case LogicalTypeId::DOUBLE:
		constlen_data = make_vec_data_buf<double>(env, vec, row_count);
		break;
	case LogicalTypeId::DATE:
		constlen_data = make_vec_data_buf<date_t>(env, vec, row_count);
		break;
	case LogicalTypeId::TIME:
		constlen_data = make_vec_data_buf<dtime_t>(env, vec, row_count);
		break;
	case LogicalTypeId::TIME_NS:
		constlen_data = make_vec_data_buf<dtime_ns_t>(env, vec, row_count);
		break;
	case LogicalTypeId::TIME_TZ:
		constlen_data = make_vec_data_buf<dtime_tz_t>(env, vec, row_count);
		break;
	case LogicalTypeId::TIMESTAMP_SEC:
	case LogicalTypeId::TIMESTAMP_MS:
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_NS:
	case LogicalTypeId::TIMESTAMP_TZ:
		constlen_data = make_vec_data_buf<timestamp_t>(env, vec, row_count);
		break;
	case LogicalTypeId::ENUM:
		varlen_data = env->NewObjectArray(row_count, J_String, nullptr);
		for (idx_t row_idx = 0; row_idx < row_count; row_idx++) {
			if (FlatVector::IsNull(vec, row_idx)) {
				continue;
			}
			auto dstr = vec.GetValue(row_idx).ToString();
			jstring jstr = env->NewStringUTF(dstr.c_str());
			env->SetObjectArrayElement(varlen_data, row_idx, jstr);
			env->DeleteLocalRef(jstr);
		}
		break;
	case LogicalTypeId::UNION:
	case LogicalTypeId::STRUCT:
	case LogicalTypeId::TUPLE: {
		varlen_data = env->NewObjectArray(row_count, J_DuckStruct, nullptr);

		auto &entries = StructVector::GetEntries(vec);
		auto columns = env->NewObjectArray(entries.size(), J_DuckVector, nullptr);
		auto names = env->NewObjectArray(entries.size(), J_String, nullptr);

		for (idx_t entry_i = 0; entry_i < entries.size(); entry_i++) {
			jobject j_vec = ProcessVector(env, conn_ref, entries[entry_i], row_count);
			env->SetObjectArrayElement(columns, entry_i, j_vec);
			env->DeleteLocalRef(j_vec);
			// TUPLE members are unnamed, use the positional names synthesized by DuckDB: "element1", "element2", ...
			auto &child_name = StructType::GetChildName(vec.GetType(), entry_i);
			std::string name = child_name.empty() ? TupleType::GetChildName(entry_i) : child_name.GetIdentifierName();
			jstring jstr = env->NewStringUTF(name.c_str());
			env->SetObjectArrayElement(names, entry_i, jstr);
			env->DeleteLocalRef(jstr);
		}
		for (idx_t row_idx = 0; row_idx < row_count; row_idx++) {
			jstring jstr = env->NewStringUTF(vec.GetType().ToString().c_str());
			jobject jstruct = env->NewObject(J_DuckStruct, J_DuckStruct_init, names, columns, row_idx, jstr);
			env->SetObjectArrayElement(varlen_data, row_idx, jstruct);
			env->DeleteLocalRef(jstruct);
			env->DeleteLocalRef(jstr);
		}
		env->DeleteLocalRef(names);
		env->DeleteLocalRef(columns);

		break;
	}
	case LogicalTypeId::BLOB:
	case LogicalTypeId::GEOMETRY:
		varlen_data = make_vec_byte_arrays(env, vec, row_count);
		break;
	case LogicalTypeId::UUID:
		constlen_data = make_vec_data_buf<hugeint_t>(env, vec, row_count);
		break;
	case LogicalTypeId::ARRAY: {
		varlen_data = env->NewObjectArray(row_count, J_DuckArray, nullptr);
		auto &array_vector = ArrayVector::GetChildMutable(vec);
		auto total_size = row_count * ArrayType::GetSize(vec.GetType());
		jobject j_vec = ProcessVector(env, conn_ref, array_vector, total_size);

		auto limit = ArrayType::GetSize(vec.GetType());

		for (idx_t row_idx = 0; row_idx < row_count; row_idx++) {
			if (FlatVector::IsNull(vec, row_idx)) {
				continue;
			}

			auto offset = row_idx * limit;

			auto j_obj = env->NewObject(J_DuckArray, J_DuckArray_init, j_vec, offset, limit);

			env->SetObjectArrayElement(varlen_data, row_idx, j_obj);
			env->DeleteLocalRef(j_obj);
		}
		env->DeleteLocalRef(j_vec);
		break;
	}
	case LogicalTypeId::MAP:
	case LogicalTypeId::LIST: {
		varlen_data = env->NewObjectArray(row_count, J_DuckArray, nullptr);

		auto list_entries = FlatVector::GetData<list_entry_t>(vec);

		auto list_size = ListVector::GetListSize(vec);
		auto &list_vector = ListVector::GetChildMutable(vec);
		auto j_vec = ProcessVector(env, conn_ref, list_vector, list_size);

		for (idx_t row_idx = 0; row_idx < row_count; row_idx++) {
			if (FlatVector::IsNull(vec, row_idx)) {
				continue;
			}

			auto offset = list_entries[row_idx].offset;
			auto limit = list_entries[row_idx].length;

			auto j_obj = env->NewObject(J_DuckArray, J_DuckArray_init, j_vec, offset, limit);

			env->SetObjectArrayElement(varlen_data, row_idx, j_obj);
			env->DeleteLocalRef(j_obj);
		}
		env->DeleteLocalRef(j_vec);
		break;
	}
	case LogicalTypeId::VARIANT: {
		RecursiveUnifiedVectorFormat format;
		Vector::RecursiveToUnifiedFormat(vec, format);
		UnifiedVariantVectorData vector_data(format);
		varlen_data = env->NewObjectArray(row_count, J_Object, nullptr);
		for (idx_t row_idx = 0; row_idx < row_count; row_idx++) {
			auto variant_val = VariantUtils::ConvertVariantToValue(vector_data, row_idx, 0);
			if (variant_val.IsNull()) {
				continue;
			}
			Vector variant_vec(variant_val.type());
			variant_vec.SetValue(0, variant_val);
			jobject variant_j_vec = ProcessVector(env, conn_ref, variant_vec, 1);
			env->CallVoidMethod(variant_j_vec, J_DuckVector_retainConstlenData);
			check_java_exception_and_rethrow(env);
			env->SetObjectArrayElement(varlen_data, row_idx, variant_j_vec);
			env->DeleteLocalRef(variant_j_vec);
		}
		break;
	}
	default: {
		// the source vector must not be modified, it is a part of the result chunk that can be cast again
		// in getString() (with this vector as a child of a nested type)
		cast_vec = make_uniq<Vector>(LogicalType::VARCHAR);
		VectorOperations::Cast(*conn_ref->context, vec, *cast_vec, row_count);
		if (cast_vec->GetVectorType() != VectorType::FLAT_VECTOR) {
			cast_vec->Flatten();
		}
		string_vec = cast_vec.get();
		// fall through on purpose
	}
	case LogicalTypeId::VARCHAR:
		varlen_data = env->NewObjectArray(row_count, J_String, nullptr);
		for (idx_t row_idx = 0; row_idx < row_count; row_idx++) {
			if (FlatVector::IsNull(*string_vec, row_idx)) {
				continue;
			}
			const string_t *vec_data = FlatVector::GetData<string_t>(*string_vec);
			const string_t d_str = vec_data[row_idx];
			auto j_str = decode_charbuffer_to_jstring(env, d_str.GetData(), d_str.GetSize());
			env->SetObjectArrayElement(varlen_data, row_idx, j_str);
			env->DeleteLocalRef(j_str);
		}
		break;
	}

	env->SetObjectField(jvec, J_DuckVector_constlen, constlen_data);
	if (constlen_data != nullptr) {
		env->DeleteLocalRef(constlen_data);
	}
	env->SetObjectField(jvec, J_DuckVector_varlen, varlen_data);
	if (varlen_data != nullptr) {
		env->DeleteLocalRef(varlen_data);
	}

	env->DeleteLocalRef(null_array);
	env->DeleteLocalRef(type_str);

	return jvec;
}

jint _duckdb_jdbc_fetch_size(JNIEnv *, jclass) {
	return STANDARD_VECTOR_SIZE;
}

jobject _duckdb_jdbc_create_appender(JNIEnv *env, jclass, jobject conn_ref_buf, jbyteArray schema_name_j,
                                     jbyteArray table_name_j) {

	auto conn_ref = get_connection(env, conn_ref_buf);
	if (!conn_ref) {
		return nullptr;
	}
	auto schema_name = jbyteArray_to_string(env, schema_name_j);
	auto table_name = jbyteArray_to_string(env, table_name_j);
	auto appender = new Appender(*conn_ref, Identifier(schema_name), Identifier(table_name));
	return env->NewDirectByteBuffer(appender, 0);
}

static Appender *get_appender(JNIEnv *env, jobject appender_ref_buf) {
	auto appender_ref = (Appender *)env->GetDirectBufferAddress(appender_ref_buf);
	if (!appender_ref) {
		throw InvalidInputException("Invalid appender");
	}
	return appender_ref;
}

void _duckdb_jdbc_appender_begin_row(JNIEnv *env, jclass, jobject appender_ref_buf) {
	get_appender(env, appender_ref_buf)->BeginRow();
}

void _duckdb_jdbc_appender_end_row(JNIEnv *env, jclass, jobject appender_ref_buf) {
	get_appender(env, appender_ref_buf)->EndRow();
}

void _duckdb_jdbc_appender_flush(JNIEnv *env, jclass, jobject appender_ref_buf) {
	get_appender(env, appender_ref_buf)->Flush();
}

void _duckdb_jdbc_appender_close(JNIEnv *env, jclass, jobject appender_ref_buf) {
	auto appender = get_appender(env, appender_ref_buf);
	appender->Close();
	delete appender;
}

void _duckdb_jdbc_appender_append_boolean(JNIEnv *env, jclass, jobject appender_ref_buf, jboolean value) {
	get_appender(env, appender_ref_buf)->Append((bool)value);
}

void _duckdb_jdbc_appender_append_byte(JNIEnv *env, jclass, jobject appender_ref_buf, jbyte value) {
	get_appender(env, appender_ref_buf)->Append((int8_t)value);
}

void _duckdb_jdbc_appender_append_short(JNIEnv *env, jclass, jobject appender_ref_buf, jshort value) {
	get_appender(env, appender_ref_buf)->Append((int16_t)value);
}

void _duckdb_jdbc_appender_append_int(JNIEnv *env, jclass, jobject appender_ref_buf, jint value) {
	get_appender(env, appender_ref_buf)->Append((int32_t)value);
}

void _duckdb_jdbc_appender_append_long(JNIEnv *env, jclass, jobject appender_ref_buf, jlong value) {
	get_appender(env, appender_ref_buf)->Append((int64_t)value);
}

void _duckdb_jdbc_appender_append_float(JNIEnv *env, jclass, jobject appender_ref_buf, jfloat value) {
	get_appender(env, appender_ref_buf)->Append((float)value);
}

void _duckdb_jdbc_appender_append_double(JNIEnv *env, jclass, jobject appender_ref_buf, jdouble value) {
	get_appender(env, appender_ref_buf)->Append((double)value);
}

void _duckdb_jdbc_appender_append_timestamp(JNIEnv *env, jclass, jobject appender_ref_buf, jlong value) {
	timestamp_t timestamp = timestamp_t((int64_t)value);
	get_appender(env, appender_ref_buf)->Append(Value::TIMESTAMP(timestamp));
}

void _duckdb_jdbc_appender_append_decimal(JNIEnv *env, jclass, jobject appender_ref_buf, jobject value) {
	Value val = create_value_from_bigdecimal(env, value);
	get_appender(env, appender_ref_buf)->Append(val);
}

void _duckdb_jdbc_appender_append_string(JNIEnv *env, jclass, jobject appender_ref_buf, jbyteArray value) {
	if (env->IsSameObject(value, NULL)) {
		get_appender(env, appender_ref_buf)->Append<std::nullptr_t>(nullptr);
		return;
	}

	auto string_value = jbyteArray_to_string(env, value);
	get_appender(env, appender_ref_buf)->Append(string_value.c_str());
}

void _duckdb_jdbc_appender_append_bytes(JNIEnv *env, jclass, jobject appender_ref_buf, jbyteArray value) {
	if (env->IsSameObject(value, NULL)) {
		get_appender(env, appender_ref_buf)->Append<std::nullptr_t>(nullptr);
		return;
	}

	auto string_value = jbyteArray_to_string(env, value);
	get_appender(env, appender_ref_buf)->Append(Value::BLOB_RAW(string_value));
}

void _duckdb_jdbc_appender_append_null(JNIEnv *env, jclass, jobject appender_ref_buf) {
	get_appender(env, appender_ref_buf)->Append<std::nullptr_t>(nullptr);
}

jlong _duckdb_jdbc_arrow_stream(JNIEnv *env, jclass, jobject res_ref_buf, jobject conn_ref_buf, jlong batch_size) {
	if (!res_ref_buf) {
		throw InvalidInputException("Invalid result set");
	}
	auto res_ref = reinterpret_cast<ResultHolder *>(env->GetDirectBufferAddress(res_ref_buf));
	if (!res_ref || (!res_ref->res && !res_ref->stream) || (res_ref->res && res_ref->res->HasError()) ||
	    (res_ref->stream && res_ref->stream->HasError())) {
		throw InvalidInputException("Invalid result set");
	}
	if (batch_size <= 0) {
		throw InvalidInputException("Arrow batch size must be greater than 0");
	}
	auto conn_holder = get_connection_ref(env, conn_ref_buf);

	auto state = make_shared_ptr<JavaResultArrowStream>(std::move(res_ref->res), std::move(res_ref->stream),
	                                                    static_cast<idx_t>(batch_size));
	res_ref->chunk = nullptr;
	conn_holder->track_arrow_stream(state);
	return reinterpret_cast<jlong>(JavaResultArrowStream::Export(std::move(state)));
}

class JavaArrowScanFactory : public ArrowScanFactory {
public:
	explicit JavaArrowScanFactory(duckdb::shared_ptr<JavaRegisteredArrowStream> state_p) : state(std::move(state_p)) {
	}

	void GetSchema(ArrowSchema &schema) override {
		state->GetSchema(schema);
	}

	duckdb::unique_ptr<ArrowArrayStreamWrapper> ProduceStream(ArrowStreamParameters &) override {
		return state->Take();
	}

private:
	duckdb::shared_ptr<JavaRegisteredArrowStream> state;
};

void _duckdb_jdbc_arrow_register(JNIEnv *env, jclass, jobject conn_ref_buf, jlong arrow_array_stream_pointer,
                                 jbyteArray name_j) {
	auto conn = get_connection(env, conn_ref_buf);
	if (conn == nullptr) {
		return;
	}
	auto conn_holder = get_connection_ref(env, conn_ref_buf);
	auto name = jbyteArray_to_string(env, name_j);
	auto arrow_array_stream = reinterpret_cast<ArrowArrayStream *>(arrow_array_stream_pointer);
	if (!arrow_array_stream || !arrow_array_stream->release) {
		throw InvalidInputException("This stream has been released");
	}

	auto state = make_shared_ptr<JavaRegisteredArrowStream>(arrow_array_stream);
	conn_holder->track_arrow_stream(state);
	auto factory = make_shared_ptr<JavaArrowScanFactory>(std::move(state));
	// construct the `arrow_scan_dumb(...)` function expression
	auto scan = make_uniq<TableFunctionRef>();
	scan->function =
	    make_uniq<FunctionExpression>("arrow_scan_dumb", duckdb::vector<duckdb::unique_ptr<ParsedExpression>>());
	scan->bind_info = std::move(factory);
	// construct the `SELECT * FROM arrow_scan_dumb(...)` statement
	auto node = make_uniq<SelectNode>();
	node->select_list.push_back(make_uniq<StarExpression>());
	node->from_table = std::move(scan);
	auto select = make_uniq<SelectStatement>();
	select->node = std::move(node);
	// construct the `CREATE TEMP VIEW AS` statement using the select statement
	auto info = make_uniq<CreateViewInfo>();
	info->query = std::move(select);
	info->temporary = true;
	info->SetQualifiedName(QualifiedName(Identifier(), Identifier::InvalidSchema(), Identifier(name)));
	info->on_conflict = OnCreateConflict::REPLACE_ON_CONFLICT;
	auto statement = make_uniq<CreateStatement>();
	statement->info = std::move(info);
	// execute the CREATE VIEW
	conn->Query(std::move(statement))->ThrowIfError("Failed to create view '" + name + "': ");
}

void _duckdb_jdbc_arrow_close_streams(JNIEnv *env, jclass, jobject conn_ref_buf) {
	get_connection_ref(env, conn_ref_buf)->close_arrow_streams();
}

static ProfilerPrintFormat GetProfilerPrintFormat(JNIEnv *env, jobject format) {
	jobject jname = env->CallObjectMethod(format, J_ProfilerPrintFormat_getName);
	check_java_exception_and_rethrow(env);
	const std::string name = jstring_to_string(env, static_cast<jstring>(jname));
	return ProfilerPrintFormat(name);
}

jstring _duckdb_jdbc_get_profiling_information(JNIEnv *env, jclass, jobject conn_ref_buf, jobject j_format) {
	auto connection = get_connection(env, conn_ref_buf);
	if (!connection) {
		throw InvalidInputException("Invalid connection");
	}
	auto format = GetProfilerPrintFormat(env, j_format);
	auto profiling_info = connection->GetProfilingInformation(format);
	return env->NewStringUTF(profiling_info.c_str());
}
