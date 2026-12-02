#include "types.hpp"

#include "duckdb/common/types/decimal.hpp"
#include "refs.hpp"
#include "util.hpp"

#include <string>
#include <vector>

std::string type_to_jduckdb_type(duckdb::LogicalType logical_type) {
	switch (logical_type.id()) {
	case duckdb::LogicalTypeId::DECIMAL: {

		uint32_t width = 0;
		uint32_t scale = 0;
		logical_type.GetDecimalProperties(width, scale);
		std::string width_scale = std::to_string(width) + std::string(";") + std::to_string(scale);

		auto physical_type = logical_type.InternalType();
		switch (physical_type) {
		case duckdb::PhysicalType::INT16: {
			std::string res = std::string("DECIMAL16;") + width_scale;
			return res;
		}
		case duckdb::PhysicalType::INT32: {
			std::string res = std::string("DECIMAL32;") + width_scale;
			return res;
		}
		case duckdb::PhysicalType::INT64: {
			std::string res = std::string("DECIMAL64;") + width_scale;
			return res;
		}
		case duckdb::PhysicalType::INT128: {
			std::string res = std::string("DECIMAL128;") + width_scale;
			return res;
		}
		case duckdb::PhysicalType::VARCHAR: {
			// wider than 38 digits, the unscaled value is stored as a BIGNUM blob
			std::string res = std::string("DECIMALBIGNUM;") + width_scale;
			return res;
		}
		default:
			return std::string("no physical type found");
		}
	} break;
	default:
		// JSON requires special handling because it is mapped
		// to JsonNode class
		if (logical_type.IsJSONType()) {
			return logical_type.GetAlias();
		}
		return duckdb::EnumUtil::ToString(logical_type.id());
	}
}

duckdb::Value create_value_from_bigdecimal(JNIEnv *env, jobject decimal,
                                           duckdb::optional_ptr<duckdb::ClientContext> context) {
	jint precision = env->CallIntMethod(decimal, J_BigDecimal_precision);
	check_java_exception_and_rethrow(env);
	jint scale = env->CallIntMethod(decimal, J_BigDecimal_scale);
	check_java_exception_and_rethrow(env);

	// Java BigDecimal type can have scale that exceeds the precision
	// Which our DECIMAL type does not support (assert(width >= scale))
	if (scale > precision) {
		precision = scale;
	}

	// DECIMAL scale is unsigned, so negative values are not supported
	if (scale < 0) {
		throw duckdb::InvalidInputException("Converting from a BigDecimal with negative scale is not supported");
	}

	// A parameter is bound like a literal: the engine refuses a DECIMAL literal that is wider than the
	// max_decimal_width setting of the session, the setting bounds the time and memory that a single value
	// can take. The check is done before the value is converted to a string.
	if (context) {
		auto limit = duckdb::DecimalWidthLimit::FromSetting(context);
		if (static_cast<uint32_t>(precision) > limit.width) {
			throw duckdb::InvalidInputException(
			    "Decimal parameter of %d digits exceeds the maximum DECIMAL width of %u (%s)", precision, limit.width,
			    limit.hint);
		}
	}

	duckdb::Value val;

	if (precision <= 18) { // normal sizes -> avoid string processing
		jobject no_point_dec = env->CallObjectMethod(decimal, J_BigDecimal_scaleByPowTen, scale);
		check_java_exception_and_rethrow(env);
		jlong result = env->CallLongMethod(no_point_dec, J_BigDecimal_longValue);
		check_java_exception_and_rethrow(env);
		val = duckdb::Value::DECIMAL((int64_t)result, (uint8_t)precision, (uint8_t)scale);
	} else { // larger than int64 -> get string and cast, the widths above 38 digits are exact too
		jobject str_val = env->CallObjectMethod(decimal, J_BigDecimal_toPlainString);
		check_java_exception_and_rethrow(env);
		auto str = jstring_to_string(env, (jstring)str_val);
		val = duckdb::Value(str);
		val = val.DefaultCastAs(
		    duckdb::LogicalType::DECIMAL(static_cast<uint32_t>(precision), static_cast<uint32_t>(scale)));
	}

	return val;
}

static duckdb::Value create_value_from_hugeint(JNIEnv *env, jobject hugeint) {
	jlong lower = env->GetLongField(hugeint, J_HugeInt_lower);
	jlong upper = env->GetLongField(hugeint, J_HugeInt_upper);
	duckdb::hugeint_t hi(upper, lower);
	return duckdb::Value::HUGEINT(std::move(hi));
}

static duckdb::Value create_value_from_uuid(JNIEnv *env, jobject param) {
	jlong most_significant = env->CallLongMethod(param, J_UUID_getMostSignificantBits);
	check_java_exception_and_rethrow(env);
	// Account for the following logic in UUID::FromString:
	// Flip the first bit to make `order by uuid` same as `order by uuid::varchar`
	most_significant ^= (std::numeric_limits<int64_t>::min)();
	jlong least_significant = env->CallLongMethod(param, J_UUID_getLeastSignificantBits);
	check_java_exception_and_rethrow(env);
	duckdb::hugeint_t hi = duckdb::hugeint_t(most_significant, least_significant);
	return duckdb::Value::UUID(std::move(hi));
}

static duckdb::Value create_value_from_map(JNIEnv *env, jobject param, duckdb::ClientContext &context) {
	jstring jstr = reinterpret_cast<jstring>(env->CallObjectMethod(param, J_DuckMap_getSQLTypeName));
	check_java_exception_and_rethrow(env);
	auto typeName = jstring_to_string(env, jstr);

	duckdb::LogicalType type;
	context.RunFunctionInTransaction([&]() { type = duckdb::TransformStringToLogicalType(typeName, context); });

	auto entrySet = env->CallObjectMethod(param, J_Map_entrySet);
	check_java_exception_and_rethrow(env);
	auto iterator = env->CallObjectMethod(entrySet, J_Set_iterator);
	check_java_exception_and_rethrow(env);
	duckdb::vector<duckdb::Value> entries;
	while (env->CallBooleanMethod(iterator, J_Iterator_hasNext)) {
		check_java_exception_and_rethrow(env);
		auto entry = env->CallObjectMethod(iterator, J_Iterator_next);
		check_java_exception_and_rethrow(env);

		auto key = env->CallObjectMethod(entry, J_Entry_getKey);
		check_java_exception_and_rethrow(env);
		auto value = env->CallObjectMethod(entry, J_Entry_getValue);
		check_java_exception_and_rethrow(env);
		D_ASSERT(key);
		D_ASSERT(value);

		entries.push_back(duckdb::Value::STRUCT(
		    {{"key", to_duckdb_value(env, key, context)}, {"value", to_duckdb_value(env, value, context)}}));
	}
	check_java_exception_and_rethrow(env);

	return duckdb::Value::MAP(duckdb::ListType::GetChildType(type), entries);
}

static duckdb::Value create_value_from_struct(JNIEnv *env, jobject param, duckdb::ClientContext &context) {
	jstring jstr = reinterpret_cast<jstring>(env->CallObjectMethod(param, J_Struct_getSQLTypeName));
	check_java_exception_and_rethrow(env);
	auto typeName = jstring_to_string(env, jstr);

	duckdb::LogicalType type;
	context.RunFunctionInTransaction([&]() { type = TransformStringToLogicalType(typeName, context); });

	jobjectArray jvalues = reinterpret_cast<jobjectArray>(env->CallObjectMethod(param, J_Struct_getAttributes));
	check_java_exception_and_rethrow(env);

	int size = env->GetArrayLength(jvalues);

	duckdb::child_list_t<duckdb::Value> values;

	for (int i = 0; i < size; i++) {
		auto name = duckdb::StructType::GetChildName(type, i);
		auto jvalue = env->GetObjectArrayElement(jvalues, i);
		auto value = to_duckdb_value(env, jvalue, context);
		env->DeleteLocalRef(jvalue);
		values.emplace_back(name, std::move(value));
	}

	return duckdb::Value::STRUCT(std::move(values));
}

static duckdb::Value create_value_from_array(JNIEnv *env, jobject param, duckdb::ClientContext &context) {
	jstring jstr = reinterpret_cast<jstring>(env->CallObjectMethod(param, J_Array_getBaseTypeName));
	check_java_exception_and_rethrow(env);
	auto typeName = jstring_to_string(env, jstr);
	jobjectArray jvalues = reinterpret_cast<jobjectArray>(env->CallObjectMethod(param, J_Array_getArray));
	check_java_exception_and_rethrow(env);
	int size = env->GetArrayLength(jvalues);

	duckdb::LogicalType type;
	context.RunFunctionInTransaction([&]() { type = TransformStringToLogicalType(typeName, context); });

	duckdb::vector<duckdb::Value> values;
	for (int i = 0; i < size; i++) {
		auto jvalue = env->GetObjectArrayElement(jvalues, i);
		auto value = to_duckdb_value(env, jvalue, context);
		env->DeleteLocalRef(jvalue);
		values.emplace_back(std::move(value));
	}

	return (duckdb::Value::LIST(type, values));
}

duckdb::Value to_duckdb_value(JNIEnv *env, jobject param, duckdb::ClientContext &context) {
	param = env->CallStaticObjectMethod(J_Timestamp, J_Timestamp_valueOf, param);
	check_java_exception_and_rethrow(env);

	if (param == nullptr) {
		return (duckdb::Value());
	} else if (env->IsInstanceOf(param, J_Bool)) {
		jboolean val = env->CallBooleanMethod(param, J_Bool_booleanValue);
		check_java_exception_and_rethrow(env);
		return duckdb::Value::BOOLEAN(val);
	} else if (env->IsInstanceOf(param, J_Byte)) {
		jbyte val = env->CallByteMethod(param, J_Byte_byteValue);
		check_java_exception_and_rethrow(env);
		return duckdb::Value::TINYINT(val);
	} else if (env->IsInstanceOf(param, J_Short)) {
		jshort val = env->CallShortMethod(param, J_Short_shortValue);
		check_java_exception_and_rethrow(env);
		return duckdb::Value::SMALLINT(val);
	} else if (env->IsInstanceOf(param, J_Int)) {
		jint val = env->CallIntMethod(param, J_Int_intValue);
		check_java_exception_and_rethrow(env);
		return duckdb::Value::INTEGER(val);
	} else if (env->IsInstanceOf(param, J_Long)) {
		jlong val = env->CallLongMethod(param, J_Long_longValue);
		check_java_exception_and_rethrow(env);
		return duckdb::Value::BIGINT(val);
	} else if (env->IsInstanceOf(param, J_HugeInt)) {
		return create_value_from_hugeint(env, param);
	} else if (env->IsInstanceOf(param, J_TimestampTZ)) { // Check for subclass before superclass!
		jlong val = env->CallLongMethod(param, J_TimestampTZ_getMicrosEpoch);
		check_java_exception_and_rethrow(env);
		return duckdb::Value::TIMESTAMPTZ(static_cast<duckdb::timestamp_tz_t>(val));
	} else if (env->IsInstanceOf(param, J_DuckDBDate)) {
		jlong val = env->CallLongMethod(param, J_DuckDBDate_getDaysSinceEpoch);
		check_java_exception_and_rethrow(env);
		return duckdb::Value::DATE(static_cast<duckdb::date_t>(val));
	} else if (env->IsInstanceOf(param, J_DuckDBTime)) {
		jlong val = env->CallLongMethod(param, J_Timestamp_getMicrosEpoch);
		check_java_exception_and_rethrow(env);
		return duckdb::Value::TIME(static_cast<duckdb::dtime_t>(val));
	} else if (env->IsInstanceOf(param, J_TimestampNS)) { // Check for subclass before superclass!
		jlong val = env->CallLongMethod(param, J_TimestampNS_getNanosEpoch);
		check_java_exception_and_rethrow(env);
		return duckdb::Value::TIMESTAMPNS(static_cast<duckdb::timestamp_ns_t>(val));
	} else if (env->IsInstanceOf(param, J_Timestamp)) {
		jlong val = env->CallLongMethod(param, J_Timestamp_getMicrosEpoch);
		check_java_exception_and_rethrow(env);
		return duckdb::Value::TIMESTAMP(static_cast<duckdb::timestamp_t>(val));
	} else if (env->IsInstanceOf(param, J_Float)) {
		jfloat val = env->CallFloatMethod(param, J_Float_floatValue);
		check_java_exception_and_rethrow(env);
		return duckdb::Value::FLOAT(val);
	} else if (env->IsInstanceOf(param, J_Double)) {
		jdouble val = env->CallDoubleMethod(param, J_Double_doubleValue);
		check_java_exception_and_rethrow(env);
		return duckdb::Value::DOUBLE(val);
	} else if (env->IsInstanceOf(param, J_BigDecimal)) {
		return create_value_from_bigdecimal(env, param, context);
	} else if (env->IsInstanceOf(param, J_String)) {
		auto param_string = jstring_to_string(env, (jstring)param);
		return (duckdb::Value(param_string));
	} else if (env->IsInstanceOf(param, J_ByteArray)) {
		return (duckdb::Value::BLOB_RAW(jbyteArray_to_string(env, (jbyteArray)param)));
	} else if (env->IsInstanceOf(param, J_UUID)) {
		return create_value_from_uuid(env, param);
	} else if (env->IsInstanceOf(param, J_DuckMap)) {
		return create_value_from_map(env, param, context);
	} else if (env->IsInstanceOf(param, J_Struct)) {
		return create_value_from_struct(env, param, context);
	} else if (env->IsInstanceOf(param, J_Array)) {
		return create_value_from_array(env, param, context);
	} else {
		throw duckdb::InvalidInputException("Unsupported parameter type");
	}
}
