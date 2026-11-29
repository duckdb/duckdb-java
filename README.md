It's required to have a JDK installed to build.
Make sure the `JAVA_HOME` environment variable is set.


### Development

To build the driver, run `make release`. 


This will produce two jars in the build folder:
`build/release/duckdb_jdbc.jar`
`build/release/duckdb_jdbc_tests.jar`

The tests can be ran using using `make test` or this command
```
java -cp "build/release/duckdb_jdbc_tests.jar:build/release/duckdb_jdbc.jar" org/duckdb/TestDuckDBJDBC
```

This optionally takes an argument to only run a single test, for example:
```
java -cp "build/release/duckdb_jdbc_tests.jar:build/release/duckdb_jdbc.jar"  org/duckdb/TestDuckDBJDBC test_valid_but_local_config_throws_exception
```

The string write performance benchmark is optional and can be run with:
```
make stress
```
Override its workload with `PERF_ROWS` and `PERF_SAMPLES` if needed. The
benchmark is intentionally not part of the regular test suite.

Scalar function usage examples: [UDF.MD](UDF.MD)

JFR memory monitoring usage: [JFR.md](JFR.md)


### Java 22+ (Foreign Function and Memory API)

The jars are multi-release jars. On Java 22 and later the driver calls the C API of the native library directly with
the Foreign Function and Memory API (`java.lang.foreign`), without JNI. Older JDKs use the JNI bindings.

The classes for Java 22+ are in `src/main/java22`. They are compiled with the JDK that builds the driver if it is 22 or
later, otherwise with the JDK in the `JAVA22_HOME` environment variable. If there is no such JDK, the jars are built
without them and always use JNI.

To avoid the warning of the JDK about native access, run with `--enable-native-access=ALL-UNNAMED`
(or `--enable-native-access=duckdb.jdbc` on the module path).

The symbols that the FFM bindings call are exported from the native library, `scripts/update_exports.py` updates the
symbol lists after the C API changes, `scripts/gen_ffm_native.py` and `scripts/gen_ffm_bindings.py` generate
`Capi.java` and `DuckDBBindings.java` of `src/main/java22`.
