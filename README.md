It's required to have a JDK installed to build.
Make sure the `JAVA_HOME` environment variable is set.

Two JDKs are used by the build, they can be the same one:

- `JAVA_JNI` (JDK 8 or later) compiles the driver, the JNI bindings and the tests. It is the JDK in the
  `JAVA_JNI_HOME` environment variable, otherwise the JDK that CMake detects (`JAVA_HOME`).
- `JAVA_FFM` (JDK 22 or later) compiles the FFM bindings. It is the JDK in the `JAVA_FFM_HOME` environment variable,
  otherwise `JAVA_JNI`. The build fails to configure when neither of them is JDK 22 or later.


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

The jars are multi-release jars. On Java 22 and later the driver can call the C API of the native library directly
with the Foreign Function and Memory API (`java.lang.foreign`), without JNI. Older JDKs use the JNI bindings.

The classes for Java 22+ are in `src/main/java22`. They are compiled with `JAVA_FFM` (see above), target the release
of that JDK and are packed as `META-INF/versions/<release>`: a driver built with `JAVA_FFM_HOME` set to JDK 25 uses FFM
on Java 25 and later and JNI on older JDKs. `duckdb_jdbc_nolib.jar` has no such classes and always uses JNI,
`duckdb_jdbc_nolib_mr.jar` and `duckdb_jdbc.jar` have them.

To avoid the warning of the JDK about native access, run with `--enable-native-access=ALL-UNNAMED`
(or `--enable-native-access=duckdb.jdbc` on the module path).

The symbols that the FFM bindings call are exported from the native library, `scripts/update_exports.py` updates the
symbol lists after the C API changes, `scripts/gen_ffm_native.py` and `scripts/gen_ffm_bindings.py` generate
`Capi.java` and `DuckDBBindings.java` of `src/main/java22`.
