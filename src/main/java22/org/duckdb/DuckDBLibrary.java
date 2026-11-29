package org.duckdb;

import static java.nio.file.StandardCopyOption.REPLACE_EXISTING;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.lang.foreign.Arena;
import java.lang.foreign.SymbolLookup;
import java.net.URI;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.CodeSource;
import java.security.ProtectionDomain;

/**
 * Loads the native library of the driver, the Java 22 and newer implementation of this class (and of DuckDBBindings).
 * The C API of the library is called directly with the Foreign Function and Memory API, without JNI, so the library
 * is opened with the dynamic linker and is not loaded as a JNI library.
 */
final class DuckDBLibrary {
    private DuckDBLibrary() {
    }

    private static final String ARCH_X86_64 = "amd64";
    private static final String ARCH_AARCH64 = "arm64";

    private static final String OS_WINDOWS = "windows";
    private static final String OS_MACOS = "macos";
    private static final String OS_LINUX = "linux";

    /** Loads the native library, it is loaded once. */
    static synchronized void load() {
        if (loaded) {
            return;
        }
        try {
            loadNativeLibrary();
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
        loaded = true;
    }

    private static boolean loaded = false;

    private static void open(Path path) {
        Ffm.setLookup(SymbolLookup.libraryLookup(path.toAbsolutePath(), Arena.global()));
    }

    private static void loadNativeLibrary() throws Exception {
        String libName = nativeLibName();
        URL libRes = DuckDBLibrary.class.getResource("/" + libName);

        // The current JAR has a native library bundled, in this case we unpack and load it.
        // There is no fallback if the unpacking or loading fails. We expect that only
        // the '-nolib' JAR can be used with an external native lib
        if (null != libRes) {
            unpackAndLoad(libRes);
            return;
        }

        // There is no native library inside the JAR file, so we try to load it by name
        try {
            System.loadLibrary("duckdb_java");
            Ffm.setLookup(SymbolLookup.loaderLookup());
        } catch (UnsatisfiedLinkError e) {
            // Native library cannot be loaded by name using ordinary JVM mechanisms, we try to load it directly
            // from FS - from the same directory where the current JAR resides
            try {
                loadFromCurrentJarDir(libName);
            } catch (Throwable t) {
                e.printStackTrace();
                throw new IllegalStateException(t);
            }
        }
    }

    private static String cpuArch() {
        String prop = System.getProperty("os.arch").toLowerCase().trim();
        switch (prop) {
        case "x86_64":
        case "amd64":
            return ARCH_X86_64;
        case "aarch64":
        case "arm64":
            return ARCH_AARCH64;
        default:
            return prop.replaceAll("[^a-z0-9_\\-.]", "");
        }
    }

    static String osName() {
        String prop = System.getProperty("os.name").toLowerCase().trim();
        if (prop.startsWith("windows")) {
            return OS_WINDOWS;
        } else if (prop.startsWith("mac")) {
            return OS_MACOS;
        } else if (prop.startsWith("linux")) {
            return OS_LINUX;
        } else {
            return prop.replaceAll("[^a-z0-9_\\-.]", "");
        }
    }

    static String nativeLibName() {
        return "libduckdb_java.so_" + osName() + "_" + cpuArch();
    }

    static Path currentJarDir() throws Exception {
        ProtectionDomain pd = DuckDBLibrary.class.getProtectionDomain();
        CodeSource cs = pd.getCodeSource();
        URL loc = cs.getLocation();
        URI uri = loc.toURI();
        Path jarPath = Paths.get(uri);
        Path dirPath = jarPath.getParent();
        return dirPath.toRealPath();
    }

    private static void unpackAndLoad(URL nativeLibRes) throws IOException {
        Path tmpFile = Files.createTempFile("libduckdb_java", ".so");
        try (InputStream is = nativeLibRes.openStream()) {
            Files.copy(is, tmpFile, REPLACE_EXISTING);
        }
        tmpFile.toFile().deleteOnExit();
        // Harmless on the officially supported platforms but required on some other.
        tmpFile.toFile().setExecutable(true);
        open(tmpFile);
    }

    private static void loadFromCurrentJarDir(String libName) throws Exception {
        Path dir = currentJarDir();
        Path libPath = dir.resolve(libName);
        if (Files.exists(libPath)) {
            open(libPath);
        } else {
            throw new FileNotFoundException("DuckDB JNI library not found, path: '" + libPath.toAbsolutePath() + "'");
        }
    }

    // We use zero-length ByteBuffer-s as a hacky but cheap way to pass C++ pointers
    // back and forth

    /*
     * NB: if you change anything below, run `javah` on this class to re-generate
     * the C header. CMake does this as well
     */
}
