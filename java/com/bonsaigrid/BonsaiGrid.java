package com.bonsaigrid;

import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Locale;

public class BonsaiGrid {

    static {
        String libName = resolveLibraryName();
        Path tempFile = null;
        try (InputStream is = BonsaiGrid.class.getResourceAsStream("/" + libName)) {
            if (is != null) {
                tempFile = Files.createTempFile("bonsaigrid_jni", null);
                Files.copy(is, tempFile, StandardCopyOption.REPLACE_EXISTING);
                tempFile.toFile().deleteOnExit();
                System.load(tempFile.toAbsolutePath().toString());
            } else {
                // Fallback for local development (if not running from JAR)
                System.loadLibrary("bonsaigrid_jni");
            }
        } catch (Throwable t) {
            if (tempFile != null) {
                try {
                    Files.deleteIfExists(tempFile);
                } catch (Exception ignored) {
                    // Best-effort cleanup of partially extracted library
                }
            }
            System.err.println("Failed to load BonsaiGrid native library: " + t.getMessage());
            t.printStackTrace(System.err);
            if (t instanceof Error) {
                throw (Error) t;
            }
            throw new ExceptionInInitializerError(t);
        }
    }

    private static String resolveLibraryName() {
        String os = System.getProperty("os.name", "").toLowerCase(Locale.ROOT);
        if (os.contains("win")) {
            return "bonsaigrid_jni.dll";
        } else if (os.contains("mac")) {
            return "libbonsaigrid_jni.dylib";
        }
        return "libbonsaigrid_jni.so";
    }

    /**
     * Starts the embedded BonsaiGrid server asynchronously.
     * The server binds to localhost on the standard Hazelcast port (5701).
     * Repeated calls while already running are idempotent.
     *
     * @throws RuntimeException if binding ports or initializing the server fails
     */
    public static native void startServer();

    // Small test main method
    public static void main(String[] args) throws InterruptedException {
        System.out.println("Starting embedded BonsaiGrid server...");
        BonsaiGrid.startServer();
        System.out.println("Server started in the background. Press Ctrl+C to exit.");

        // Keep the JVM alive
        Thread.sleep(Long.MAX_VALUE);
    }
}
