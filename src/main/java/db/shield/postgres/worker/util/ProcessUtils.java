package db.shield.postgres.worker.util;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.Collectors;

public final class ProcessUtils {

    private ProcessUtils() {
    }

    public static ProcessExecutionResult run(ProcessBuilder processBuilder) throws IOException, InterruptedException {
        Process process = processBuilder.start();

        ExecutorService streamReaderPool = Executors.newFixedThreadPool(2);
        try {
            Future<String> stdoutFuture = streamReaderPool.submit(() -> readFully(process.getInputStream()));
            Future<String> stderrFuture = streamReaderPool.submit(() -> readFully(process.getErrorStream()));

            int exitCode = process.waitFor();
            String stdout = getOrThrow(stdoutFuture);
            String stderr = getOrThrow(stderrFuture);

            return new ProcessExecutionResult(exitCode, stdout, stderr);
        } finally {
            streamReaderPool.shutdownNow();
        }
    }

    private static String readFully(InputStream inputStream) throws IOException {
        try (BufferedReader reader = new BufferedReader(new InputStreamReader(inputStream, StandardCharsets.UTF_8))) {
            return reader.lines().collect(Collectors.joining(System.lineSeparator()));
        }
    }

    private static String getOrThrow(Future<String> streamFuture) throws InterruptedException {
        try {
            return streamFuture.get();
        } catch (ExecutionException ex) {
            Throwable cause = ex.getCause();
            if (cause instanceof RuntimeException runtimeException) {
                throw runtimeException;
            }
            throw new IllegalStateException("Failed to read process stream", cause);
        }
    }

    public record ProcessExecutionResult(
            int exitCode,
            String stdout,
            String stderr
    ) {
    }
}
