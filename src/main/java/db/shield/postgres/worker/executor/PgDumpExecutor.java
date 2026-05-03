package db.shield.postgres.worker.executor;

import db.shield.postgres.worker.dto.integration.response.DatabaseConfigurationResponse;
import db.shield.postgres.worker.util.ProcessUtils;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

@Slf4j
@Component
public class PgDumpExecutor {

    public void execute(DatabaseConfigurationResponse dbConfig, String password, Path backupPath) throws Exception {
        Files.createDirectories(backupPath.getParent());

        List<String> command = List.of(
                "pg_dump",
                "-h", dbConfig.host(),
                "-p", Integer.toString(dbConfig.port()),
                "-U", dbConfig.username(),
                "-d", dbConfig.databaseName(),
                "-F", "c",
                "-f", backupPath.toString()
        );

        log.info("Executing pg_dump command for filePath={}", backupPath);

        ProcessBuilder processBuilder = new ProcessBuilder(command);
        processBuilder.environment().put("PGPASSWORD", password);

        ProcessUtils.ProcessExecutionResult result = ProcessUtils.run(processBuilder);

        if (result.exitCode() != 0) {
            log.error(
                    "pg_dump failed. exitCode={}, stdout='{}', stderr='{}'",
                    result.exitCode(),
                    result.stdout(),
                    result.stderr()
            );
            throw new IllegalStateException(
                    "pg_dump failed with exit code " + result.exitCode() + ": " + normalizeError(result.stderr())
            );
        }

        log.info("pg_dump finished successfully for filePath={}", backupPath);
    }

    private String normalizeError(String stderr) {
        if (stderr == null || stderr.isBlank()) {
            return "Unknown pg_dump error";
        }

        return stderr.length() > 2000 ? stderr.substring(0, 2000) : stderr;
    }
}
