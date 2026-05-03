package db.shield.postgres.worker.service.impl;

import db.shield.postgres.worker.dto.integration.event.BackupCompletedEvent;
import db.shield.postgres.worker.dto.integration.event.BackupFailedEvent;
import db.shield.postgres.worker.dto.integration.event.BackupRequestedEvent;
import db.shield.postgres.worker.dto.integration.event.BackupStartedEvent;
import db.shield.postgres.worker.dto.integration.response.DatabaseConfigurationResponse;
import db.shield.postgres.worker.executor.PgDumpExecutor;
import db.shield.postgres.worker.integration.internal.ConfigurationServiceClient;
import db.shield.postgres.worker.kafka.BackupEventProducer;
import db.shield.postgres.worker.service.BackupStorageService;
import db.shield.postgres.worker.service.PostgresBackupService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Async;
import org.springframework.stereotype.Service;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.OffsetDateTime;
import java.util.UUID;

@Slf4j
@Service
@RequiredArgsConstructor
public class PostgresBackupServiceImpl implements PostgresBackupService {

    private final ConfigurationServiceClient configurationServiceClient;
    private final BackupEventProducer backupEventProducer;
    private final PgDumpExecutor pgDumpExecutor;
    private final BackupStorageService backupStorageService;

    @Value("${backup.dir:/tmp/dbshield/backups}")
    private String backupDir;

    @Value("${spring.application.name:postgres-worker}")
    private String workerId;

    @Override
    @Async("backupTaskExecutor")
    public void makeBackup(BackupRequestedEvent event) {
        long startedAtMs = System.currentTimeMillis();
        Path backupPath = resolveBackupPath(event.jobId());
        String storageLocation = null;

        log.info(
                "Starting backup job. jobId={}, databaseId={}, filePath={}",
                event.jobId(),
                event.databaseId(),
                backupPath
        );

        try {
            backupEventProducer.sendStarted(new BackupStartedEvent(event.jobId(), workerId, OffsetDateTime.now()));

            DatabaseConfigurationResponse dbConfig = configurationServiceClient.getById(event.databaseId());
            log.info(
                    "Configuration received. jobId={}, host={}, port={}, databaseName={}, username={}",
                    event.jobId(),
                    dbConfig.host(),
                    dbConfig.port(),
                    dbConfig.databaseName(),
                    dbConfig.username()
            );

            String decryptedPassword = decryptPassword(dbConfig.encryptedPassword());
            pgDumpExecutor.execute(dbConfig, decryptedPassword, backupPath);

            long fileSize = validateBackupFile(backupPath);
            BackupStorageService.UploadResult uploadResult = backupStorageService.upload(event.jobId(), backupPath);
            storageLocation = uploadResult.location();

            long durationMs = System.currentTimeMillis() - startedAtMs;

            backupEventProducer.sendCompleted(
                    new BackupCompletedEvent(
                            event.jobId(),
                            storageLocation,
                            fileSize,
                            durationMs,
                            OffsetDateTime.now()
                    )
            );

            log.info(
                    "Backup completed successfully. jobId={}, localFilePath={}, storageLocation={}, fileSize={}, durationMs={}",
                    event.jobId(),
                    backupPath,
                    storageLocation,
                    fileSize,
                    durationMs
            );
        } catch (Exception ex) {
            String errorMessage = buildErrorMessage(ex);
            log.error(
                    "Backup failed. jobId={}, databaseId={}, filePath={}, error={}",
                    event.jobId(),
                    event.databaseId(),
                    backupPath,
                    errorMessage,
                    ex
            );

            backupEventProducer.sendFailed(
                    new BackupFailedEvent(
                            event.jobId(),
                            errorMessage,
                            true,
                            OffsetDateTime.now()
                    )
            );
        } finally {
            cleanupLocalBackup(backupPath, event.jobId(), storageLocation);
        }
    }

    private Path resolveBackupPath(UUID jobId) {
        return Path.of(backupDir, "backup_" + jobId + ".dump");
    }

    private String decryptPassword(String encryptedPassword) {
        if (encryptedPassword == null || encryptedPassword.isBlank()) {
            throw new IllegalArgumentException("Database password is missing");
        }

        // Placeholder for future decryption integration.
        return encryptedPassword;
    }

    private long validateBackupFile(Path backupPath) throws Exception {
        if (!Files.exists(backupPath)) {
            throw new IllegalStateException("Backup file was not created: " + backupPath);
        }

        long fileSize = Files.size(backupPath);
        if (fileSize <= 0) {
            throw new IllegalStateException("Backup file is empty: " + backupPath);
        }

        return fileSize;
    }

    private String buildErrorMessage(Exception ex) {
        String message = ex.getMessage();
        if (message == null || message.isBlank()) {
            return ex.getClass().getSimpleName();
        }
        return message;
    }

    private void cleanupLocalBackup(Path backupPath, UUID jobId, String storageLocation) {
        if (storageLocation == null || storageLocation.isBlank()) {
            log.info("Skipping local backup cleanup because backup was not uploaded. jobId={}, filePath={}", jobId, backupPath);
            return;
        }

        try {
            Files.deleteIfExists(backupPath);
            log.info("Local backup file removed. jobId={}, filePath={}, storageLocation={}", jobId, backupPath, storageLocation);
        } catch (Exception e) {
            log.warn("Failed to remove local backup file. jobId={}, filePath={}", jobId, backupPath, e);
        }
    }
}
