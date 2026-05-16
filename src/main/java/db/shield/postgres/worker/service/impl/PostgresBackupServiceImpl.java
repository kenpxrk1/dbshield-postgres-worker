package db.shield.postgres.worker.service.impl;

import db.shield.postgres.worker.dto.integration.event.BackupCompletedEvent;
import db.shield.postgres.worker.dto.integration.event.BackupFailedEvent;
import db.shield.postgres.worker.dto.integration.event.BackupRequestedEvent;
import db.shield.postgres.worker.dto.integration.event.BackupStartedEvent;
import db.shield.postgres.worker.dto.integration.response.DatabaseConfigurationResponse;
import db.shield.postgres.worker.executor.PgDumpExecutor;
import db.shield.postgres.worker.integration.internal.ConfigurationServiceGateway;
import db.shield.postgres.worker.kafka.BackupEventProducer;
import db.shield.postgres.worker.service.BackupJobIdempotencyService;
import db.shield.postgres.worker.service.BackupProcessingResult;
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
import java.util.concurrent.CompletableFuture;

@Slf4j
@Service
@RequiredArgsConstructor
public class PostgresBackupServiceImpl implements PostgresBackupService {

    private final ConfigurationServiceGateway configurationServiceGateway;
    private final BackupEventProducer backupEventProducer;
    private final PgDumpExecutor pgDumpExecutor;
    private final BackupStorageService backupStorageService;
    private final BackupJobIdempotencyService backupJobIdempotencyService;

    @Value("${backup.dir:/tmp/dbshield/backups}")
    private String backupDir;

    @Value("${spring.application.name:postgres-worker}")
    private String workerId;

    @Override
    @Async("backupTaskExecutor")
    public CompletableFuture<BackupProcessingResult> makeBackup(BackupRequestedEvent event) {
        if (!backupJobIdempotencyService.tryStart(event.jobId())) {
            log.info("Skipping duplicate backup job execution. jobId={}, databaseId={}", event.jobId(), event.databaseId());
            return CompletableFuture.completedFuture(BackupProcessingResult.ok());
        }

        long startedAtMs = System.currentTimeMillis();
        Path backupPath = resolveBackupPath(event.jobId());
        String storageLocation = null;
        boolean completedSuccessfully = false;

        try {
            log.info("Starting backup job. jobId={}, databaseId={}", event.jobId(), event.databaseId());
            backupEventProducer.sendStarted(new BackupStartedEvent(event.jobId(), workerId, OffsetDateTime.now()));

            DatabaseConfigurationResponse dbConfig = configurationServiceGateway.getByIdWithRetry(event.databaseId());
            log.info("Configuration received. jobId={}, databaseId={}, host={}, port={}", event.jobId(), event.databaseId(), dbConfig.host(), dbConfig.port());

            String decryptedPassword = decryptPassword(dbConfig.encryptedPassword());
            pgDumpExecutor.execute(dbConfig, decryptedPassword, backupPath);

            long fileSize = validateBackupFile(backupPath);
            BackupStorageService.UploadResult uploadResult = backupStorageService.upload(event.jobId(), backupPath);
            storageLocation = uploadResult.location();

            long durationMs = System.currentTimeMillis() - startedAtMs;

            backupEventProducer.sendCompleted(new BackupCompletedEvent(event.jobId(), storageLocation, fileSize,
                            durationMs, OffsetDateTime.now()));
            completedSuccessfully = true;
            log.info("Backup job completed. jobId={}, storageLocation={}, fileSize={}, durationMs={}", event.jobId(), storageLocation, fileSize, durationMs);
            return CompletableFuture.completedFuture(BackupProcessingResult.ok());
        } catch (Exception ex) {
            String errorMessage = buildErrorMessage(ex);
            log.error("Backup job failed. jobId={}, databaseId={}, error={}", event.jobId(), event.databaseId(), errorMessage, ex);

            backupEventProducer.sendFailed(
                    new BackupFailedEvent(
                            event.jobId(),
                            errorMessage,
                            true,
                            OffsetDateTime.now()
                    )
            );
            return CompletableFuture.completedFuture(BackupProcessingResult.failure(errorMessage, true));
        } finally {
            cleanupLocalBackup(backupPath, event.jobId(), storageLocation);
            if (completedSuccessfully) {
                backupJobIdempotencyService.markCompleted(event.jobId());
            } else {
                backupJobIdempotencyService.clear(event.jobId());
            }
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
