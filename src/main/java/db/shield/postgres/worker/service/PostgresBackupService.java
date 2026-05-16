package db.shield.postgres.worker.service;

import db.shield.postgres.worker.dto.integration.event.BackupRequestedEvent;

import java.util.concurrent.CompletableFuture;

public interface PostgresBackupService {

    CompletableFuture<BackupProcessingResult> makeBackup(BackupRequestedEvent requestedBackup);
}
