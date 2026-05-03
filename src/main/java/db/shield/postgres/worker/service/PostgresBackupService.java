package db.shield.postgres.worker.service;

import db.shield.postgres.worker.dto.integration.event.BackupRequestedEvent;

public interface PostgresBackupService {
    void makeBackup(BackupRequestedEvent requestedBackup);
}
