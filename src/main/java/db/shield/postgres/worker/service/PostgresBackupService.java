package db.shield.postgres.worker.service;

import db.shield.postgres.worker.dto.BackupRequestedEvent;

public interface PostgresBackupService {
    void makeBackup(BackupRequestedEvent requestedBackup);
}
