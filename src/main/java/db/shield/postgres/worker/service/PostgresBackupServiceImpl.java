package db.shield.postgres.worker.service;

import db.shield.postgres.worker.dto.BackupRequestedEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

@Slf4j
@Service
public class PostgresBackupServiceImpl implements PostgresBackupService {
    @Override
    public void makeBackup(BackupRequestedEvent requestedBackup) {

    }
}
