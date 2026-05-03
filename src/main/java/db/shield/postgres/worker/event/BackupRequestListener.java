package db.shield.postgres.worker.event;

import db.shield.postgres.worker.dto.integration.event.BackupRequestedEvent;
import db.shield.postgres.worker.service.PostgresBackupService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@RequiredArgsConstructor
public class BackupRequestListener {
    private static final String GROUP_ID = "postgres-worker";
    private static final String SUPPORTED_DATABASE_TYPE = "POSTGRES";
    private static final String TOPIC_BACKUP_REQUESTED = "backup.job.requested";

    private final PostgresBackupService backupService;

    @KafkaListener(
            topics = TOPIC_BACKUP_REQUESTED,
            groupId = GROUP_ID,
            containerFactory = "errorHandlingKafkaListenerContainerFactory"
    )
    public void onBackupRequested(BackupRequestedEvent event) {
        log.info("Consumed backup request for database: {} with id: {}", event.dbType(), event.databaseId());
        if (SUPPORTED_DATABASE_TYPE.equalsIgnoreCase(event.dbType())) {
            backupService.makeBackup(event);
        } else {
            log.info("Skipping backup request for database: {} with id: {}", event.dbType(), event.databaseId());
        }
    }
}
