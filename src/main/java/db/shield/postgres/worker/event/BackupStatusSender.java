package db.shield.postgres.worker.event;

import db.shield.postgres.worker.dto.integration.event.BackupCompletedEvent;
import db.shield.postgres.worker.dto.integration.event.BackupFailedEvent;
import db.shield.postgres.worker.dto.integration.event.BackupStartedEvent;
import db.shield.postgres.worker.kafka.BackupEventProducer;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;

/**
 * Backward-compatible adapter kept for existing callers.
 */
@Component
@RequiredArgsConstructor
public class BackupStatusSender {

    private final BackupEventProducer backupEventProducer;

    public void sendStarted(BackupStartedEvent event) {
        backupEventProducer.sendStarted(event);
    }

    public void sendCompleted(BackupCompletedEvent event) {
        backupEventProducer.sendCompleted(event);
    }

    public void sendFailed(BackupFailedEvent event) {
        backupEventProducer.sendFailed(event);
    }
}
