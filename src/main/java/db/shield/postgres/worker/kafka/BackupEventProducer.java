package db.shield.postgres.worker.kafka;

import db.shield.postgres.worker.dto.integration.event.BackupCompletedEvent;
import db.shield.postgres.worker.dto.integration.event.BackupFailedEvent;
import db.shield.postgres.worker.dto.integration.event.BackupStartedEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@RequiredArgsConstructor
public class BackupEventProducer {

    private static final String TOPIC_BACKUP_STARTED = "backup.job.started";
    private static final String TOPIC_BACKUP_COMPLETED = "backup.job.completed";
    private static final String TOPIC_BACKUP_FAILED = "backup.job.failed";

    private final KafkaTemplate<String, Object> kafkaTemplate;

    public void sendStarted(BackupStartedEvent event) {
        send(TOPIC_BACKUP_STARTED, event.jobId().toString(), event);
    }

    public void sendCompleted(BackupCompletedEvent event) {
        send(TOPIC_BACKUP_COMPLETED, event.jobId().toString(), event);
    }

    public void sendFailed(BackupFailedEvent event) {
        send(TOPIC_BACKUP_FAILED, event.jobId().toString(), event);
    }

    private void send(String topic, String key, Object payload) {
        kafkaTemplate.send(topic, key, payload).whenComplete((result, error) -> {
            if (error != null) {
                log.error("Failed to publish event. topic={}, key={}, payloadType={}", topic, key, payload.getClass().getSimpleName(), error);
                return;
            }

            if (result != null) {
                log.info(
                        "Published event. topic={}, key={}, partition={}, offset={}",
                        topic,
                        key,
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset()
                );
            }
        });
    }
}
