package db.shield.postgres.worker.dto.integration.event;

import java.time.OffsetDateTime;
import java.util.UUID;

public record BackupStartedEvent(

        UUID jobId,
        String workerId,
        OffsetDateTime startedAt

) {
}
