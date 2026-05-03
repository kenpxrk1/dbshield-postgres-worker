package db.shield.postgres.worker.dto.integration.event;

import java.time.OffsetDateTime;
import java.util.UUID;

public record BackupFailedEvent(

        UUID jobId,
        String error,
        boolean retryable,
        OffsetDateTime failedAt

) {
}
