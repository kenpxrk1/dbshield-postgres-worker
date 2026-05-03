package db.shield.postgres.worker.dto.integration.event;

import java.time.OffsetDateTime;
import java.util.UUID;

public record BackupRequestedEvent(

        UUID jobId,
        UUID databaseId,
        String dbType,
        OffsetDateTime requestedAt

) {
}
