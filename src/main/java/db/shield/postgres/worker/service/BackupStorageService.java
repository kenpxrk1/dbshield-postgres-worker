package db.shield.postgres.worker.service;

import java.nio.file.Path;
import java.util.UUID;

public interface BackupStorageService {

    UploadResult upload(UUID jobId, Path file);

    record UploadResult(
            String bucket,
            String objectKey,
            String location
    ) {
    }
}
