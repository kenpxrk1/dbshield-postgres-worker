package db.shield.postgres.worker.service.impl;

import db.shield.postgres.worker.service.BackupStorageService;
import io.minio.BucketExistsArgs;
import io.minio.MakeBucketArgs;
import io.minio.MinioClient;
import io.minio.UploadObjectArgs;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import java.net.UnknownHostException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.UUID;
import java.util.concurrent.Callable;

@Slf4j
@RequiredArgsConstructor
public class MinioBackupStorageService implements BackupStorageService {

    private static final String OBJECT_KEY_TEMPLATE = "backups/backup_%s.dump";

    private final MinioClient minioClient;
    private final String bucket;
    private final String endpoint;
    private final int maxAttempts;
    private final long retryDelayMs;

    @Override
    public UploadResult upload(UUID jobId, Path file) {
        if (!Files.isRegularFile(file)) {
            throw new IllegalArgumentException("Backup file does not exist or is not a regular file: " + file);
        }

        ensureBucketExists();

        String objectKey = buildObjectKey(jobId);
        log.info(
                "Uploading backup to S3-compatible storage. endpoint={}, bucket={}, objectKey={}, file={}",
                endpoint,
                bucket,
                objectKey,
                file
        );

        executeWithRetry("upload object " + objectKey, () -> {
            minioClient.uploadObject(
                    UploadObjectArgs.builder()
                            .bucket(bucket)
                            .object(objectKey)
                            .filename(file.toString())
                            .contentType("application/octet-stream")
                            .build()
            );
            return null;
        });

        String location = buildLocation(bucket, objectKey);
        log.info("Backup upload completed. bucket={}, objectKey={}, location={}", bucket, objectKey, location);
        return new UploadResult(bucket, objectKey, location);
    }

    private void ensureBucketExists() {
        executeWithRetry("check/create bucket " + bucket, () -> {
            boolean exists = minioClient.bucketExists(BucketExistsArgs.builder().bucket(bucket).build());
            if (!exists) {
                createBucketSafely();
            }
            return null;
        });
    }

    private void createBucketSafely() throws Exception {
        try {
            minioClient.makeBucket(MakeBucketArgs.builder().bucket(bucket).build());
            log.info("Created missing backup bucket. bucket={}", bucket);
        } catch (Exception createException) {
            // Another worker may have created the bucket concurrently.
            boolean existsAfterFailure = minioClient.bucketExists(BucketExistsArgs.builder().bucket(bucket).build());
            if (!existsAfterFailure) {
                throw createException;
            }
            log.info("Backup bucket was created concurrently by another worker. bucket={}", bucket);
        }
    }

    private String buildObjectKey(UUID jobId) {
        return OBJECT_KEY_TEMPLATE.formatted(jobId);
    }

    private String buildLocation(String bucketName, String objectKey) {
        return "s3://" + bucketName + "/" + objectKey;
    }

    private <T> T executeWithRetry(String action, Callable<T> callable) {
        Exception lastException = null;

        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            try {
                return callable.call();
            } catch (Exception ex) {
                lastException = ex;
                if (isUnknownHost(ex)) {
                    throw new IllegalStateException(buildUnknownHostHint(action), ex);
                }

                if (attempt == maxAttempts) {
                    break;
                }

                log.warn(
                        "MinIO operation failed (attempt {}/{}). action={}, endpoint={}, bucket={}, nextRetryInMs={}",
                        attempt,
                        maxAttempts,
                        action,
                        endpoint,
                        bucket,
                        retryDelayMs,
                        ex
                );
                sleepBeforeRetry();
            }
        }

        throw new RuntimeException(
                "MinIO operation failed after " + maxAttempts + " attempts. action=" + action + ", endpoint=" + endpoint + ", bucket=" + bucket,
                lastException
        );
    }

    private boolean isUnknownHost(Throwable throwable) {
        Throwable current = throwable;
        while (current != null) {
            if (current instanceof UnknownHostException) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }

    private String buildUnknownHostHint(String action) {
        return "Failed to resolve MinIO host while trying to " + action + ". endpoint=" + endpoint
                + ". If postgres-worker runs outside Docker network, set MINIO_ENDPOINT=http://localhost:9000. "
                + "If it runs in Docker Compose network, set MINIO_ENDPOINT=http://minio:9000.";
    }

    private void sleepBeforeRetry() {
        try {
            Thread.sleep(retryDelayMs);
        } catch (InterruptedException interruptedException) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("MinIO retry interrupted", interruptedException);
        }
    }
}
