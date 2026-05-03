package db.shield.postgres.worker.config.minio;

import db.shield.postgres.worker.service.BackupStorageService;
import db.shield.postgres.worker.service.impl.MinioBackupStorageService;
import io.minio.MinioClient;
import lombok.RequiredArgsConstructor;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
@RequiredArgsConstructor
@EnableConfigurationProperties(BackupStorageProperties.class)
public class MinioConfig {

    private final BackupStorageProperties props;

    @Bean
    public MinioClient minioClient() {
        MinioClient client = MinioClient.builder()
                .endpoint(requireConfigured(props.getEndpoint(), "endpoint"))
                .credentials(
                        requireConfigured(props.getAccessKey(), "access-key"),
                        requireConfigured(props.getSecretKey(), "secret-key")
                )
                .build();

        client.setTimeout(
                requirePositive(props.getConnectTimeoutMs(), "connect-timeout-ms"),
                requirePositive(props.getWriteTimeoutMs(), "write-timeout-ms"),
                requirePositive(props.getReadTimeoutMs(), "read-timeout-ms")
        );

        return client;
    }

    @Bean
    public BackupStorageService backupStorageService(MinioClient client) {
        return new MinioBackupStorageService(
                client,
                requireConfigured(props.getBucket(), "bucket"),
                requireConfigured(props.getEndpoint(), "endpoint"),
                requirePositiveInt(props.getMaxAttempts(), "max-attempts"),
                requirePositive(props.getRetryDelayMs(), "retry-delay-ms")
        );
    }

    private String requireConfigured(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalStateException("Missing required property: backup.storage." + name);
        }
        return value;
    }

    private int requirePositiveInt(int value, String name) {
        if (value <= 0) {
            throw new IllegalStateException("Property backup.storage." + name + " must be > 0");
        }
        return value;
    }

    private long requirePositive(long value, String name) {
        if (value <= 0) {
            throw new IllegalStateException("Property backup.storage." + name + " must be > 0");
        }
        return value;
    }
}
