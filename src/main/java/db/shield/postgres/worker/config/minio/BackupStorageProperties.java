package db.shield.postgres.worker.config.minio;

import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;

@Getter
@Setter
@ConfigurationProperties(prefix = "backup.storage")
public class BackupStorageProperties {

    private String bucket;
    private String endpoint;
    private String accessKey;
    private String secretKey;
    private int maxAttempts;
    private long retryDelayMs;
    private long connectTimeoutMs;
    private long writeTimeoutMs;
    private long readTimeoutMs;
}
