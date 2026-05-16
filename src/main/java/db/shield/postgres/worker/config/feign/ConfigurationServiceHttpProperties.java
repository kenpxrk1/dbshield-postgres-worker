package db.shield.postgres.worker.config.feign;

import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;

@Getter
@Setter
@ConfigurationProperties(prefix = "integration.internal.dbshield.configuration-service.http")
public class ConfigurationServiceHttpProperties {

    private int maxAttempts;
    private long initialBackoffMs;
    private long maxBackoffMs;
}
