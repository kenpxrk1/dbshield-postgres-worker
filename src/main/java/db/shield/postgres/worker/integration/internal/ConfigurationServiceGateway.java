package db.shield.postgres.worker.integration.internal;

import db.shield.postgres.worker.config.feign.ConfigurationServiceHttpProperties;
import db.shield.postgres.worker.dto.integration.response.DatabaseConfigurationResponse;
import feign.FeignException;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.UUID;

@Slf4j
@Component
@RequiredArgsConstructor
public class ConfigurationServiceGateway {

    private static final double BACKOFF_MULTIPLIER = 2.0;

    private final ConfigurationServiceClient configurationServiceClient;
    private final ConfigurationServiceHttpProperties properties;

    public DatabaseConfigurationResponse getByIdWithRetry(UUID databaseId) {
        validateProperties();

        long delayMs = properties.getInitialBackoffMs();
        Exception lastException = null;

        for (int attempt = 1; attempt <= properties.getMaxAttempts(); attempt++) {
            try {
                return configurationServiceClient.getById(databaseId);
            } catch (Exception ex) {
                lastException = ex;
                boolean retryable = isRetryable(ex);
                boolean hasAttemptsLeft = attempt < properties.getMaxAttempts();

                if (!retryable || !hasAttemptsLeft) {
                    break;
                }

                log.warn(
                        "Configuration service request failed. databaseId={}, attempt={}/{}, nextRetryInMs={}",
                        databaseId,
                        attempt,
                        properties.getMaxAttempts(),
                        delayMs,
                        ex
                );

                sleep(delayMs);
                delayMs = nextDelay(delayMs);
            }
        }

        throw new IllegalStateException(
                "Failed to fetch database configuration for databaseId=" + databaseId
                        + " after " + properties.getMaxAttempts() + " attempts",
                lastException
        );
    }

    private boolean isRetryable(Exception ex) {
        if (ex instanceof FeignException feignException) {
            int status = feignException.status();
            return status == -1 || status == 408 || status == 429 || status >= 500;
        }
        return true;
    }

    private long nextDelay(long currentDelayMs) {
        long increased = Math.round(currentDelayMs * BACKOFF_MULTIPLIER);
        return Math.min(increased, properties.getMaxBackoffMs());
    }

    private void sleep(long delayMs) {
        try {
            Thread.sleep(delayMs);
        } catch (InterruptedException interruptedException) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while waiting for configuration-service retry", interruptedException);
        }
    }

    private void validateProperties() {
        if (properties.getMaxAttempts() <= 0) {
            throw new IllegalStateException("integration.internal.dbshield.configuration-service.http.max-attempts must be > 0");
        }
        if (properties.getInitialBackoffMs() <= 0) {
            throw new IllegalStateException("integration.internal.dbshield.configuration-service.http.initial-backoff-ms must be > 0");
        }
        if (properties.getMaxBackoffMs() <= 0) {
            throw new IllegalStateException("integration.internal.dbshield.configuration-service.http.max-backoff-ms must be > 0");
        }
    }
}
