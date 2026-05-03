package db.shield.postgres.worker.dto.integration.response;

public record DatabaseConfigurationResponse(
        String host,
        int port,
        String databaseName,
        String username,
        String encryptedPassword

) {}
