package db.shield.postgres.worker.exception;

public class RetryableBackupProcessingException extends RuntimeException {

    public RetryableBackupProcessingException(String message) {
        super(message);
    }
}
