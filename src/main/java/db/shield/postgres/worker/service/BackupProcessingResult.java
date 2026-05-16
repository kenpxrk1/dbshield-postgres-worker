package db.shield.postgres.worker.service;

public record BackupProcessingResult(
        boolean successful,
        String error,
        boolean retryable
) {

    public static BackupProcessingResult ok() {
        return new BackupProcessingResult(true, null, false);
    }

    public static BackupProcessingResult failure(String error, boolean retryable) {
        return new BackupProcessingResult(false, error, retryable);
    }
}
