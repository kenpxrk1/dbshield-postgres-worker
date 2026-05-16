package db.shield.postgres.worker.service;

import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

@Component
public class BackupJobIdempotencyService {

    private static final Duration COMPLETED_TTL = Duration.ofHours(24);

    private final Map<UUID, JobExecutionState> stateByJobId = new ConcurrentHashMap<>();

    public boolean tryStart(UUID jobId) {
        cleanupExpiredCompletedJobs();
        JobExecutionState previous = stateByJobId.putIfAbsent(jobId, JobExecutionState.inProgress());
        return previous == null;
    }

    public void markCompleted(UUID jobId) {
        stateByJobId.put(jobId, JobExecutionState.completed());
    }

    public void clear(UUID jobId) {
        stateByJobId.remove(jobId);
    }

    private void cleanupExpiredCompletedJobs() {
        Instant now = Instant.now();
        stateByJobId.entrySet().removeIf(entry ->
                entry.getValue().status == Status.COMPLETED
                        && Duration.between(entry.getValue().updatedAt, now).compareTo(COMPLETED_TTL) > 0
        );
    }

    private enum Status {
        IN_PROGRESS,
        COMPLETED
    }

    private static final class JobExecutionState {
        private final Status status;
        private final Instant updatedAt;

        private JobExecutionState(Status status, Instant updatedAt) {
            this.status = status;
            this.updatedAt = updatedAt;
        }

        private static JobExecutionState inProgress() {
            return new JobExecutionState(Status.IN_PROGRESS, Instant.now());
        }

        private static JobExecutionState completed() {
            return new JobExecutionState(Status.COMPLETED, Instant.now());
        }
    }
}
