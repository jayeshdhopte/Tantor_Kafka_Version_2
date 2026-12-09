package io.translab.tantor.server.service;

import io.translab.tantor.server.domain.Task;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Component
@RequiredArgsConstructor
public class AgentTaskAwaiter {

    private final JdbcTemplate jdbcTemplate;

    @Value("${tantor.jobs.task-timeout-seconds:1800}")
    private long timeoutSeconds;

    public String status(UUID taskId) {
        return jdbcTemplate.queryForObject("SELECT status FROM kf_tasks WHERE id = ? UNION ALL SELECT status FROM kf_external_kafka_tasks WHERE id = ?", String.class, taskId, taskId);
    }

    public Task await(UUID taskId) {
        return await(taskId, timeoutSeconds);
    }

    public Task await(UUID taskId, long limitSeconds) {
        return await(taskId, limitSeconds, false);
    }

    public Task awaitJavaUpgrade(UUID taskId) {
        return await(taskId, timeoutSeconds, true);
    }

    public Task awaitJavaUpgrade(UUID taskId, java.util.function.Consumer<String> progress) {
        return await(taskId, timeoutSeconds, true, progress);
    }

    private Task await(UUID taskId, long limitSeconds, boolean includeExecutionLog) {
        return await(taskId, limitSeconds, includeExecutionLog, output -> {});
    }

    private Task await(UUID taskId, long limitSeconds, boolean includeExecutionLog, java.util.function.Consumer<String> progress) {
        Instant deadline = Instant.now().plus(Duration.ofSeconds(limitSeconds));
        String reported = "";
        while (Instant.now().isBefore(deadline)) {
            if (includeExecutionLog) {
                // Expiration cannot depend on an authenticated agent claim: an
                // offline/unauthorized agent may never make that request.
                jdbcTemplate.update("""
                        UPDATE kf_external_kafka_tasks
                        SET status = 'FAILED', message = CASE
                          WHEN status = 'PENDING' THEN 'Java upgrade was not claimed before its deadline; check agent authentication and connectivity. No execution was confirmed.'
                          ELSE 'Java upgrade task deadline exceeded after claim; inspect Kafka runtime and recovery state before submitting another upgrade.'
                        END
                        WHERE id = ? AND command = 'JAVA_UPGRADE'
                          AND status IN ('PENDING','IN_PROGRESS') AND deadline < now()
                        """, taskId);
            }
            // A request-scoped JPA persistence context can retain the task's original
            // PENDING state while the agent reports SUCCESS in another request.
            List<Task> tasks = jdbcTemplate.query(
                    "SELECT status, log_output, error_msg FROM kf_tasks WHERE id = ? UNION ALL SELECT status, message AS log_output, message AS error_msg FROM kf_external_kafka_tasks WHERE id = ?",
                    (rs, rowNum) -> {
                        Task result = new Task();
                        result.setId(taskId);
                        result.setStatus(rs.getString("status"));
                        result.setLogOutput(rs.getString("log_output"));
                        result.setErrorMsg(rs.getString("error_msg"));
                        return result;
                    }, taskId, taskId);
            Task task = tasks.stream().findFirst()
                    .orElseThrow(() -> new RuntimeException("Agent task not found: " + taskId));
            String status = String.valueOf(task.getStatus()).toUpperCase();
            String output = task.getLogOutput();
            if (includeExecutionLog && output != null && !output.isBlank() && !output.equals(reported)) {
                progress.accept(output.startsWith(reported) ? output.substring(reported.length()) : output);
                reported = output;
            }
            if ("SUCCESS".equals(status)) return task;
            if ("FAILED".equals(status) || "CANCELLED".equals(status)) {
                String reason = task.getErrorMsg() == null || task.getErrorMsg().isBlank()
                        ? task.getLogOutput()
                        : task.getErrorMsg();
                if (includeExecutionLog && task.getLogOutput() != null && !task.getLogOutput().isBlank()
                        && !task.getLogOutput().equals(reason)) {
                    reason += "\nJava upgrade execution log:\n" + task.getLogOutput();
                }
                throw new RuntimeException("Agent task " + taskId + " failed: " + reason);
            }
            try {
                Thread.sleep(2000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException("Interrupted while waiting for agent task " + taskId, e);
            }
        }
        throw new RuntimeException("Timed out waiting for agent task " + taskId);
    }
}
