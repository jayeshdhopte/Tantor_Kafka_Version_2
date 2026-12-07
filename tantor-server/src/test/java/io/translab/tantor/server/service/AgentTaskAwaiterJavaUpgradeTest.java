package io.translab.tantor.server.service;

import io.translab.tantor.server.domain.Task;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.test.util.ReflectionTestUtils;
import java.util.List;
import java.util.UUID;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class AgentTaskAwaiterJavaUpgradeTest {
    @Test void javaProgressIsForwardedBeforeReturningResult() {
        JdbcTemplate jdbc = mock(JdbcTemplate.class);
        UUID id=UUID.randomUUID(); Task task=new Task();task.setStatus("SUCCESS");task.setLogOutput("Package installed\nJVM verified");
        when(jdbc.query(anyString(), org.mockito.ArgumentMatchers.<RowMapper<Task>>any(), eq(id), eq(id))).thenReturn(List.of(task));
        AgentTaskAwaiter awaiter=new AgentTaskAwaiter(jdbc);ReflectionTestUtils.setField(awaiter,"timeoutSeconds",2L);
        java.util.List<String> output=new java.util.ArrayList<>();
        assertThat(awaiter.awaitJavaUpgrade(id,output::add)).isSameAs(task);
        assertThat(output).containsExactly(task.getLogOutput());
    }
    @Test void failedJavaJobRetainsStageAndRollbackLogs() {
        JdbcTemplate jdbc = mock(JdbcTemplate.class);
        UUID id = UUID.randomUUID();
        Task task = new Task(); task.setStatus("FAILED"); task.setErrorMsg("target JVM mismatch");
        task.setLogOutput("Package verified\nService restart attempted\nPrevious Java restored");
        when(jdbc.query(anyString(), org.mockito.ArgumentMatchers.<RowMapper<Task>>any(), eq(id), eq(id))).thenReturn(List.of(task));
        AgentTaskAwaiter awaiter = new AgentTaskAwaiter(jdbc);
        ReflectionTestUtils.setField(awaiter, "timeoutSeconds", 2L);
        assertThatThrownBy(() -> awaiter.awaitJavaUpgrade(id)).hasMessageContaining("target JVM mismatch")
                .hasMessageContaining("Package verified").hasMessageContaining("Previous Java restored");
        // Other task types retain their existing error contract.
        assertThatThrownBy(() -> awaiter.await(id)).hasMessageNotContaining("Package verified");
    }

    @Test void javaWaitExpiresExternalTaskEvenWithoutAgentPolling() {
        JdbcTemplate jdbc = mock(JdbcTemplate.class);
        UUID id = UUID.randomUUID();
        Task task = new Task(); task.setStatus("FAILED");
        task.setErrorMsg("Java upgrade was not claimed before its deadline");
        when(jdbc.query(anyString(), org.mockito.ArgumentMatchers.<RowMapper<Task>>any(), eq(id), eq(id)))
                .thenReturn(List.of(task));
        AgentTaskAwaiter awaiter = new AgentTaskAwaiter(jdbc);
        ReflectionTestUtils.setField(awaiter, "timeoutSeconds", 2L);
        assertThatThrownBy(() -> awaiter.awaitJavaUpgrade(id)).hasMessageContaining("not claimed");
        verify(jdbc).update(contains("deadline < now()"), eq(id));
        clearInvocations(jdbc);
        assertThatThrownBy(() -> awaiter.await(id)).hasMessageContaining("not claimed");
        verify(jdbc, never()).update(anyString(), eq(id));
    }
}
