package io.translab.tantor.server.service;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.*;
import static org.mockito.Mockito.*;
import static org.mockito.ArgumentMatchers.*;
import static org.assertj.core.api.Assertions.*;
class JavaProgressClaimTest {
 @Test void progressRequiresLiveMatchingClaimAndCannotCompleteTask(){
  JdbcTemplate jdbc=mock(JdbcTemplate.class);
  ExternalKafkaManagement service=new ExternalKafkaManagement(null,null,null,jdbc,new ObjectMapper());
  UUID id=UUID.randomUUID();
  when(jdbc.update(anyString(),eq("Package verified"),eq(id),eq("agent"),eq("claim"))).thenReturn(1);
  service.progress("agent",id,Map.of("message","Package verified","claimToken","claim"));
  verify(jdbc).update(contains("command='JAVA_UPGRADE' and status='IN_PROGRESS' and deadline>now()"),eq("Package verified"),eq(id),eq("agent"),eq("claim"));
  assertThatThrownBy(()->service.progress("other",id,Map.of("message","Package verified","claimToken","wrong"))).isInstanceOf(IllegalStateException.class);
 }
}
