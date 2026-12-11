package io.translab.tantor.server.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import java.util.*;
import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

class JavaUpgradePreviewServiceTest {
 @Test void confirmationIsBoundToActorSelectionAndCannotBeReplayed()throws Exception{
  var handler=mock(JavaUpgradeJobHandler.class);var service=new JavaUpgradePreviewService(handler);
  UUID cluster=UUID.randomUUID(),artifact=UUID.randomUUID(),job=UUID.randomUUID();
  var plan=new ObjectMapper().readTree("{\"mode\":\"KAFKA_ONLY\",\"fingerprint\":\""+"a".repeat(64)+"\"}");
  when(handler.assess(cluster,artifact,List.of("host"),"21.0.13")).thenReturn(Map.of("host",plan));
  when(handler.scheduleConfirmed(eq(cluster),eq(artifact),eq(List.of("host")),eq("21.0.13"),anyMap())).thenReturn(job);
  var preview=service.preview("bikram",cluster,artifact,"21.0.13",List.of("host"));
  verify(handler,never()).scheduleConfirmed(any(),any(),anyList(),anyString(),anyMap());
  assertThatThrownBy(()->service.confirm("other",preview.previewId(),cluster,artifact,"21.0.13",List.of("host"))).hasMessageContaining("Selection differs");
  assertThatThrownBy(()->service.confirm("bikram",preview.previewId(),cluster,artifact,"21.0.14",List.of("host"))).hasMessageContaining("Selection differs");
  assertThat(service.confirm("bikram",preview.previewId(),cluster,artifact,"21.0.13",List.of("host"))).isEqualTo(job);
  verify(handler).scheduleConfirmed(cluster,artifact,List.of("host"),"21.0.13",Map.of("host",new JavaUpgradeJobHandler.Approval("KAFKA_ONLY","a".repeat(64))));
  assertThatThrownBy(()->service.confirm("bikram",preview.previewId(),cluster,artifact,"21.0.13",List.of("host"))).hasMessageContaining("missing or expired");
 }
 @Test void missingPreviewCannotSchedule(){
  var handler=mock(JavaUpgradeJobHandler.class);var service=new JavaUpgradePreviewService(handler);
  assertThatThrownBy(()->service.confirm("bikram",null,UUID.randomUUID(),UUID.randomUUID(),"21.0.13",List.of("host"))).isInstanceOf(IllegalArgumentException.class);
  verifyNoInteractions(handler);
 }
 @Test void expiredPreviewCannotSchedule()throws Exception{
  var handler=mock(JavaUpgradeJobHandler.class);var service=spy(new JavaUpgradePreviewService(handler));
  UUID cluster=UUID.randomUUID(),artifact=UUID.randomUUID();
  var plan=new ObjectMapper().readTree("{\"mode\":\"SYSTEM_LEVEL\",\"fingerprint\":\""+"a".repeat(64)+"\"}");
  when(handler.assess(cluster,artifact,List.of("host"),"21.0.13")).thenReturn(Map.of("host",plan));
  var preview=service.preview("bikram",cluster,artifact,"21.0.13",List.of("host"));
  doReturn(preview.expiresAt().plusSeconds(1)).when(service).now();
  assertThatThrownBy(()->service.confirm("bikram",preview.previewId(),cluster,artifact,"21.0.13",List.of("host"))).hasMessageContaining("expired");
  verify(handler,never()).scheduleConfirmed(any(),any(),anyList(),anyString(),anyMap());
 }
}
