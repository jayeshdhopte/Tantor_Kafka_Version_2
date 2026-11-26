package io.translab.tantor.server.web;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.translab.tantor.server.service.AgentProducerObservations;
import jakarta.servlet.http.HttpServletRequest;
import lombok.RequiredArgsConstructor;
import org.springframework.http.CacheControl;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequiredArgsConstructor
public class AgentProducerObservationsController {
    private final AgentProducerObservations observations;
    private final ClusterLiveLogsController authentication;
    private final ObjectMapper mapper;

    @GetMapping("/api/v1/agents/{host}/producer-observations")
    public ResponseEntity<?> sources(@PathVariable String host,
            @RequestHeader(value = "X-Tantor-Log-Token", defaultValue = "") String token) {
        if (!authentication.authorized(host, token)) return ResponseEntity.status(401).build();
        return ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(observations.sources(host));
    }

    @PostMapping("/api/v1/agents/{host}/producer-observations")
    public ResponseEntity<Void> report(@PathVariable String host,
            @RequestHeader(value = "X-Tantor-Log-Token", defaultValue = "") String token,
            HttpServletRequest request) throws java.io.IOException {
        if (!authentication.authorized(host, token)) return ResponseEntity.status(401).build();
        byte[] raw = request.getInputStream().readNBytes(512 * 1024 + 1);
        if (raw.length > 512 * 1024) return ResponseEntity.status(413).build();
        try {
            observations.accept(host, mapper.readValue(raw, AgentProducerObservations.Report.class));
        } catch (com.fasterxml.jackson.core.JsonProcessingException invalidReport) {
            return ResponseEntity.badRequest().build();
        }
        return ResponseEntity.noContent().build();
    }
}
