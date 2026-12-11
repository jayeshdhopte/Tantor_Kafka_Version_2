package io.translab.tantor.server.web;

import io.translab.tantor.server.service.JavaUpgradeJobHandler;
import io.translab.tantor.server.service.JavaUpgradePreviewService;
import io.translab.tantor.server.util.RoleAuthenticationUtil;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;
import java.util.UUID;

@RestController
@RequestMapping("/api/v1/ui/clusters")
@RequiredArgsConstructor
public class JavaUpgradeController {
    private final JavaUpgradeJobHandler upgrade;
    private final RoleAuthenticationUtil permissions;
    private final JavaUpgradePreviewService previews;

    public record Request(UUID artifactId, String version, List<String> hostIds, UUID previewId) {
        public Request(UUID artifactId,String version,List<String> hostIds){this(artifactId,version,hostIds,null);}
    }

    @PostMapping("/{clusterId}/java-upgrade/preview")
    public ResponseEntity<?> preview(@PathVariable UUID clusterId,@RequestBody Request request,
            @RequestHeader(value="Authorization",required=false)String authorization){
        if(!permissions.canAccess(authorization,RoleAuthenticationUtil.ROLLING_RESTART)||!permissions.canAccess(authorization,RoleAuthenticationUtil.PARCEL_ACTION))return ResponseEntity.status(HttpStatus.FORBIDDEN).body(Map.of("error","Java upgrade requires parcel and restart permissions."));
        try{return ResponseEntity.ok(previews.preview(permissions.extractUsername(authorization),clusterId,request.artifactId(),request.version(),request.hostIds()));}
        catch(IllegalArgumentException|IllegalStateException ex){return ResponseEntity.badRequest().body(Map.of("error",ex.getMessage()));}
    }

    @PostMapping("/{clusterId}/java-upgrade")
    public ResponseEntity<Map<String, String>> schedule(
            @PathVariable UUID clusterId, @RequestBody Request request,
            @RequestHeader(value = "Authorization", required = false) String authorization) {
        if (!permissions.canAccess(authorization, RoleAuthenticationUtil.ROLLING_RESTART)
                || !permissions.canAccess(authorization, RoleAuthenticationUtil.PARCEL_ACTION)) {
            return ResponseEntity.status(HttpStatus.FORBIDDEN).body(Map.of("error", "Java upgrade requires parcel and restart permissions."));
        }
        try {
            UUID jobId = previews.confirm(permissions.extractUsername(authorization),request.previewId(),clusterId, request.artifactId(), request.version(), request.hostIds());
            return ResponseEntity.accepted().body(Map.of("jobId", jobId.toString()));
        } catch (IllegalArgumentException | IllegalStateException ex) {
            return ResponseEntity.badRequest().body(Map.of("error", ex.getMessage()));
        }
    }
}
