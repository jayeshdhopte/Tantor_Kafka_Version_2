package io.translab.tantor.server.repository;

import io.translab.tantor.server.domain.Host;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.Optional;

@Repository
public interface HostRepository extends JpaRepository<Host, String> {
    @org.springframework.data.jpa.repository.Lock(jakarta.persistence.LockModeType.PESSIMISTIC_WRITE)
    @org.springframework.data.jpa.repository.Query("select h from Host h where h.id = :hostId")
    Optional<Host> lockForPackageStaging(@org.springframework.data.repository.query.Param("hostId") String hostId);

    Optional<Host> findFirstByHostnameAndAgentVersion(String hostname, String agentVersion);
}
