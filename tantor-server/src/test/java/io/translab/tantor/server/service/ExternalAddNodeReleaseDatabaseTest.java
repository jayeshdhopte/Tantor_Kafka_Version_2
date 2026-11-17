package io.translab.tantor.server.service;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.*;
import java.util.concurrent.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.*;
import org.springframework.transaction.support.TransactionTemplate;

@EnabledIfEnvironmentVariable(
    named = "TANTOR_ADD_NODE_CHECK_URL",
    matches = "jdbc:postgresql://127\\.0\\.0\\.1:65440/.*")
class ExternalAddNodeReleaseDatabaseTest {
  static class Fixture implements AutoCloseable {
    final String schema = "phase7_external_" + UUID.randomUUID().toString().replace("-", "");
    final DriverManagerDataSource root =
        new DriverManagerDataSource(System.getenv("TANTOR_ADD_NODE_CHECK_URL"), "postgres", "");
    final DriverManagerDataSource source;
    final JdbcTemplate jdbc;
    final TransactionTemplate tx;
    final ObjectMapper mapper = new ObjectMapper().findAndRegisterModules();

    Fixture() throws Exception {
      new JdbcTemplate(root).execute("create schema " + schema);
      String url = System.getenv("TANTOR_ADD_NODE_CHECK_URL");
      source =
          new DriverManagerDataSource(
              url + (url.contains("?") ? "&" : "?") + "currentSchema=" + schema, "postgres", "");
      jdbc = new JdbcTemplate(source);
      tx = new TransactionTemplate(new DataSourceTransactionManager(source));
      try {
        ExternalControllerDatabaseTest.install(jdbc);
      } catch (Exception e) {
        close();
        throw e;
      }
    }

    void cluster(UUID id) {
      jdbc.update("insert into kf_external_clusters values(?,1,true,'CONNECTED')", id);
    }

    void candidate(String id) {
      jdbc.update("insert into kf_discovery_agents(id) values(?)", id);
    }

    UUID parent(String layout, UUID cluster, String agent) throws Exception {
      UUID id = UUID.randomUUID(), job = UUID.randomUUID();
      ExternalAddNodeAudit.actor(jdbc);
      jdbc.update(
          "insert into kf_jobs values(?,'EXTERNAL_CONTROLLER_ADDITION','IN_PROGRESS',?)",
          job.toString(),
          "cluster:" + cluster);
      if (layout.equals("BROKER")) {
        jdbc.update(
            "insert into"
                + " kf_external_broker_additions(id,cluster_id,agent_id,job_id,request_key,request_digest,preview_id,node_id,plan)"
                + " values(?,?,?,?,?,?,?,2,'{}')",
            id,
            cluster,
            agent,
            job.toString(),
            "request_" + id,
            "a".repeat(64),
            UUID.randomUUID());
      } else {
        var nativePlan =
            layout.equals("SEPARATE")
                ? ExternalSeparateProcessTest.frozen()
                : ExternalControllerRecoveryTest.frozen();
        jdbc.update(
            "insert into"
                + " kf_external_controller_previews(id,cluster_id,agent_id,request,context_hash,binding_hash,common_request,plan,plan_digest,expires_at)"
                + " values(?,?,?,'{}',?,?,'{}',?,?,clock_timestamp()+interval '120 seconds')",
            id,
            cluster,
            agent,
            "a".repeat(64),
            "b".repeat(64),
            nativePlan.raw(),
            nativePlan.digest());
        jdbc.update(
            "insert into"
                + " kf_external_controller_operations(id,cluster_id,agent_id,node_id,job_id,request_key,request_digest,broker_node_id)"
                + " values(?,?,?,102,?,?,?,?)",
            id,
            cluster,
            agent,
            job.toString(),
            "request_" + id,
            "a".repeat(64),
            layout.equals("SEPARATE") ? 2 : null);
      }
      return id;
    }

    public void close() {
      if (!schema.matches("phase7_external_[a-f0-9]{32}"))
        throw new IllegalStateException("Unowned schema");
      new JdbcTemplate(root).execute("drop schema " + schema + " cascade");
    }
  }

  @ParameterizedTest
  @CsvSource({"BROKER,CONTROLLER,false", "CONTROLLER,SEPARATE,false", "SEPARATE,BROKER,true"})
  void concurrentParentsCannotShareAClusterOrCandidate(
      String first, String second, boolean differentClusters) throws Exception {
    try (var f = new Fixture()) {
      UUID cluster = UUID.randomUUID(), other = differentClusters ? UUID.randomUUID() : cluster;
      f.cluster(cluster);
      if (differentClusters) f.cluster(other);
      f.candidate("candidate");
      var inserted = new CountDownLatch(1);
      var attempted = new CountDownLatch(1);
      ExecutorService pool = Executors.newFixedThreadPool(2);
      try {
        var winner =
            pool.submit(
                () ->
                    f.tx.execute(
                        status -> {
                          try {
                            UUID id = f.parent(first, cluster, "candidate");
                            inserted.countDown();
                            if (!attempted.await(5, TimeUnit.SECONDS))
                              throw new IllegalStateException("Second request did not start");
                            return id;
                          } catch (Exception e) {
                            throw new RuntimeException(e);
                          }
                        }));
        var loser =
            pool.submit(
                () -> {
                  assertTrue(inserted.await(5, TimeUnit.SECONDS));
                  attempted.countDown();
                  assertThrows(
                      org.springframework.dao.DataAccessException.class,
                      () ->
                          f.tx.executeWithoutResult(
                              status -> {
                                try {
                                  f.jdbc.execute("set local lock_timeout='3s'");
                                  f.parent(second, other, "candidate");
                                } catch (RuntimeException e) {
                                  throw e;
                                } catch (Exception e) {
                                  throw new RuntimeException(e);
                                }
                              }));
                  return true;
                });
        UUID id = winner.get(10, TimeUnit.SECONDS);
        assertTrue(loser.get(10, TimeUnit.SECONDS));
        assertEquals(
            1,
            f.jdbc.queryForObject(
                "select count(*) from kf_external_add_node_owners", Integer.class));
        assertEquals(1, f.jdbc.queryForObject("select count(*) from kf_jobs", Integer.class));
        assertEquals(
            first.equals("SEPARATE") ? 4 : 3,
            f.jdbc.queryForObject(
                "select count(*) from kf_external_add_node_resources where operation_id=?",
                Integer.class,
                id));
        assertEquals(1, f.jdbc.queryForObject("select count(*) from kf_audit_logs", Integer.class));
      } finally {
        pool.shutdownNow();
      }
    }
  }

  @Test
  void lifecycleAuditsAreAtomicSanitizedIdempotentAndKeepTheRequester() throws Exception {
    try (var f = new Fixture()) {
      UUID cluster = UUID.randomUUID();
      f.cluster(cluster);
      f.candidate("candidate");
      var auth =
          new org.springframework.security.authentication.UsernamePasswordAuthenticationToken(
              "operator", null, List.of());
      org.springframework.security.core.context.SecurityContextHolder.getContext()
          .setAuthentication(auth);
      UUID id;
      try {
        id =
            f.tx.execute(
                status -> {
                  try {
                    return f.parent("SEPARATE", cluster, "candidate");
                  } catch (Exception e) {
                    throw new RuntimeException(e);
                  }
                });
      } finally {
        org.springframework.security.core.context.SecurityContextHolder.clearContext();
      }
      assertEquals(
          "operator",
          f.jdbc.queryForObject(
              "select requested_by from kf_external_controller_operations where id=?",
              String.class,
              id));
      assertEquals(
          "operator", f.jdbc.queryForObject("select created_by from kf_audit_logs", String.class));
      f.tx.executeWithoutResult(
          status -> {
            f.jdbc.update(
                "update kf_external_controller_operations set state='RECOVERY_REQUIRED' where id=?",
                id);
            f.jdbc.update(
                "update kf_external_controller_operations set state='RECOVERY_REQUIRED' where id=?",
                id);
          });
      assertEquals(2, f.jdbc.queryForObject("select count(*) from kf_audit_logs", Integer.class));
      f.tx.executeWithoutResult(
          status -> {
            status.setRollbackOnly();
            f.jdbc.update(
                "update kf_external_controller_operations set state='SUCCEEDED' where id=?", id);
          });
      assertEquals(
          0,
          f.jdbc.queryForObject(
              "select count(*) from kf_audit_logs where action='EXTERNAL_ADD_NODE_VERIFIED'",
              Integer.class));
      f.tx.executeWithoutResult(
          status -> {
            f.jdbc.queryForObject(
                "select set_config('tantor.external_add_node_actor','recovery-operator',true)",
                String.class);
            f.jdbc.update(
                "update kf_external_controller_operations set"
                    + " state='RECONCILING',resume_generation=resume_generation+1 where id=?",
                id);
          });
      f.tx.executeWithoutResult(
          status ->
              f.jdbc.update(
                  "update kf_external_controller_operations set state='SUCCEEDED' where id=?", id));
      f.tx.executeWithoutResult(
          status ->
              f.jdbc.update(
                  "update kf_external_controller_operations set updated_at=clock_timestamp() where"
                      + " id=?",
                  id));
      assertEquals(4, f.jdbc.queryForObject("select count(*) from kf_audit_logs", Integer.class));
      assertEquals(
          4,
          f.jdbc.queryForObject(
              "select count(*) from kf_audit_logs where resource_id=? and"
                  + " resource_type='EXTERNAL_ADD_NODE'",
              Integer.class,
              id.toString()));
      assertEquals(
          "recovery-operator",
          f.jdbc.queryForObject(
              "select created_by from kf_audit_logs where"
                  + " action='EXTERNAL_ADD_NODE_RESUME_REQUESTED'",
              String.class));
      assertEquals(
          "operator",
          f.jdbc.queryForObject(
              "select created_by from kf_audit_logs where action='EXTERNAL_ADD_NODE_VERIFIED'",
              String.class));
      String details =
          f.jdbc.queryForObject(
              "select details::text from kf_audit_logs where action='EXTERNAL_ADD_NODE_VERIFIED'",
              String.class);
      assertTrue(details.contains("SEPARATE"));
      assertFalse(details.contains("parameters"));
      assertFalse(details.contains("password"));
      assertFalse(details.contains("configPath"));
      assertEquals(
          2,
          f.jdbc.queryForObject(
              "select count(*) from kf_external_add_node_resources where permanent",
              Integer.class));
    }
  }
}
