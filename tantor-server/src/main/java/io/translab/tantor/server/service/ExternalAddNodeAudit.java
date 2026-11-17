package io.translab.tantor.server.service;

import io.translab.tantor.server.security.SecurityUtils;
import org.springframework.jdbc.core.JdbcTemplate;

/** Captures the authenticated initiator in the existing operation transaction, never in a task. */
final class ExternalAddNodeAudit {
  private ExternalAddNodeAudit() {}

  static void actor(JdbcTemplate jdbc) {
    String actor = SecurityUtils.getCurrentUsername().replaceAll("\\p{Cntrl}", "");
    if (actor.isBlank()) actor = "system";
    jdbc.queryForObject(
        "select set_config('tantor.external_add_node_actor',?,true)",
        String.class,
        actor.substring(0, Math.min(128, actor.length())));
  }
}
