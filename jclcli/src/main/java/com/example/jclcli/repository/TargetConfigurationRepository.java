package com.example.jclcli.repository;

import com.example.jclcli.model.JobTarget;
import com.example.jclcli.model.LparConnection;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.Optional;

@Repository
public class TargetConfigurationRepository {

    private static final RowMapper<JobTarget> ROW_MAPPER = (rs, rowNum) -> new JobTarget(
            rs.getString("tenant_id"),
            rs.getString("application_id"),
            rs.getString("target_ref"),
            rs.getInt("target_version"),
            rs.getInt("job_definition_version"),
            rs.getString("lpar_id"),
            rs.getString("system_ref"),
            rs.getString("jcl_dsn"),
            rs.getInt("max_allowed_rc"));



    private static final RowMapper<LparConnection> LPAR_MAPPER = (rs, rowNum) -> new LparConnection(
            rs.getString("lpar_id"),
            rs.getString("lpar_name"),
            rs.getString("sid"),
            rs.getString("agent_url"),
            rs.getString("agent_type"),
            rs.getString("auth_mode"),
            rs.getString("client_cert_ref"),
            rs.getString("ca_trust_ref"),
            rs.getInt("connect_timeout_ms"),
            rs.getInt("request_timeout_ms"));

    public record Route(JobTarget target, LparConnection lpar) {}

    private final JdbcTemplate jdbc;

    public TargetConfigurationRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public Optional<Route> findActive(String tenantId, String targetRef, int targetVersion) {
        if (tenantId == null || targetRef == null || targetVersion <= 0) {
            return Optional.empty();
        }
        List<Route> rows = jdbc.query("""
                SELECT tenant_id, application_id, target_ref, target_version,
                       job_definition_version, t.lpar_id, system_ref, jcl_dsn, max_allowed_rc,
                       lpar_name, sid, agent_url, agent_type, auth_mode, client_cert_ref, ca_trust_ref,
                       connect_timeout_ms, request_timeout_ms
                FROM target_configuration t JOIN lpar_connection l ON l.lpar_id = t.lpar_id
                WHERE tenant_id = ?
                  AND target_ref = ?
                  AND target_version = ?
                  AND t.active = TRUE AND l.active = TRUE
                """,
                (rs, i) -> new Route(ROW_MAPPER.mapRow(rs, i), LPAR_MAPPER.mapRow(rs, i)),
                tenantId, targetRef, targetVersion);
        if (rows.size() > 1) throw new IllegalStateException("Ambiguous route");
        return rows.isEmpty() ? Optional.empty() : Optional.of(rows.get(0));
    }
}
