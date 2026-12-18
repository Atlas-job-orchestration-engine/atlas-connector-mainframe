package com.example.jclcli.atlas.persistence;

import com.example.jclcli.atlas.contract.TargetSnapshot;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * PostgreSQL repository for approved immutable target registrations and their mainframe JCL DSN mappings
 * (target_configuration.jcl_dsn).
 */
@Repository
public class TargetConfigurationRepository {

    private static final RowMapper<TargetSnapshot> ROW_MAPPER = (rs, n) -> {
        Map<String, String> nativeConfig = new LinkedHashMap<>();
        nativeConfig.put("systemRef", rs.getString("system_ref"));
        nativeConfig.put("lparRef", rs.getString("lpar_ref"));
        nativeConfig.put("lparId", rs.getString("lpar_id"));
        nativeConfig.put("jclDsn", rs.getString("jcl_dsn"));

        return new TargetSnapshot(
                rs.getInt("schema_version"),
                rs.getString("tenant_id"),
                rs.getString("application_id"),
                rs.getString("target_ref"),
                rs.getInt("target_version"),
                rs.getString("connector_type"),
                rs.getString("job_type"),
                rs.getInt("job_definition_version"),
                rs.getString("integration_strategy"),
                rs.getString("credential_ref"),
                nativeConfig,
                rs.getString("parameter_schema_ref"),
                parseCsv(rs.getString("allowed_parameter_keys")),
                parseCsv(rs.getString("required_parameter_keys")),
                rs.getString("observation_policy_ref"),
                rs.getString("exit_criteria_ref"),
                rs.getBoolean("cancellation_supported"),
                rs.getInt("max_parameters_bytes"));
    };

    private final JdbcTemplate jdbc;

    public TargetConfigurationRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public Optional<TargetSnapshot> findActiveSnapshot(String tenantId, String targetRef, int targetVersion) {
        List<TargetSnapshot> rows = jdbc.query("""
                SELECT schema_version, tenant_id, application_id, target_ref, target_version,
                       connector_type, job_type, job_definition_version, integration_strategy,
                       credential_ref, lpar_id, system_ref, lpar_ref, jcl_dsn,
                       parameter_schema_ref, allowed_parameter_keys, required_parameter_keys,
                       observation_policy_ref, exit_criteria_ref, cancellation_supported,
                       max_parameters_bytes
                FROM target_configuration
                WHERE tenant_id = ?
                  AND target_ref = ?
                  AND target_version = ?
                  AND active = TRUE
                """,
                ROW_MAPPER, tenantId, targetRef, targetVersion);
        return rows.isEmpty() ? Optional.empty() : Optional.of(rows.get(0));
    }

    public void upsert(TargetSnapshot snapshot, boolean seededDefault) {
        Map<String, String> nc = snapshot.nativeConfig() != null ? snapshot.nativeConfig() : Map.of();
        String lparId = nc.getOrDefault("lparId", "prod");
        String systemRef = nc.getOrDefault("systemRef", "TK5");
        String lparRef = nc.getOrDefault("lparRef", "LPAR-01");
        String jclDsn = nc.getOrDefault("jclDsn", "HERC01.TEST.CNTL(HELLO)");
        String allowedCsv = toCsv(snapshot.allowedParameters());
        String requiredCsv = toCsv(snapshot.requiredParameters());
        int maxBytes = snapshot.maxParameterBytes() != null ? snapshot.maxParameterBytes() : 8192;
        Timestamp now = Timestamp.from(Instant.now());

        int updated = jdbc.update("""
                UPDATE target_configuration
                SET schema_version = ?,
                    application_id = ?,
                    connector_type = ?,
                    job_type = ?,
                    job_definition_version = ?,
                    integration_strategy = ?,
                    credential_ref = ?,
                    lpar_id = ?,
                    system_ref = ?,
                    lpar_ref = ?,
                    jcl_dsn = ?,
                    parameter_schema_ref = ?,
                    allowed_parameter_keys = ?,
                    required_parameter_keys = ?,
                    observation_policy_ref = ?,
                    exit_criteria_ref = ?,
                    cancellation_supported = ?,
                    max_parameters_bytes = ?,
                    active = TRUE,
                    updated_at = ?
                WHERE tenant_id = ? AND target_ref = ? AND target_version = ?
                """,
                snapshot.schemaVersion(),
                nonNull(snapshot.applicationId(), "reconciliation"),
                snapshot.connectorType(),
                snapshot.jobType(),
                snapshot.jobDefinitionVersion(),
                nonNull(snapshot.integrationStrategy(), "AGENT"),
                nonNull(snapshot.credentialRef(), "default-cred"),
                lparId,
                systemRef,
                lparRef,
                jclDsn,
                nonNull(snapshot.parameterSchemaRef(), "mainframe-params-v1"),
                allowedCsv,
                requiredCsv,
                nonNull(snapshot.observationPolicyRef(), "mainframe-monitor-v1"),
                nonNull(snapshot.exitCriteriaRef(), "default-exit-v1"),
                snapshot.cancellationSupported(),
                maxBytes,
                now,
                snapshot.tenantId(),
                snapshot.targetRef(),
                snapshot.targetVersion());

        if (updated == 0) {
            jdbc.update("""
                    INSERT INTO target_configuration (
                        schema_version, tenant_id, application_id, target_ref, target_version,
                        connector_type, job_type, job_definition_version, integration_strategy,
                        credential_ref, lpar_id, system_ref, lpar_ref, jcl_dsn,
                        parameter_schema_ref, allowed_parameter_keys, required_parameter_keys,
                        observation_policy_ref, exit_criteria_ref, cancellation_supported,
                        max_parameters_bytes, active, seeded_default, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, TRUE, ?, ?, ?)
                    """,
                    snapshot.schemaVersion(),
                    snapshot.tenantId(),
                    nonNull(snapshot.applicationId(), "reconciliation"),
                    snapshot.targetRef(),
                    snapshot.targetVersion(),
                    snapshot.connectorType(),
                    snapshot.jobType(),
                    snapshot.jobDefinitionVersion(),
                    nonNull(snapshot.integrationStrategy(), "AGENT"),
                    nonNull(snapshot.credentialRef(), "default-cred"),
                    lparId,
                    systemRef,
                    lparRef,
                    jclDsn,
                    nonNull(snapshot.parameterSchemaRef(), "mainframe-params-v1"),
                    allowedCsv,
                    requiredCsv,
                    nonNull(snapshot.observationPolicyRef(), "mainframe-monitor-v1"),
                    nonNull(snapshot.exitCriteriaRef(), "default-exit-v1"),
                    snapshot.cancellationSupported(),
                    maxBytes,
                    seededDefault,
                    now,
                    now);
        }
    }

    public void deleteNonSeeded() {
        jdbc.update("DELETE FROM target_configuration WHERE seeded_default = FALSE");
    }

    private static List<String> parseCsv(String raw) {
        if (raw == null || raw.isBlank()) {
            return List.of();
        }
        return Arrays.stream(raw.split(","))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .toList();
    }

    private static String toCsv(List<String> keys) {
        return (keys == null || keys.isEmpty()) ? "" : String.join(",", keys);
    }

    private static String nonNull(String v, String fallback) {
        return (v == null || v.isBlank()) ? fallback : v;
    }
}
