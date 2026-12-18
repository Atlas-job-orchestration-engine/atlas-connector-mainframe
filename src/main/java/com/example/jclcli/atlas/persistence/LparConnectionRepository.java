package com.example.jclcli.atlas.persistence;

import com.example.jclcli.config.MainframeProperties;
import com.example.jclcli.config.MainframeProperties.LparConfig;
import com.example.jclcli.config.MainframeProperties.TlsConfig;
import com.example.jclcli.model.LparBackendMode;
import com.example.jclcli.model.LparWaitMode;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.Locale;
import java.util.Optional;

/**
 * PostgreSQL repository for active LPAR agent connection endpoints (lpar_connection).
 * No credentials are stored in the database; mTLS client certificates are attached from MainframeProperties.TlsConfig.
 */
@Repository
public class LparConnectionRepository {

    private final JdbcTemplate jdbc;
    private final MainframeProperties properties;

    public LparConnectionRepository(JdbcTemplate jdbc, MainframeProperties properties) {
        this.jdbc = jdbc;
        this.properties = properties;
    }

    public List<LparConfig> findAllActive() {
        return jdbc.query("""
                SELECT lpar_id, lpar_name, sid, agent_url, auth_mode
                FROM lpar_connection
                WHERE active = TRUE
                ORDER BY lpar_id
                """, rowMapper());
    }

    public Optional<LparConfig> findActiveById(String lparId) {
        if (lparId == null || lparId.isBlank()) {
            return Optional.empty();
        }
        List<LparConfig> rows = jdbc.query("""
                SELECT lpar_id, lpar_name, sid, agent_url, auth_mode
                FROM lpar_connection
                WHERE LOWER(lpar_id) = ?
                  AND active = TRUE
                """, rowMapper(), lparId.trim().toLowerCase(Locale.ROOT));
        return rows.isEmpty() ? Optional.empty() : Optional.of(rows.get(0));
    }

    private RowMapper<LparConfig> rowMapper() {
        return (rs, rowNum) -> {
            LparConfig cfg = new LparConfig();
            cfg.setId(rs.getString("lpar_id").trim().toLowerCase(Locale.ROOT));
            cfg.setLparName(rs.getString("lpar_name"));
            cfg.setSid(rs.getString("sid"));
            String authMode = rs.getString("auth_mode");
            cfg.setMode(LparBackendMode.MVSMF);
            cfg.setWaitMode("ZOS_AGENT".equalsIgnoreCase(authMode) ? LparWaitMode.POLL : LparWaitMode.PUSH);
            cfg.setMvsmfUrl(rs.getString("agent_url"));
            cfg.setMvsmfAuthMode(authMode);
            cfg.setMvsmfUser(properties != null && properties.getMvsmfUser() != null ? properties.getMvsmfUser() : "");
            cfg.setMvsmfPassword(properties != null && properties.getMvsmfPassword() != null ? properties.getMvsmfPassword() : "");

            TlsConfig tls = properties != null ? properties.getTls() : null;
            if (tls != null) {
                cfg.setMvsmfKeystorePath(tls.getKeystorePath());
                cfg.setMvsmfKeystorePassword(tls.getKeystorePassword());
                cfg.setMvsmfKeystoreType(tls.getKeystoreType());
                cfg.setMvsmfTruststorePath(tls.getTruststorePath());
                cfg.setMvsmfTruststorePassword(tls.getTruststorePassword());
                cfg.setMvsmfTruststoreType(tls.getTruststoreType());
            }
            return cfg;
        };
    }
}
