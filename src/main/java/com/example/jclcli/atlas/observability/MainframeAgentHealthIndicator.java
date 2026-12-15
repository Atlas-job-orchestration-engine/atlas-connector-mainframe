package com.example.jclcli.atlas.observability;

import com.example.jclcli.atlas.integration.ExistingLparAgentAdapter;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;
import org.springframework.stereotype.Component;

/**
 * Exposes connector & LPAR agent connectivity health independently of batch job outcomes (Section 27).
 */
@Component("mainframeAgentHealth")
public class MainframeAgentHealthIndicator implements HealthIndicator {

    private final ExistingLparAgentAdapter adapter;

    public MainframeAgentHealthIndicator(ExistingLparAgentAdapter adapter) {
        this.adapter = adapter;
    }

    @Override
    public Health health() {
        boolean agentReachable = adapter.isAnyLparAgentReachable();
        return Health.up()
                .withDetail("connector", "MAINFRAME")
                .withDetail("existingLparAgentReachable", agentReachable)
                .withDetail("note", "Connector availability is independent of batch job outcomes")
                .build();
    }
}
