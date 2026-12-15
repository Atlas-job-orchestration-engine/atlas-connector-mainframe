package com.example.jclcli.atlas.api;

import com.example.jclcli.atlas.contract.CapabilityDescriptor;
import com.example.jclcli.atlas.port.NativeExecutionAdapter;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Exposes machine-readable connector capabilities (Section 29).
 */
@RestController
@RequestMapping("/api/atlas")
public class AtlasCapabilitiesController {

    private final NativeExecutionAdapter executionAdapter;

    public AtlasCapabilitiesController(NativeExecutionAdapter executionAdapter) {
        this.executionAdapter = executionAdapter;
    }

    @GetMapping("/capabilities")
    public CapabilityDescriptor getCapabilities() {
        return executionAdapter.capabilities();
    }
}
