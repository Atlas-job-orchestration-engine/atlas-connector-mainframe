package com.example.jclcli.controller;

import com.example.jclcli.model.LparAgentEvent;
import com.example.jclcli.service.LparOrchestratorService;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

/**
 * Receives push callbacks directly from the in-MVS LPARAGNT task inside each TK5 LPAR.
 */
@RestController
@RequestMapping("/internal/lpars")
public class LparAgentCallbackController {

    private final LparOrchestratorService orchestrator;

    public LparAgentCallbackController(LparOrchestratorService orchestrator) {
        this.orchestrator = orchestrator;
    }

    @PostMapping("/{lparId}/events")
    public ResponseEntity<Map<String, Object>> receiveAgentEvent(
            @PathVariable String lparId,
            @RequestBody LparAgentEvent event) {
        boolean matched = orchestrator.handleAgentEvent(lparId, event);
        return ResponseEntity.ok(Map.of(
                "accepted", true,
                "lparId", lparId,
                "matchedJob", matched));
    }
}
