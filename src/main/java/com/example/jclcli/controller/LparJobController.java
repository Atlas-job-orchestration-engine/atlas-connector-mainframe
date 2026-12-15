package com.example.jclcli.controller;

import com.example.jclcli.model.ConsoleCommandResult;
import com.example.jclcli.model.JobStatusResult;
import com.example.jclcli.model.JobSubmissionRequest;
import com.example.jclcli.model.LparHealthStatus;
import com.example.jclcli.service.LparOrchestratorService;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.io.IOException;
import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api/lpars")
public class LparJobController {

    private final LparOrchestratorService orchestrator;

    public LparJobController(LparOrchestratorService orchestrator) {
        this.orchestrator = orchestrator;
    }

    @GetMapping
    public List<LparHealthStatus> listLpars() {
        return orchestrator.listLparHealth();
    }

    @GetMapping("/{lparId}/health")
    public LparHealthStatus lparHealth(@PathVariable String lparId) {
        return orchestrator.checkLparHealth(lparId);
    }

    @PostMapping("/{lparId}/jobs")
    public ResponseEntity<JobStatusResult> submitJob(
            @PathVariable String lparId,
            @RequestBody JobSubmissionRequest request) throws IOException, InterruptedException {
        if (isBlank(request.jcl()) && isBlank(request.template())
                && isBlank(request.message()) && isBlank(request.jobName())) {
            throw new IllegalArgumentException("Provide at least one of jcl, template, jobName, or message");
        }
        JobStatusResult result = orchestrator.submitJob(lparId, request);
        HttpStatus status = Boolean.TRUE.equals(request.waitForCompletion()) ? HttpStatus.OK : HttpStatus.ACCEPTED;
        return ResponseEntity.status(status).body(result);
    }

    @PostMapping(value = "/{lparId}/jobs/raw", consumes = MediaType.TEXT_PLAIN_VALUE)
    public ResponseEntity<JobStatusResult> submitRawJcl(
            @PathVariable String lparId,
            @RequestBody String rawJcl,
            @RequestParam(defaultValue = "false") boolean wait,
            @RequestParam(required = false) Long timeoutMs,
            @RequestParam(required = false) String callbackUrl) throws IOException, InterruptedException {
        JobSubmissionRequest req = new JobSubmissionRequest(
                null, rawJcl, null, null, null, wait, timeoutMs, null, callbackUrl);
        JobStatusResult result = orchestrator.submitJob(lparId, req);
        HttpStatus status = wait ? HttpStatus.OK : HttpStatus.ACCEPTED;
        return ResponseEntity.status(status).body(result);
    }

    @GetMapping("/{lparId}/jobs")
    public List<JobStatusResult> listJobs(
            @PathVariable String lparId,
            @RequestParam(required = false, defaultValue = "*") String prefix) throws IOException {
        return orchestrator.listJobs(lparId, prefix);
    }

    @GetMapping("/{lparId}/jobs/{idOrJobName}")
    public JobStatusResult getJobStatus(
            @PathVariable String lparId,
            @PathVariable String idOrJobName,
            @RequestParam(defaultValue = "false") boolean includeOutput) throws IOException {
        return orchestrator.getJobStatus(lparId, idOrJobName, includeOutput);
    }

    @GetMapping(value = "/{lparId}/jobs/{idOrJobName}/output", produces = MediaType.TEXT_PLAIN_VALUE)
    public String getJobOutput(
            @PathVariable String lparId,
            @PathVariable String idOrJobName) throws IOException {
        return orchestrator.fetchJobOutput(lparId, idOrJobName);
    }

    @PostMapping("/{lparId}/jobs/{jobName}/{jobId}/cancel")
    public JobStatusResult cancelJob(
            @PathVariable String lparId,
            @PathVariable String jobName,
            @PathVariable String jobId) throws IOException {
        return orchestrator.cancelJob(lparId, jobName, jobId);
    }

    @PostMapping("/{lparId}/console")
    public ConsoleCommandResult runConsole(
            @PathVariable String lparId,
            @RequestBody ConsoleRequest request) throws IOException {
        return orchestrator.executeConsoleCommand(lparId, request.command());
    }

    @ExceptionHandler({IllegalArgumentException.class, HttpMessageNotReadableException.class})
    public ResponseEntity<Map<String, String>> handleBadRequest(Exception ex) {
        return ResponseEntity.badRequest().body(Map.of("error", ex.getMessage() != null ? ex.getMessage() : "Bad request"));
    }

    @ExceptionHandler(IOException.class)
    public ResponseEntity<Map<String, String>> handleIoError(IOException ex) {
        return ResponseEntity.status(HttpStatus.BAD_GATEWAY).body(Map.of("error", ex.getMessage()));
    }

    private static boolean isBlank(String value) {
        return value == null || value.isBlank();
    }

    public record ConsoleRequest(String command) {
    }
}
