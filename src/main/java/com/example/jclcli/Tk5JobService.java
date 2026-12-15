// Tk5JobService.java
package com.example.jclcli;

import com.example.jclcli.model.JobStatusResult;
import com.example.jclcli.model.JobSubmissionRequest;
import com.example.jclcli.service.LparOrchestratorService;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.util.List;

/**
 * Backward-compatible facade over {@link LparOrchestratorService} targeting the default LPAR.
 */
@Service
public class Tk5JobService {

    private final LparOrchestratorService orchestrator;

    public Tk5JobService(LparOrchestratorService orchestrator) {
        this.orchestrator = orchestrator;
    }

    public String createAndSubmitJob(String rawJobName, String message) throws IOException {
        try {
            JobStatusResult result = orchestrator.submitJob(
                    null,
                    new JobSubmissionRequest(rawJobName, null, null, null, message, false, null, null));
            return result.jobName();
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while submitting job", ex);
        }
    }

    public String submitAndWaitForCompletion(
            String rawJobName,
            String message,
            long timeoutMs,
            long pollIntervalMs) throws IOException, InterruptedException {
        JobStatusResult initial = orchestrator.submitJob(
                null,
                new JobSubmissionRequest(rawJobName, null, null, null, message, false, timeoutMs, null));
        JobStatusResult done = orchestrator.waitForCompletion(
                initial.lparId(), initial.trackingId(), timeoutMs, pollIntervalMs);
        if (!done.success()) {
            throw new IOException("Mainframe job " + done.jobName() + " failed: "
                    + done.retcode() + " (" + done.summary() + ")");
        }
        return done.output() != null ? done.output() : "";
    }

    public List<String> listAllJobs() throws IOException {
        List<JobStatusResult> jobs = orchestrator.listJobs(null, "*");
        if (jobs.isEmpty()) {
            return List.of("No jobs found on default LPAR");
        }
        return jobs.stream()
                .map(j -> String.format("%-8s | %-8s | %-10s | %s",
                        j.jobId() != null ? j.jobId() : "-",
                        j.jobName(),
                        j.state(),
                        j.retcode() != null ? j.retcode() : (j.summary() != null ? j.summary() : "")))
                .toList();
    }

    public String fetchLatestJobOutput(String rawJobName) throws IOException {
        return orchestrator.fetchJobOutput(null, rawJobName);
    }
}
