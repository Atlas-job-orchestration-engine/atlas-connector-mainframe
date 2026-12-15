package com.example.jclcli.model;

import java.time.Instant;

public record JobStatusResult(
        String lparId,
        String backendUsed,
        String trackingId,
        String jobName,
        String jobId,
        JobLifecycleState state,
        String retcode,
        boolean success,
        String failureCode,
        Instant submittedAt,
        Instant updatedAt,
        String summary,
        String output
) {
    public JobStatusResult withOutput(String newOutput) {
        return new JobStatusResult(
                lparId, backendUsed, trackingId, jobName, jobId,
                state, retcode, success, failureCode,
                submittedAt, updatedAt, summary, newOutput);
    }

    public JobStatusResult withTrackingId(String newTrackingId) {
        return new JobStatusResult(
                lparId, backendUsed, newTrackingId, jobName, jobId,
                state, retcode, success, failureCode,
                submittedAt, updatedAt, summary, output);
    }
}
