package com.example.jclcli.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.Map;

@JsonIgnoreProperties(ignoreUnknown = true)
public record JobSubmissionRequest(
        String jobName,
        String jcl,
        String template,
        Map<String, String> params,
        String message,
        @JsonProperty("wait") Boolean waitForCompletion,
        Long timeoutMs,
        Integer maxAllowedRc,
        String callbackUrl,
        String jclDsn
) {
    public JobSubmissionRequest(
            String jobName,
            String jcl,
            String template,
            Map<String, String> params,
            String message,
            Boolean waitForCompletion,
            Long timeoutMs,
            Integer maxAllowedRc) {
        this(jobName, jcl, template, params, message, waitForCompletion, timeoutMs, maxAllowedRc, null, null);
    }

    public JobSubmissionRequest(
            String jobName,
            String jcl,
            String template,
            Map<String, String> params,
            String message,
            Boolean waitForCompletion,
            Long timeoutMs,
            Integer maxAllowedRc,
            String callbackUrl) {
        this(jobName, jcl, template, params, message, waitForCompletion, timeoutMs, maxAllowedRc, callbackUrl, null);
    }
}
