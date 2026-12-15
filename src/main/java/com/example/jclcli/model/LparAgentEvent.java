package com.example.jclcli.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

/**
 * Push notification payload emitted directly from inside an MVS LPAR by LPARAGNT.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record LparAgentEvent(
        String eventType,
        String lparId,
        String sid,
        String jobName,
        String jobId,
        String status,
        String retcode,
        String failureCode,
        String detail
) {
}
