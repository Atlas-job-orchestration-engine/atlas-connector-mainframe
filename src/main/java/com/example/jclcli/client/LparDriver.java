package com.example.jclcli.client;

import com.example.jclcli.config.MainframeProperties.LparConfig;
import com.example.jclcli.model.JobStatusResult;

import java.io.IOException;
import java.util.List;

public interface LparDriver {

    String backendName();

    boolean isReachable(LparConfig lpar);

    JobStatusResult submitJob(LparConfig lpar, String jobName, String formattedJcl) throws IOException;

    default JobStatusResult submitDataset(LparConfig lpar, String jclDsn) throws IOException {
        throw new UnsupportedOperationException("DSN submission is only supported by z/OSMF / mvsMF driver");
    }

    JobStatusResult getJobStatus(
            LparConfig lpar,
            String jobName,
            String jobId,
            int minPrtLine,
            int maxAllowedRc) throws IOException;

    List<JobStatusResult> listJobs(LparConfig lpar, String prefix) throws IOException;

    String fetchJobOutput(LparConfig lpar, String jobName, String jobId, int minPrtLine) throws IOException;

    JobStatusResult cancelJob(LparConfig lpar, String jobName, String jobId) throws IOException;
}
