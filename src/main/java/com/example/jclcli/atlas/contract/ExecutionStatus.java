package com.example.jclcli.atlas.contract;

public enum ExecutionStatus {
    SUBMITTING,
    SUBMITTED,
    QUEUED,
    RUNNING,
    SUCCEEDED,
    FAILED,
    CANCELLED,
    TIMED_OUT,
    UNKNOWN;

    public boolean isTerminal() {
        return this == SUCCEEDED || this == FAILED || this == CANCELLED || this == TIMED_OUT;
    }

    public boolean isNonTerminalProgress() {
        return this == SUBMITTED || this == QUEUED || this == RUNNING;
    }
}
