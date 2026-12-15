package com.example.jclcli.model;

public enum JobLifecycleState {
    SUBMITTED,
    INPUT,
    ACTIVE,
    OUTPUT,
    SUCCEEDED,
    FAILED,
    CANCELLED,
    UNKNOWN;

    public boolean isTerminal() {
        return this == SUCCEEDED || this == FAILED || this == CANCELLED;
    }
}
