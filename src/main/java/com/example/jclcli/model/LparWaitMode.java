package com.example.jclcli.model;

/**
 * Controls how the external connector learns that a submitted job terminated on an LPAR.
 */
public enum LparWaitMode {
    /** Passively wait for push callbacks from the in-MVS LPARAGNT task (zero polling). */
    PUSH,
    /** Periodically poll mvsMF / Hercules spool until terminal state. */
    POLL,
    /** Use PUSH when LPARAGNT has registered/heartbeated on the LPAR, otherwise fall back to POLL. */
    AUTO
}
