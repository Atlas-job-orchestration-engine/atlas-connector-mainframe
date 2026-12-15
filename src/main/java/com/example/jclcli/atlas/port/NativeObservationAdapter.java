package com.example.jclcli.atlas.port;

import com.example.jclcli.atlas.contract.TargetSnapshot;

/**
 * Isolated Atlas observation adapter port (Section 6 / Section 24).
 */
public interface NativeObservationAdapter {

    ObservationResult observe(NativeExecutionRef execution, TargetSnapshot target);

    ObservationResult normalize(NativeEvent event, TargetSnapshot target);
}
