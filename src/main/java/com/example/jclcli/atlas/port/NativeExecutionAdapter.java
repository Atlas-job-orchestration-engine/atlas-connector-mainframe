package com.example.jclcli.atlas.port;

import com.example.jclcli.atlas.contract.CapabilityDescriptor;
import com.example.jclcli.atlas.contract.ExecutionRequest;
import com.example.jclcli.atlas.contract.TargetSnapshot;

/**
 * Isolated Atlas execution adapter port (Section 6 / Section 24).
 * Implementations adapt to existing LPAR agent infrastructure without publishing Kafka directly.
 */
public interface NativeExecutionAdapter {

    CapabilityDescriptor capabilities();

    ValidationResult validate(TargetSnapshot target);

    SubmissionReceipt submit(ExecutionRequest request, TargetSnapshot target);

    ReconciliationResult reconcile(SubmissionIntent intent, TargetSnapshot target);

    ControlResult cancel(ControlRequest request, TargetSnapshot target);
}
