package org.example.service.handlers;

import org.example.model.SagaEvent;

public interface StepHandler {

    void processForward(SagaEvent event);
    void processRollback(SagaEvent event);

    /**
     * Returns false for local no-op steps that require no asynchronous acknowledgement.
     */
    default boolean requiresRollbackAcknowledgement() {
        return true;
    }

    String getStepName();
}
