package org.example.service.handlers;

import lombok.extern.slf4j.Slf4j;
import org.example.model.SagaEvent;
import org.springframework.stereotype.Component;

/**
 * The program saga runs for an already registered user (X-User-Id); the account is created by
 * registration outside this saga, so there is nothing to undo here.
 */
@Component
@Slf4j
public class UserStepHandler implements StepHandler {

    public static final String STEP = "USER";

    @Override
    public void processForward(SagaEvent event) {
        log.debug("USER step forward is no-op for saga {}", event.getSagaId());
    }

    @Override
    public void processRollback(SagaEvent event) {
        log.info("USER step created no account for saga {}, nothing to compensate", event.getSagaId());
    }

    @Override
    public boolean requiresRollbackAcknowledgement() {
        return false;
    }

    @Override
    public String getStepName() { return STEP; }
}
