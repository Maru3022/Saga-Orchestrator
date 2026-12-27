package org.example.service;

import org.example.model.SagaState;

public record SagaOutboxCommittedEvent(SagaState sagaState) {
}
