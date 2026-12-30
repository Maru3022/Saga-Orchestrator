package org.example.config;

import org.example.service.handlers.NutritionStepHandler;
import org.example.service.handlers.NotificationStepHandler;
import org.example.service.handlers.StepHandler;
import org.example.service.handlers.TrainsStepHandler;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;

class SagaHandlersConfigTest {

    @Test
    void genericSagaStartsWithFirstExecutableStep() {
        NotificationStepHandler notification = mock(NotificationStepHandler.class);
        TrainsStepHandler trains = mock(TrainsStepHandler.class);
        NutritionStepHandler nutrition = mock(NutritionStepHandler.class);

        List<StepHandler> handlers = new SagaHandlersConfig()
                .sagaStepHandlers(notification, trains, nutrition);

        assertEquals(List.of(notification, trains, nutrition), handlers);
    }
}
