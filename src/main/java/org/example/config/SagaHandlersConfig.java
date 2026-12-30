package org.example.config;

import org.example.service.handlers.NutritionStepHandler;
import org.example.service.handlers.NotificationStepHandler;
import org.example.service.handlers.StepHandler;
import org.example.service.handlers.TrainsStepHandler;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;

import java.util.List;

@Configuration
public class SagaHandlersConfig {

    @Bean
    @Primary
    public List<StepHandler> sagaStepHandlers(
            NotificationStepHandler notificationStepHandler,
            TrainsStepHandler trainsStepHandler,
            NutritionStepHandler nutritionStepHandler) {
        return List.of(
                notificationStepHandler,
                trainsStepHandler,
                nutritionStepHandler
        );
    }
}