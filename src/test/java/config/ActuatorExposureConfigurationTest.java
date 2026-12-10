package config;

import org.junit.jupiter.api.Test;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.core.io.ClassPathResource;

import static org.assertj.core.api.Assertions.assertThat;

class ActuatorExposureConfigurationTest {

    @Test
    void exposesOnlyHealthAndPrometheusWithoutHealthDetails() throws Exception {
        var propertySource = new YamlPropertySourceLoader()
                .load("application", new ClassPathResource("application.yml"))
                .get(0);

        assertThat(propertySource.getProperty("management.endpoints.web.exposure.include"))
                .isEqualTo("health,prometheus");
        assertThat(propertySource.getProperty("management.endpoint.health.show-details"))
                .isEqualTo("never");
        assertThat(propertySource.getProperty("management.endpoint.health.show-components"))
                .isEqualTo("never");
    }
}
