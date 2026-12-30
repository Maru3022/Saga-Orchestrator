package config;

import org.example.config.GatewayTrustFilter;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockFilterChain;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

class GatewayTrustFilterTest {
    @Test
    void rejectsForgedIdentityFromDirectRequest() throws Exception {
        var request = new MockHttpServletRequest("GET", "/api/saga/status");
        request.addHeader("X-User-Id", "victim");
        var response = new MockHttpServletResponse();

        new GatewayTrustFilter("gateway-secret").doFilter(request, response, new MockFilterChain());

        assertEquals(403, response.getStatus());
    }

    @Test
    void rejectsAnonymousDirectApiRequestWithoutGatewaySecret() throws Exception {
        var request = new MockHttpServletRequest("GET", "/api/saga/status");
        var response = new MockHttpServletResponse();

        new GatewayTrustFilter("gateway-secret").doFilter(request, response, new MockFilterChain());

        assertEquals(403, response.getStatus());
    }

    @Test
    void acceptsRequestWithValidGatewaySecret() throws Exception {
        var request = new MockHttpServletRequest("GET", "/api/saga/status");
        request.addHeader("X-Internal-Gateway-Secret", "gateway-secret");
        var response = new MockHttpServletResponse();
        var chain = new MockFilterChain();

        new GatewayTrustFilter("gateway-secret").doFilter(request, response, chain);

        assertEquals(200, response.getStatus());
        assertNotNull(chain.getRequest());
    }

    @Test
    void allowsHealthAndPrometheusProbesWithoutGatewaySecret() throws Exception {
        for (String path : new String[]{
                "/actuator/health",
                "/actuator/health/liveness",
                "/actuator/health/readiness",
                "/actuator/prometheus"
        }) {
            var request = new MockHttpServletRequest("GET", path);
            var response = new MockHttpServletResponse();
            var chain = new MockFilterChain();

            new GatewayTrustFilter("gateway-secret").doFilter(request, response, chain);

            assertEquals(200, response.getStatus(), path);
            assertNotNull(chain.getRequest(), path);
        }
    }
}
