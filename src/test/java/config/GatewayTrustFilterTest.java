package org.example.config;

import org.example.config.GatewayTrustFilter;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockFilterChain;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

import static org.junit.jupiter.api.Assertions.assertEquals;

class GatewayTrustFilterTest {
    @Test
    void rejectsRequestsWithoutGatewaySecretEvenWhenIdentityHeadersAreAbsent() throws Exception {
        var request = new MockHttpServletRequest();
        var response = new MockHttpServletResponse();
        new GatewayTrustFilter("gateway-secret").doFilter(request, response, new MockFilterChain());
        assertEquals(403, response.getStatus());
    }

    @Test
    void rejectsForgedIdentityAndIncorrectGatewaySecret() throws Exception {
        var request = new MockHttpServletRequest();
        request.addHeader("X-User-Id", "victim");
        request.addHeader("X-Internal-Gateway-Secret", "incorrect-gateway-secret");
        var response = new MockHttpServletResponse();
        new GatewayTrustFilter("gateway-secret").doFilter(request, response, new MockFilterChain());
        assertEquals(403, response.getStatus());
    }

    @Test
    void allowsTrustedGatewayRequestWithoutIdentityHeaders() throws Exception {
        var request = new MockHttpServletRequest();
        request.addHeader("X-Internal-Gateway-Secret", "gateway-secret");
        var response = new MockHttpServletResponse();
        new GatewayTrustFilter("gateway-secret").doFilter(request, response, new MockFilterChain());
        assertEquals(200, response.getStatus());
    }

    @Test
    void allowsUnauthenticatedHealthProbe() throws Exception {
        var request = new MockHttpServletRequest("GET", "/actuator/health/readiness");
        var response = new MockHttpServletResponse();
        new GatewayTrustFilter("gateway-secret").doFilter(request, response, new MockFilterChain());
        assertEquals(200, response.getStatus());
    }

    @Test
    void allowsOnlyThePrometheusScrapeEndpointWithoutGatewaySecret() throws Exception {
        var request = new MockHttpServletRequest("GET", "/actuator/prometheus");
        var response = new MockHttpServletResponse();
        new GatewayTrustFilter("gateway-secret").doFilter(request, response, new MockFilterChain());
        assertEquals(200, response.getStatus());
    }

    @Test
    void doesNotExemptOtherHealthDetailsPaths() throws Exception {
        var request = new MockHttpServletRequest("GET", "/actuator/health/db");
        var response = new MockHttpServletResponse();
        new GatewayTrustFilter("gateway-secret").doFilter(request, response, new MockFilterChain());
        assertEquals(403, response.getStatus());
    }

    @Test
    void requiresGatewaySecretForPrometheusMetrics() throws Exception {
        var request = new MockHttpServletRequest("GET", "/actuator/prometheus");
        var response = new MockHttpServletResponse();
        new GatewayTrustFilter("gateway-secret").doFilter(request, response, new MockFilterChain());
        assertEquals(403, response.getStatus());
    }

    @Test
    void allowsPrometheusMetricsWithGatewaySecret() throws Exception {
        var request = new MockHttpServletRequest("GET", "/actuator/prometheus");
        request.addHeader("X-Internal-Gateway-Secret", "gateway-secret");
        var response = new MockHttpServletResponse();
        new GatewayTrustFilter("gateway-secret").doFilter(request, response, new MockFilterChain());
        assertEquals(200, response.getStatus());
    }

    @Test
    void rejectsAllProtectedRequestsWhenGatewaySecretIsNotConfigured() throws Exception {
        var request = new MockHttpServletRequest("GET", "/api/private");
        request.addHeader("X-Internal-Gateway-Secret", "anything");
        var response = new MockHttpServletResponse();
        new GatewayTrustFilter("").doFilter(request, response, new MockFilterChain());
        assertEquals(403, response.getStatus());
    }

    @Test
    void doesNotExemptNonGetHealthRequests() throws Exception {
        var request = new MockHttpServletRequest("POST", "/actuator/health");
        var response = new MockHttpServletResponse();
        new GatewayTrustFilter("gateway-secret").doFilter(request, response, new MockFilterChain());
        assertEquals(403, response.getStatus());
    }
}
