package org.eclipse.slm.irs.api;

import org.eclipse.slm.irs.config.AasServersConfig;
import org.eclipse.slm.irs.testsupport.StubAasServer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.test.web.servlet.MockMvc;

import static org.eclipse.slm.irs.testsupport.StubAasServer.configOf;
import static org.eclipse.slm.irs.testsupport.StubAasServer.encode;
import static org.mockito.Mockito.mock;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.jwt;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * The security configuration with {@code security.enabled=true}: the application context starts with the Spring
 * Security 7 filter chain, the API needs a token, health and the OpenAPI documents do not.
 */
@SpringBootTest(properties = {"security.enabled=true", "server.ssl.enabled=false"})
@AutoConfigureMockMvc
class IrsSecurityTest {

    static final String SHELL_ID = "urn:test:aas:1";

    static final StubAasServer STUB = new StubAasServer()
            .get("/shells/" + encode(SHELL_ID), "{\"modelType\":\"AssetAdministrationShell\",\"id\":\"" + SHELL_ID
                    + "\",\"assetInformation\":{\"assetKind\":\"Instance\"}}");

    @TestConfiguration
    static class StubServers {
        @Bean
        @Primary
        AasServersConfig stubAasServersConfig() {
            return configOf(STUB.asServerConfig("stub", "V3_0"));
        }

        /** Replaces the decoder that would fetch the issuer's keys from the network. */
        @Bean
        JwtDecoder jwtDecoder() {
            return mock(JwtDecoder.class);
        }
    }

    @AfterAll
    static void stopStub() {
        STUB.close();
    }

    @Autowired
    private MockMvc mvc;

    @Test
    void apiRequiresAToken() throws Exception {
        mvc.perform(get("/shells/" + encode(SHELL_ID))).andExpect(status().isUnauthorized());
        mvc.perform(get("/shells/" + encode(SHELL_ID)).with(jwt())).andExpect(status().isOk());
        mvc.perform(get("/shell-descriptors/" + encode(SHELL_ID))).andExpect(status().isUnauthorized());
    }

    @Test
    void healthAndOpenApiArePublic() throws Exception {
        mvc.perform(get("/actuator/health")).andExpect(status().isOk());
        mvc.perform(get("/v3/api-docs")).andExpect(status().isOk());
        mvc.perform(get("/v3/api-docs/aas")).andExpect(status().isOk());
    }
}
