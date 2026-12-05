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
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;

import java.nio.charset.StandardCharsets;
import java.util.Base64;

import static org.eclipse.slm.irs.testsupport.StubAasServer.configOf;
import static org.eclipse.slm.irs.testsupport.StubAasServer.encode;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * The whole application (shell and submodel API served by {@code aas.server}, registry, discovery and query
 * controllers) against a stub AAS server, with security switched off as in the default configuration.
 */
@SpringBootTest(properties = "security.enabled=false")
@AutoConfigureMockMvc
class IrsHttpApiTest {

    static final String SHELL_ID = "urn:test:aas:1";
    static final String SUBMODEL_ID = "urn:test:sm:1";
    static final String ASSET_ID = "urn:test:asset:1";
    static final String SUBMODEL_JSON = "{\"modelType\":\"Submodel\",\"id\":\"" + SUBMODEL_ID + "\",\"idShort\":\"sm\","
            + "\"submodelElements\":[{\"modelType\":\"Property\",\"idShort\":\"p\",\"valueType\":\"xs:string\",\"value\":\"v\"}]}";

    static final StubAasServer STUB = new StubAasServer()
            .get("/shells/" + encode(SHELL_ID), "{\"modelType\":\"AssetAdministrationShell\",\"id\":\"" + SHELL_ID
                    + "\",\"idShort\":\"s\",\"assetInformation\":{\"assetKind\":\"Instance\",\"globalAssetId\":\"" + ASSET_ID + "\"},"
                    + "\"submodels\":[{\"type\":\"ModelReference\",\"keys\":[{\"type\":\"Submodel\",\"value\":\"" + SUBMODEL_ID + "\"}]}]}")
            .get("/submodels/" + encode(SUBMODEL_ID), SUBMODEL_JSON)
            .get("/shell-descriptors/" + encode(SHELL_ID), "{\"id\":\"" + SHELL_ID + "\",\"idShort\":\"s\",\"endpoints\":[]}")
            .get("/submodel-descriptors/" + encode(SUBMODEL_ID), "{\"id\":\"" + SUBMODEL_ID + "\",\"idShort\":\"sm\",\"endpoints\":[]}")
            .get("/lookup/shells", "{\"paging_metadata\":{},\"result\":[\"" + SHELL_ID + "\"]}")
            .on("POST", "/query/submodels", 200, "{\"paging_metadata\":{\"cursor\":\"c\"},\"result\":[" + SUBMODEL_JSON + "]}");

    @TestConfiguration
    static class StubServers {
        @Bean
        @Primary
        AasServersConfig stubAasServersConfig() {
            return configOf(STUB.asServerConfig("stub", "V3_1"));
        }
    }

    @AfterAll
    static void stopStub() {
        STUB.close();
    }

    @Autowired
    private MockMvc mvc;

    @Test
    void servesTheShellOfTheConfiguredServer() throws Exception {
        mvc.perform(get("/shells/" + encode(SHELL_ID)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.modelType").value("AssetAdministrationShell"))
                .andExpect(jsonPath("$.id").value(SHELL_ID))
                .andExpect(jsonPath("$.assetInformation.globalAssetId").value(ASSET_ID));
    }

    @Test
    void servesTheSubmodelReferencesOfTheShell() throws Exception {
        mvc.perform(get("/shells/" + encode(SHELL_ID) + "/submodel-refs"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.result[0].keys[0].value").value(SUBMODEL_ID));
    }

    @Test
    void unknownShellIs404WithAResult() throws Exception {
        mvc.perform(get("/shells/" + encode("urn:test:unknown")))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.messages[0].messageType").exists());
    }

    @Test
    void shellsAreNotListed() throws Exception {
        mvc.perform(get("/shells")).andExpect(status().isNotImplemented());
    }

    @Test
    void servesTheSubmodelWithElementsAndValue() throws Exception {
        var base = "/submodels/" + encode(SUBMODEL_ID);
        mvc.perform(get(base))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.id").value(SUBMODEL_ID));
        mvc.perform(get(base + "/submodel-elements/p"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.value").value("v"));
        mvc.perform(get(base + "/$value"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.p").value("v"));
    }

    @Test
    void submodelsAreNotListedAndNotWritable() throws Exception {
        mvc.perform(get("/submodels")).andExpect(status().isNotImplemented());
        mvc.perform(delete("/submodels/" + encode(SUBMODEL_ID))).andExpect(status().isNotImplemented());
    }

    @Test
    void servesShellDescriptors() throws Exception {
        mvc.perform(get("/shell-descriptors/" + encode(SHELL_ID)))
                .andExpect(status().isOk())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_JSON))
                .andExpect(jsonPath("$.id").value(SHELL_ID));
        mvc.perform(get("/shell-descriptors/" + encode("urn:test:unknown"))).andExpect(status().isNotFound());
        mvc.perform(get("/shell-descriptors")).andExpect(status().isNotImplemented());
        mvc.perform(post("/shell-descriptors").contentType(MediaType.APPLICATION_JSON).content("{}"))
                .andExpect(status().isNotImplemented());
        mvc.perform(get("/shell-descriptors/!!!")).andExpect(status().isBadRequest());
    }

    @Test
    void servesSubmodelDescriptors() throws Exception {
        mvc.perform(get("/submodel-descriptors/" + encode(SUBMODEL_ID)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.id").value(SUBMODEL_ID));
        mvc.perform(get("/submodel-descriptors/" + encode("urn:test:unknown"))).andExpect(status().isNotFound());
    }

    @Test
    void looksUpShellIdsByAssetId() throws Exception {
        var assetId = Base64.getEncoder().encodeToString(ASSET_ID.getBytes(StandardCharsets.UTF_8));
        mvc.perform(get("/lookup/shells").param("assetIds", assetId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.result[0]").value(SHELL_ID));
        mvc.perform(get("/lookup/shells").param("assetIds", "!!!")).andExpect(status().isBadRequest());
        mvc.perform(get("/lookup/shells")).andExpect(status().isBadRequest());
    }

    @Test
    void queriesSubmodels() throws Exception {
        mvc.perform(post("/query/submodels")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"$condition\":{\"$eq\":[{\"$field\":\"$sm#idShort\"},{\"$strVal\":\"sm\"}]}}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.result[0].modelType").value("Submodel"))
                .andExpect(jsonPath("$.result[0].id").value(SUBMODEL_ID))
                .andExpect(jsonPath("$.paging_metadata.cursor").value("c"));
        mvc.perform(post("/query/submodels").contentType(MediaType.APPLICATION_JSON).content("{}"))
                .andExpect(status().isBadRequest());
    }

    @Test
    void describesItself() throws Exception {
        mvc.perform(get("/description"))
                .andExpect(status().isOk())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_JSON));
    }

    @Test
    void documentsBothTheSdkEndpointAndTheOwnControllers() throws Exception {
        mvc.perform(get("/v3/api-docs/aas"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.paths['/shells/{aasIdentifier}']").exists());
        mvc.perform(get("/v3/api-docs"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.paths['/lookup/shells']").exists())
                .andExpect(jsonPath("$.paths['/shell-descriptors/{aasIdentifier}']").exists())
                .andExpect(jsonPath("$.paths['/query/submodels']").exists());
    }
}
