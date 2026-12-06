package org.eclipse.slm.irs.services;

import org.eclipse.slm.aas.core.query.AasQuery;
import org.eclipse.slm.irs.clients.aas.ShellRepositoryClientFactory;
import org.eclipse.slm.irs.clients.aas.SubmodelRepositoryClientFactory;
import org.eclipse.slm.irs.services.shellrepository.AggregatedShellRepositoryService;
import org.eclipse.slm.irs.services.submodelrepository.AggregatedSubmodelRepositoryService;
import org.eclipse.slm.irs.testsupport.StubAasServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.eclipse.slm.irs.testsupport.StubAasServer.configOf;
import static org.eclipse.slm.irs.testsupport.StubAasServer.encode;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AggregatedRepositoryServicesTest {

    private static final String SHELL_ID = "urn:test:aas:1";
    private static final String SUBMODEL_ID = "urn:test:sm:1";
    private static final String SHELL_JSON = "{\"modelType\":\"AssetAdministrationShell\",\"id\":\"" + SHELL_ID
            + "\",\"idShort\":\"s\",\"assetInformation\":{\"assetKind\":\"Instance\"}}";
    private static final String SUBMODEL_JSON = "{\"modelType\":\"Submodel\",\"id\":\"" + SUBMODEL_ID + "\",\"idShort\":\"sm\"}";

    private static final AasQuery QUERY = AasQuery.parse("{\"$condition\":{\"$eq\":[{\"$field\":\"$sm#idShort\"},{\"$strVal\":\"sm\"}]}}");

    private StubAasServer first;
    private StubAasServer second;

    @BeforeEach
    void startServers() {
        first = new StubAasServer();
        second = new StubAasServer();
    }

    @AfterEach
    void stopServers() {
        first.close();
        second.close();
    }

    private AggregatedShellRepositoryService shellService() {
        return new AggregatedShellRepositoryService(
                configOf(first.asServerConfig("first", "V3_0"), second.asServerConfig("second", "V3_0")),
                new ShellRepositoryClientFactory());
    }

    private AggregatedSubmodelRepositoryService submodelService(String apiVersion) {
        return new AggregatedSubmodelRepositoryService(
                configOf(first.asServerConfig("first", apiVersion), second.asServerConfig("second", apiVersion)),
                new SubmodelRepositoryClientFactory());
    }

    @Test
    void shellIsTakenFromTheFirstServerThatHasIt() {
        second.get("/shells/" + encode(SHELL_ID), SHELL_JSON);

        var shell = shellService().findShellById(SHELL_ID).orElseThrow();

        assertEquals(SHELL_ID, shell.getId());
        assertEquals(List.of("GET /shells/" + encode(SHELL_ID)), first.requests());
    }

    @Test
    void shellLookupContinuesAfterAServerError() {
        first.on("GET", "/shells/" + encode(SHELL_ID), 500, "{\"messages\":[{\"messageType\":\"Exception\",\"text\":\"boom\"}]}");
        second.get("/shells/" + encode(SHELL_ID), SHELL_JSON);

        assertEquals(SHELL_ID, shellService().findShellById(SHELL_ID).orElseThrow().getId());
    }

    @Test
    void shellLookupContinuesAfterAnUnreachableServer() {
        first.close();
        second.get("/shells/" + encode(SHELL_ID), SHELL_JSON);

        assertEquals(SHELL_ID, shellService().findShellById(SHELL_ID).orElseThrow().getId());
    }

    @Test
    void unknownShellIsNotFound() {
        assertTrue(shellService().findShellById(SHELL_ID).isEmpty());
    }

    @Test
    void submodelIsTakenFromTheFirstServerThatHasIt() {
        second.get("/submodels/" + encode(SUBMODEL_ID), SUBMODEL_JSON);

        assertEquals(SUBMODEL_ID, submodelService("V3_0").findSubmodelById(SUBMODEL_ID).orElseThrow().getId());
    }

    @Test
    void unknownSubmodelIsNotFound() {
        assertTrue(submodelService("V3_0").findSubmodelById(SUBMODEL_ID).isEmpty());
    }

    @Test
    void queryIsAnsweredByTheFirstServerThatSupportsIt() {
        first.on("POST", "/query/submodels", 400, "{\"messages\":[{\"messageType\":\"Error\",\"text\":\"unsupported\"}]}");
        second.on("POST", "/query/submodels", 200,
                "{\"paging_metadata\":{\"cursor\":\"next\"},\"result\":[" + SUBMODEL_JSON + "]}");

        var result = submodelService("V3_1").querySubmodels(10, null, QUERY).orElseThrow();

        assertEquals(1, result.items().size());
        assertEquals(SUBMODEL_ID, result.items().get(0).getId());
        assertEquals("next", result.nextCursor().orElseThrow());
        assertTrue(first.requests().get(0).startsWith("POST /query/submodels?limit=10"));
    }

    @Test
    void queryIsNotSentToServersConfiguredWithApiV3_0() {
        first.on("POST", "/query/submodels", 200, "{\"result\":[" + SUBMODEL_JSON + "]}");

        assertTrue(submodelService("V3_0").querySubmodels(10, null, QUERY).isEmpty());
        assertTrue(first.requests().isEmpty());
    }
}
