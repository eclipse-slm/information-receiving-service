package org.eclipse.slm.irs.services;

import org.eclipse.slm.irs.clients.aas.DiscoveryClientFactory;
import org.eclipse.slm.irs.services.discovery.AggregatedDiscoveryService;
import org.eclipse.slm.irs.testsupport.StubAasServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;

import static org.eclipse.slm.irs.testsupport.StubAasServer.configOf;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AggregatedDiscoveryServiceTest {

    private static final String ASSET_ID = "urn:test:asset:1";
    private static final String ASSET_ID_BASE64 = Base64.getEncoder().encodeToString(ASSET_ID.getBytes(StandardCharsets.UTF_8));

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

    private AggregatedDiscoveryService service(String firstVersion, String secondVersion) {
        return new AggregatedDiscoveryService(
                configOf(first.asServerConfig("first", firstVersion), second.asServerConfig("second", secondVersion)),
                new DiscoveryClientFactory());
    }

    @Test
    void collectsTheShellIdsOfAllServers() {
        first.get("/lookup/shells", "{\"paging_metadata\":{},\"result\":[\"urn:test:aas:1\"]}");
        second.get("/lookup/shells", "{\"paging_metadata\":{},\"result\":[\"urn:test:aas:2\"]}");

        var ids = service("V3_0", "V3_0").getAllAssetAdministrationShellIdsByAssetId(ASSET_ID_BASE64);

        assertEquals(List.of("urn:test:aas:1", "urn:test:aas:2"), ids);
    }

    @Test
    void asksForTheGlobalAssetIdAsSpecificAssetId() {
        first.get("/lookup/shells", "{\"result\":[]}");

        service("V3_0", "V3_0").getAllAssetAdministrationShellIdsByAssetId(ASSET_ID_BASE64);

        var request = first.requests().get(0);
        assertTrue(request.startsWith("GET /lookup/shells?assetIds="), request);
        var encoded = request.substring(request.indexOf('=') + 1).replaceAll("&.*", "");
        var json = new String(Base64.getUrlDecoder().decode(encoded), StandardCharsets.UTF_8);
        assertTrue(json.contains("\"name\":\"globalAssetId\"") && json.contains("\"value\":\"" + ASSET_ID + "\""), json);
    }

    @Test
    void searchesByAssetLinkIfTheServerRefusesTheLookup() {
        first.on("GET", "/lookup/shells", 400, "{\"messages\":[{\"messageType\":\"Error\",\"text\":\"bad\"}]}");
        first.on("POST", "/lookup/shellsByAssetLink", 200, "{\"paging_metadata\":{},\"result\":[\"urn:test:aas:1\"]}");

        var ids = service("V3_1", "V3_0").getAllAssetAdministrationShellIdsByAssetId(ASSET_ID_BASE64);

        assertEquals(List.of("urn:test:aas:1"), ids);
        assertTrue(first.requestBodies().stream().anyMatch(b -> b.contains("globalAssetId") && b.contains(ASSET_ID)));
    }

    @Test
    void aFailingOrUnreachableServerDoesNotHideTheOthers() {
        first.close();
        second.get("/lookup/shells", "{\"result\":[\"urn:test:aas:2\"]}");

        var ids = service("V3_0", "V3_0").getAllAssetAdministrationShellIdsByAssetId(ASSET_ID_BASE64);

        assertEquals(List.of("urn:test:aas:2"), ids);
    }
}
