package org.eclipse.slm.irs.services;

import org.eclipse.slm.irs.clients.aas.ShellRegistryClientFactory;
import org.eclipse.slm.irs.clients.aas.SubmodelRegistryClientFactory;
import org.eclipse.slm.irs.config.AasServersConfig;
import org.eclipse.slm.irs.services.shellregistry.AggregatedShellRegistryService;
import org.eclipse.slm.irs.services.submodelregistry.AggregatedSubmodelRegistryService;
import org.eclipse.slm.irs.testsupport.StubAasServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.eclipse.slm.irs.testsupport.StubAasServer.configOf;
import static org.eclipse.slm.irs.testsupport.StubAasServer.encode;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AggregatedRegistryServicesTest {

    private static final String SHELL_ID = "urn:test:aas:1";
    private static final String SUBMODEL_ID = "urn:test:sm:1";

    private StubAasServer first;
    private StubAasServer second;
    private AasServersConfig config;

    @BeforeEach
    void startServers() {
        first = new StubAasServer();
        second = new StubAasServer();
        config = configOf(first.asServerConfig("first", "V3_0"), second.asServerConfig("second", "V3_0"));
    }

    @AfterEach
    void stopServers() {
        first.close();
        second.close();
    }

    @Test
    void shellDescriptorIsTakenFromTheFirstRegistryThatHasIt() {
        second.get("/shell-descriptors/" + encode(SHELL_ID), "{\"id\":\"" + SHELL_ID + "\",\"endpoints\":[]}");

        var service = new AggregatedShellRegistryService(config, new ShellRegistryClientFactory());

        assertEquals(SHELL_ID, service.findShellDescriptorById(SHELL_ID).orElseThrow().getId());
    }

    @Test
    void shellDescriptorLookupSurvivesAFailingRegistry() {
        first.on("GET", "/shell-descriptors/" + encode(SHELL_ID), 500, "{}");
        second.get("/shell-descriptors/" + encode(SHELL_ID), "{\"id\":\"" + SHELL_ID + "\",\"endpoints\":[]}");

        var service = new AggregatedShellRegistryService(config, new ShellRegistryClientFactory());

        assertEquals(SHELL_ID, service.findShellDescriptorById(SHELL_ID).orElseThrow().getId());
    }

    @Test
    void unknownShellDescriptorIsNotFound() {
        var service = new AggregatedShellRegistryService(config, new ShellRegistryClientFactory());

        assertTrue(service.findShellDescriptorById(SHELL_ID).isEmpty());
    }

    @Test
    void submodelDescriptorIsTakenFromTheFirstRegistryThatHasIt() {
        second.get("/submodel-descriptors/" + encode(SUBMODEL_ID), "{\"id\":\"" + SUBMODEL_ID + "\",\"endpoints\":[]}");

        var service = new AggregatedSubmodelRegistryService(config, new SubmodelRegistryClientFactory());

        assertEquals(SUBMODEL_ID, service.findSubmodelDescriptorById(SUBMODEL_ID).orElseThrow().getId());
    }

    @Test
    void unknownSubmodelDescriptorIsNotFound() {
        var service = new AggregatedSubmodelRegistryService(config, new SubmodelRegistryClientFactory());

        assertTrue(service.findSubmodelDescriptorById(SUBMODEL_ID).isEmpty());
    }
}
