package org.eclipse.slm.irs.services.discovery;

import feign.RetryableException;
import org.eclipse.digitaltwin.aas4j.v3.model.SpecificAssetId;
import org.eclipse.digitaltwin.aas4j.v3.model.impl.DefaultSpecificAssetId;
import org.eclipse.slm.aas.clients.core.error.AasClientException;
import org.eclipse.slm.aas.clients.core.error.BadRequestException;
import org.eclipse.slm.aas.clients.core.error.NotImplementedException;
import org.eclipse.slm.aas.clients.core.error.UnauthorizedException;
import org.eclipse.slm.aas.clients.discovery.AasDiscoveryClient;
import org.eclipse.slm.aas.clients.discovery.AssetLink;
import org.eclipse.slm.irs.clients.aas.DiscoveryClientFactory;
import org.eclipse.slm.irs.config.AasServersConfig;
import org.eclipse.slm.irs.utils.Base64Util;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;

@Component
public class AggregatedDiscoveryService implements DiscoveryService {

    private final static Logger LOG = LoggerFactory.getLogger(AggregatedDiscoveryService.class);

    private final AasServersConfig aasServersConfig;

    private final DiscoveryClientFactory discoveryClientFactory;

    public AggregatedDiscoveryService(AasServersConfig aasServersConfig, DiscoveryClientFactory discoveryClientFactory) {
        this.aasServersConfig = aasServersConfig;
        this.discoveryClientFactory = discoveryClientFactory;
    }

    @Override
    public List<String> getAllAssetAdministrationShellIdsByAssetId(String assetIdBase64Encoded) {
        var allAasIds = new ArrayList<String>();
        var assetId = Base64Util.decodeFromBase64(assetIdBase64Encoded);

        for (var aasServerConfig : aasServersConfig.getAasServers()) {
            try {
                var discoveryClient = discoveryClientFactory.create(aasServerConfig);
                allAasIds.addAll(findShellIds(discoveryClient, assetId, aasServerConfig));
            }
            catch (UnauthorizedException e) {
                LOG.error("Failed to authenticate at AAS server '{}'", aasServerConfig.getName());
            }
            catch (AasClientException e) {
                LOG.error("Failed to get AAS IDs for asset ID '{}' from AAS server '{}': {}", assetIdBase64Encoded, aasServerConfig.getName(), e.getMessage(), e);
            }
            catch (RetryableException e) {
                LOG.error("Connection to AAS server '{}' failed or timed out: {}", aasServerConfig.getName(), e.getMessage());
            }
            catch (Exception e) {
                LOG.error("Failed to get AAS IDs for asset ID '{}' from AAS server '{}': {}", assetIdBase64Encoded, aasServerConfig.getName(), e.getMessage(), e);
            }
        }

        return allAasIds;
    }

    /**
     * Asks the discovery for the shells of the global asset ID. If the server does not understand the lookup by
     * specific asset IDs (400, 501), the search by asset links is tried as before; it needs API V3.1 or later.
     */
    private List<String> findShellIds(AasDiscoveryClient discoveryClient, String assetId, AasServersConfig.AasServer aasServerConfig) {
        SpecificAssetId globalAssetId = new DefaultSpecificAssetId.Builder()
                .name("globalAssetId")
                .value(assetId)
                .build();
        try {
            return discoveryClient.streamAllShellIdsByAssetIds(List.of(globalAssetId)).toList();
        }
        catch (BadRequestException | NotImplementedException e) {
            LOG.debug("AAS server '{}' does not support the lookup by specific asset IDs, searching by asset link: {}", aasServerConfig.getName(), e.getMessage());
            return discoveryClient.streamAllShellIdsByAssetLinks(List.of(AssetLink.of("globalAssetId", assetId))).toList();
        }
    }
}
