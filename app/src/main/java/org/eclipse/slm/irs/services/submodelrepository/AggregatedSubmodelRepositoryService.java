package org.eclipse.slm.irs.services.submodelrepository;

import org.eclipse.digitaltwin.aas4j.v3.model.Submodel;
import org.eclipse.slm.aas.clients.core.error.BadRequestException;
import org.eclipse.slm.aas.clients.core.profile.OperationNotSupportedByProfileException;
import org.eclipse.slm.aas.core.paging.PageRequest;
import org.eclipse.slm.aas.core.query.AasQuery;
import org.eclipse.slm.aas.core.query.QueryPage;
import org.eclipse.slm.irs.clients.aas.SubmodelRepositoryClientFactory;
import org.eclipse.slm.irs.config.AasServersConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.Optional;

@Component
public class AggregatedSubmodelRepositoryService implements SubmodelRepositoryService {

    private final static Logger LOG = LoggerFactory.getLogger(AggregatedSubmodelRepositoryService.class);

    private final AasServersConfig aasServersConfig;

    private final SubmodelRepositoryClientFactory submodelRepositoryClientFactory;

    public AggregatedSubmodelRepositoryService(AasServersConfig aasServersConfig,
                                               SubmodelRepositoryClientFactory submodelRepositoryClientFactory) {
        this.aasServersConfig = aasServersConfig;
        this.submodelRepositoryClientFactory = submodelRepositoryClientFactory;
    }

    @Override
    public Optional<Submodel> findSubmodelById(String submodelId) {
        for (var aasServerConfig : aasServersConfig.getAasServers()) {
            try {
                var submodelRepositoryClient = submodelRepositoryClientFactory.create(aasServerConfig);
                var submodel = submodelRepositoryClient.findSubmodel(submodelId);

                if (submodel.isPresent()) {
                    if (submodel.get().getId() == null) {
                        continue;
                    }
                    return submodel;
                }
            }
            catch (Exception e) {
                LOG.error("Error while getting Submodel with id {} from AAS server {}: {}", submodelId, aasServerConfig.getUrl(), e.getMessage());
            }
        }

        return Optional.empty();
    }

    @Override
    public Optional<QueryPage<Submodel>> querySubmodels(Integer limit, String base64UrlEncodedCursor, AasQuery query) {
        var pageRequest = (limit == null ? PageRequest.unpaged() : PageRequest.of(limit)).withCursor(base64UrlEncodedCursor);

        for (var aasServerConfig : aasServersConfig.getAasServers()) {
            try {
                var submodelRepositoryClient = submodelRepositoryClientFactory.create(aasServerConfig);
                return Optional.of(submodelRepositoryClient.querySubmodels(query, pageRequest));
            }
            catch (OperationNotSupportedByProfileException e) {
                LOG.debug("AAS server {} is used with an API version without query support: {}", aasServerConfig.getUrl(), e.getMessage());
            }
            catch (BadRequestException e) {
                LOG.debug("Bad request while querying submodels from AAS server, query probably not supported {}: {}", aasServerConfig.getUrl(), e.getMessage());
            }
            catch (Exception e) {
                LOG.error("Error while querying submodels from AAS server {}: {}", aasServerConfig.getUrl(), e.getMessage());
            }
        }

        return Optional.empty();
    }
}
