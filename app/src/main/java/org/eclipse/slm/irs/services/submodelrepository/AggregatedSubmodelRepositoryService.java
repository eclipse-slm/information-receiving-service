package org.eclipse.slm.irs.services.submodelrepository;

import org.eclipse.digitaltwin.aas4j.v3.model.Submodel;
import org.eclipse.slm.aas.clients.core.error.BadRequestException;
import org.eclipse.slm.aas.clients.core.profile.OperationNotSupportedByProfileException;
import org.eclipse.slm.aas.core.json.AasJson;
import org.eclipse.slm.aas.core.paging.PageRequest;
import org.eclipse.slm.aas.core.query.AasQuery;
import org.eclipse.slm.aas.model.shellrepository.exceptions.ShellNotFoundException;
import org.eclipse.slm.aas.model.shared.PagedResultPagingMetadata;
import org.eclipse.slm.aas.model.submodelrepository.exceptions.SubmodelNotFoundException;
import org.eclipse.slm.aas.model.submodelrepository.responses.SubmodelQueryResult;
import org.eclipse.slm.irs.clients.aas.SubmodelRepositoryClientFactory;
import org.eclipse.slm.irs.config.AasServersConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.Map;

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
    public Submodel getSubmodelById(String submodelId) throws ShellNotFoundException {
        for (var aasServerConfig : aasServersConfig.getAasServers()) {
            try {
                var submodelRepositoryClient = submodelRepositoryClientFactory.create(aasServerConfig);
                var submodel = submodelRepositoryClient.findSubmodel(submodelId);

                if (submodel.isPresent()) {
                    if (submodel.get().getId() == null) {
                        continue;
                    }
                    return submodel.get();
                }
            }
            catch (Exception e) {
                LOG.error("Error while getting Submodel with id {} from AAS server {}: {}", submodelId, aasServerConfig.getUrl(), e.getMessage());
            }
        }

        throw SubmodelNotFoundException.forSubmodelId(submodelId);
    }

    @Override
    public SubmodelQueryResult querySubmodels(Integer limit, String base64UrlEncodedCursor, Map<String, Object> query) {
        var aasQuery = AasQuery.of(AasJson.mapper().valueToTree(query));
        var pageRequest = (limit == null ? PageRequest.unpaged() : PageRequest.of(limit)).withCursor(base64UrlEncodedCursor);

        for (var aasServerConfig : aasServersConfig.getAasServers()) {
            try {
                var submodelRepositoryClient = submodelRepositoryClientFactory.create(aasServerConfig);
                var page = submodelRepositoryClient.querySubmodels(aasQuery, pageRequest);

                var result = new SubmodelQueryResult();
                result.setResult(page.items());
                result.setPagingMetadata(new PagedResultPagingMetadata().cursor(page.nextCursor().orElse(null)));
                return result;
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

        throw new SubmodelNotFoundException("Queried submodels could not be found!");
    }
}
