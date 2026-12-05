package org.eclipse.slm.irs.api.aas;

import org.eclipse.digitaltwin.aas4j.v3.model.Submodel;
import org.eclipse.slm.aas.core.paging.Page;
import org.eclipse.slm.aas.core.paging.PageRequest;
import org.eclipse.slm.aas.server.core.error.NotImplementedException;
import org.eclipse.slm.aas.server.core.provider.RequestContext;
import org.eclipse.slm.aas.server.core.provider.SubmodelFilter;
import org.eclipse.slm.aas.server.core.provider.SubmodelProvider;
import org.eclipse.slm.irs.services.submodelrepository.SubmodelRepositoryService;
import org.springframework.stereotype.Component;

import java.util.Optional;

/**
 * Serves the submodels of the configured AAS servers: a submodel is read from the first server that has it. The
 * submodels of the servers are not listed (the IRS answers {@code GET /submodels} with 501, as before).
 */
@Component
public class AggregatedSubmodelProvider implements SubmodelProvider {

    private final SubmodelRepositoryService submodelRepositoryService;

    public AggregatedSubmodelProvider(SubmodelRepositoryService submodelRepositoryService) {
        this.submodelRepositoryService = submodelRepositoryService;
    }

    @Override
    public boolean handles(String submodelId) {
        return true;
    }

    @Override
    public Optional<Submodel> getSubmodel(String submodelId, RequestContext ctx) {
        return submodelRepositoryService.findSubmodelById(submodelId);
    }

    @Override
    public Page<Submodel> listSubmodels(SubmodelFilter filter, PageRequest page, RequestContext ctx) {
        throw new NotImplementedException("Listing the submodels of the aggregated AAS servers is not supported");
    }
}
