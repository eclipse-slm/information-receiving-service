package org.eclipse.slm.irs.api.aas;

import org.eclipse.digitaltwin.aas4j.v3.model.AssetAdministrationShell;
import org.eclipse.slm.aas.core.paging.Page;
import org.eclipse.slm.aas.core.paging.PageRequest;
import org.eclipse.slm.aas.server.core.error.NotImplementedException;
import org.eclipse.slm.aas.server.core.provider.RequestContext;
import org.eclipse.slm.aas.server.core.provider.ShellFilter;
import org.eclipse.slm.aas.server.core.provider.ShellProvider;
import org.eclipse.slm.irs.services.shellrepository.ShellRepositoryService;
import org.springframework.stereotype.Component;

import java.util.Optional;

/**
 * Serves the shells of the configured AAS servers: a shell is read from the first server that has it. The shells of
 * the servers are not listed (the IRS answers {@code GET /shells} with 501, as before).
 */
@Component
public class AggregatedShellProvider implements ShellProvider {

    private final ShellRepositoryService shellRepositoryService;

    public AggregatedShellProvider(ShellRepositoryService shellRepositoryService) {
        this.shellRepositoryService = shellRepositoryService;
    }

    @Override
    public boolean handles(String shellId) {
        return true;
    }

    @Override
    public Optional<AssetAdministrationShell> getShell(String shellId, RequestContext ctx) {
        return shellRepositoryService.findShellById(shellId);
    }

    @Override
    public Page<AssetAdministrationShell> listShells(ShellFilter filter, PageRequest page, RequestContext ctx) {
        throw new NotImplementedException("Listing the shells of the aggregated AAS servers is not supported");
    }
}
