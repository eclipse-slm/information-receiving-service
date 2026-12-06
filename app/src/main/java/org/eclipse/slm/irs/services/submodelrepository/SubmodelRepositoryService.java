package org.eclipse.slm.irs.services.submodelrepository;

import org.eclipse.digitaltwin.aas4j.v3.model.Submodel;
import org.eclipse.slm.aas.core.query.AasQuery;
import org.eclipse.slm.aas.core.query.QueryPage;

import java.util.Optional;

public interface SubmodelRepositoryService {

    /** The submodel of the first configured AAS server that has it. */
    Optional<Submodel> findSubmodelById(String submodelId);

    /**
     * The result of the first configured AAS server that supports the query (API V3.1 or later), or empty if none does.
     */
    Optional<QueryPage<Submodel>> querySubmodels(Integer limit, String base64UrlEncodedCursor, AasQuery query);
}
