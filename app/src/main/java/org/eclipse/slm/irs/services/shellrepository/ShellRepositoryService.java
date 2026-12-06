package org.eclipse.slm.irs.services.shellrepository;

import org.eclipse.digitaltwin.aas4j.v3.model.AssetAdministrationShell;

import java.util.Optional;

public interface ShellRepositoryService {

    /** The shell of the first configured AAS server that has it. */
    Optional<AssetAdministrationShell> findShellById(String aasId);

}
