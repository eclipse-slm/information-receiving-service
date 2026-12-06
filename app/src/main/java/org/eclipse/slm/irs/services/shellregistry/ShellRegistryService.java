package org.eclipse.slm.irs.services.shellregistry;

import org.eclipse.digitaltwin.aas4j.v3.model.AssetAdministrationShellDescriptor;

import java.util.Optional;

public interface ShellRegistryService {

    /** The descriptor of the first configured AAS registry that has it. */
    Optional<AssetAdministrationShellDescriptor> findShellDescriptorById(String aasId);

}
