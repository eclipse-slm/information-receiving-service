package org.eclipse.slm.irs.services.submodelregistry;

import org.eclipse.digitaltwin.aas4j.v3.model.SubmodelDescriptor;

import java.util.Optional;

public interface SubmodelRegistryService {

    /** The descriptor of the first configured submodel registry that has it. */
    Optional<SubmodelDescriptor> findSubmodelDescriptorById(String submodelId);

}
