package org.eclipse.slm.irs.api.aas;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.enums.ParameterIn;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.eclipse.digitaltwin.aas4j.v3.model.SubmodelDescriptor;
import org.eclipse.slm.irs.exceptions.MethodNotImplementedException;
import org.eclipse.slm.irs.services.submodelregistry.SubmodelRegistryService;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

// According to V3.1.1_SSP-002 (Read Profile): https://app.swaggerhub.com/apis/Plattform_i40/SubmodelRegistryServiceSpecification/V3.1.1_SSP-002
@RestController
@Tag(name = "Submodel Registry API")
public class SubmodelRegistryApiController {

    private final SubmodelRegistryService submodelRegistryService;

    public SubmodelRegistryApiController(SubmodelRegistryService submodelRegistryService) {
        this.submodelRegistryService = submodelRegistryService;
    }

    @Operation(summary = "Returns all Submodel Descriptors (not implemented)")
    @GetMapping(value = "/submodel-descriptors", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<String> getAllSubmodelDescriptors() {
        throw new MethodNotImplementedException();
    }

    @Operation(summary = "Returns a specific Submodel Descriptor")
    @ApiResponse(responseCode = "200", description = "Requested Submodel Descriptor",
            content = @Content(mediaType = "application/json", schema = @Schema(implementation = SubmodelDescriptor.class)))
    @GetMapping(value = "/submodel-descriptors/{submodelIdentifier}", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<String> getSubmodelDescriptorById(
            @Parameter(in = ParameterIn.PATH, description = "The Submodel’s unique id (UTF8-BASE64-URL-encoded)", required = true)
            @PathVariable("submodelIdentifier") String submodelIdBase64Encoded) {
        var submodelId = AasResponses.decodeIdentifier(submodelIdBase64Encoded);
        var submodelDescriptor = this.submodelRegistryService.findSubmodelDescriptorById(submodelId)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND,
                        "Submodel descriptor with id " + submodelId + " not found"));

        return AasResponses.json(submodelDescriptor);
    }

}
