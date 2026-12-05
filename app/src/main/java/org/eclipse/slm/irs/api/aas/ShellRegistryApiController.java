package org.eclipse.slm.irs.api.aas;

import io.swagger.v3.oas.annotations.Hidden;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.enums.ParameterIn;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.eclipse.digitaltwin.aas4j.v3.model.AssetAdministrationShellDescriptor;
import org.eclipse.slm.irs.exceptions.MethodNotImplementedException;
import org.eclipse.slm.irs.exceptions.MethodNotSupportedException;
import org.eclipse.slm.irs.services.shellregistry.ShellRegistryService;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestMethod;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

// Version: V3.0.3_SSP-001
// https://app.swaggerhub.com/apis/Plattform_i40/AssetAdministrationShellRegistryServiceSpecification/V3.0.3_SSP-001

/**
 * Read access to the shell descriptors of the configured AAS registries. Only {@code GET /shell-descriptors/{id}} is
 * implemented; listing and the submodel descriptors below a shell descriptor are 501, writing is not supported (501).
 */
@RestController
@Tag(name = "Asset Administration Shell Registry API")
public class ShellRegistryApiController {

    private final ShellRegistryService shellRegistryService;

    public ShellRegistryApiController(ShellRegistryService shellRegistryService) {
        this.shellRegistryService = shellRegistryService;
    }

    @Operation(summary = "Returns all Asset Administration Shell Descriptors (not implemented)")
    @GetMapping(value = "/shell-descriptors", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<String> getAllAssetAdministrationShellDescriptors() {
        throw new MethodNotImplementedException();
    }

    @Operation(summary = "Returns a specific Asset Administration Shell Descriptor")
    @ApiResponse(responseCode = "200", description = "Requested Asset Administration Shell Descriptor",
            content = @Content(mediaType = "application/json", schema = @Schema(implementation = AssetAdministrationShellDescriptor.class)))
    @GetMapping(value = "/shell-descriptors/{aasIdentifier}", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<String> getAssetAdministrationShellDescriptorById(
            @Parameter(in = ParameterIn.PATH, description = "The Asset Administration Shell’s unique id (UTF8-BASE64-URL-encoded)", required = true)
            @PathVariable("aasIdentifier") String aasIdentifierEncoded) {
        var aasIdentifier = AasResponses.decodeIdentifier(aasIdentifierEncoded);
        var shellDescriptor = this.shellRegistryService.findShellDescriptorById(aasIdentifier)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND,
                        "Shell descriptor with id " + aasIdentifier + " not found"));

        return AasResponses.json(shellDescriptor);
    }

    @Operation(summary = "Returns all Submodel Descriptors of an Asset Administration Shell Descriptor (not implemented)")
    @GetMapping(value = "/shell-descriptors/{aasIdentifier}/submodel-descriptors", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<String> getAllSubmodelDescriptorsThroughSuperpath(@PathVariable("aasIdentifier") String aasIdentifierEncoded) {
        throw new MethodNotImplementedException();
    }

    @Operation(summary = "Returns a Submodel Descriptor of an Asset Administration Shell Descriptor (not implemented)")
    @GetMapping(value = "/shell-descriptors/{aasIdentifier}/submodel-descriptors/{submodelIdentifier}", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<String> getSubmodelDescriptorByIdThroughSuperpath(@PathVariable("aasIdentifier") String aasIdentifierEncoded,
                                                                            @PathVariable("submodelIdentifier") String submodelIdentifier) {
        throw new MethodNotImplementedException();
    }

    //region Hidden Methods | Not relevant for IRS
    @Hidden
    @RequestMapping(value = {"/shell-descriptors", "/shell-descriptors/**"},
            method = {RequestMethod.POST, RequestMethod.PUT, RequestMethod.DELETE})
    public ResponseEntity<Void> writeNotSupported() {
        throw new MethodNotSupportedException();
    }
    //endregion Hidden Methods | Not relevant for IRS
}
