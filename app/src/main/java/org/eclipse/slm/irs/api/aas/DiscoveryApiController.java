package org.eclipse.slm.irs.api.aas;

import io.swagger.v3.oas.annotations.Hidden;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.enums.ParameterIn;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.eclipse.slm.irs.exceptions.MethodNotImplementedException;
import org.eclipse.slm.irs.exceptions.MethodNotSupportedException;
import org.eclipse.slm.irs.services.discovery.DiscoveryService;
import org.eclipse.slm.irs.utils.Base64Util;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestMethod;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.util.ArrayList;
import java.util.List;

/**
 * Basic Discovery API: the shell ids the configured AAS servers know for an asset id.
 */
@RestController
@Tag(name = "Asset Administration Shell Basic Discovery API")
public class DiscoveryApiController {

    private final DiscoveryService discoveryService;

    public DiscoveryApiController(DiscoveryService discoveryService) {
        this.discoveryService = discoveryService;
    }

    @Operation(summary = "Returns a list of Asset Administration Shell IDs linked to specific asset identifiers or the global asset ID")
    @GetMapping(value = "/lookup/shells", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<String> getAllAssetAdministrationShellIdsByAssetLink(
            @Parameter(in = ParameterIn.QUERY, required = true,
                    description = "A list of asset ids. Each asset id is the Base64 encoded global asset id.")
            @RequestParam(value = "assetIds") List<String> assetIds,
            @Parameter(in = ParameterIn.QUERY, description = "The maximum number of elements in the response array (ignored)", schema = @Schema(minimum = "1"))
            @RequestParam(value = "limit", required = false) Integer limit,
            @Parameter(in = ParameterIn.QUERY, description = "A server-generated cursor (ignored)")
            @RequestParam(value = "cursor", required = false) String cursor) {
        validateAssetIds(assetIds);

        var allAasIds = new ArrayList<String>();

        for (var assetId : assetIds) {
            var aasIds = discoveryService.getAllAssetAdministrationShellIdsByAssetId(assetId);
            allAasIds.addAll(aasIds);
        }

        return AasResponses.pagedResult(allAasIds, null);
    }

    private void validateAssetIds(List<String> assetIds) {
        if (assetIds == null) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Query parameter 'assetIds' must not be null.");
        }

        for (String assetId : assetIds) {
            if (assetId == null || assetId.isBlank()) {
                throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Each 'assetId' value must be non-empty and Base64 encoded.");
            }
            try {
                Base64Util.decodeFromBase64(assetId);
            } catch (IllegalArgumentException ex) {
                throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Each 'assetId' value must be Base64 encoded.");
            }
        }
    }

    @Operation(summary = "Returns a list of Asset Administration Shell IDs linked to specific asset identifiers or the global asset ID (not implemented)")
    @PostMapping(value = "/lookup/shellsByAssetLink", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<String> searchAllAssetAdministrationShellIdsByAssetLink() {
        throw new MethodNotImplementedException();
    }

    //region Hidden Methods | Not relevant for IRS
    @Hidden
    @RequestMapping(value = "/lookup/shells/{aasIdentifier}",
            method = {RequestMethod.GET, RequestMethod.POST, RequestMethod.DELETE})
    public ResponseEntity<Void> assetLinksOfShellNotSupported() {
        throw new MethodNotSupportedException();
    }
    //endregion Hidden Methods | Not relevant for IRS
}
