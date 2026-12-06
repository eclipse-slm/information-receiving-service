package org.eclipse.slm.irs.api.aas;

import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.enums.ParameterIn;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.eclipse.slm.aas.core.query.AasQuery;
import org.eclipse.slm.irs.services.submodelrepository.SubmodelRepositoryService;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.util.List;

/**
 * Queries the submodels of the first configured AAS server that supports the query ({@code POST /query/submodels},
 * API V3.1). The application serves it itself; the endpoint of {@code aas.server} speaks V3.0 and does not claim
 * {@code /query}.
 */
@RestController
@Tag(name = "Submodel Repository API")
public class SubmodelRepositoryQueryApiController {

    private final SubmodelRepositoryService submodelRepositoryService;

    public SubmodelRepositoryQueryApiController(SubmodelRepositoryService submodelRepositoryService) {
        this.submodelRepositoryService = submodelRepositoryService;
    }

    @Operation(summary = "Returns all Submodels that conform to the input query")
    @PostMapping(value = "/query/submodels",
            consumes = {MediaType.APPLICATION_JSON_VALUE, MediaType.TEXT_PLAIN_VALUE},
            produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<String> querySubmodels(
            @Parameter(in = ParameterIn.QUERY, description = "The maximum number of elements in the response array",
                    schema = @Schema(minimum = "1"))
            @RequestParam(value = "limit", required = false, defaultValue = "100") Integer limit,
            @Parameter(in = ParameterIn.QUERY, description = "A server-generated identifier that specifies from which position the result listing should continue")
            @RequestParam(value = "cursor", required = false) String cursorBase64UrlEncoded,
            @Parameter(in = ParameterIn.DEFAULT, description = "Query object", required = true)
            @RequestBody String query) {
        if (limit != null && limit < 1) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "limit must be at least 1");
        }

        AasQuery aasQuery;
        try {
            aasQuery = AasQuery.parse(query);
        } catch (IllegalArgumentException e) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Invalid query: " + e.getMessage(), e);
        }

        var page = this.submodelRepositoryService.querySubmodels(limit, cursorBase64UrlEncoded, aasQuery)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Queried submodels could not be found!"));

        // a query with $select "id" returns identifiers instead of submodels
        List<?> result = page.items().isEmpty() ? page.identifiers() : page.items();
        return AasResponses.pagedResult(result, page.nextCursor().orElse(null));
    }

}
