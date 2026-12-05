package org.eclipse.slm.irs.api.aas;

import org.eclipse.slm.aas.core.json.AasJson;
import org.eclipse.slm.irs.utils.Base64Util;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.server.ResponseStatusException;

import java.util.List;

/**
 * Helpers of the application's own controllers (registry, discovery and query). AAS4J objects are written with the
 * SDK's AAS4J mapper; Spring's {@code ObjectMapper} does not know the AAS4J interfaces.
 */
final class AasResponses {

    private AasResponses() {
    }

    static ResponseEntity<String> json(Object body) {
        return ResponseEntity.ok().contentType(MediaType.APPLICATION_JSON).body(toJson(body));
    }

    /** A {@code PagedResult}: {@code paging_metadata} (with the cursor, if there is a next page) and {@code result}. */
    static ResponseEntity<String> pagedResult(List<?> result, String nextCursor) {
        var mapper = AasJson.mapper();
        var body = mapper.createObjectNode();
        var pagingMetadata = body.putObject("paging_metadata");
        if (nextCursor != null) {
            pagingMetadata.put("cursor", nextCursor);
        }
        var resultNode = body.putArray("result");
        // element by element: the AAS4J mapper needs the type of each element to write its modelType
        result.forEach(element -> resultNode.add(mapper.valueToTree(element)));
        return json(body);
    }

    static String decodeIdentifier(String encoded) {
        try {
            return Base64Util.decodeIdentifier(encoded);
        } catch (IllegalArgumentException e) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "The identifier must be Base64URL encoded");
        }
    }

    private static String toJson(Object body) {
        try {
            return AasJson.mapper().writeValueAsString(body);
        } catch (com.fasterxml.jackson.core.JsonProcessingException e) {
            throw new IllegalStateException("Could not write the response", e);
        }
    }
}
