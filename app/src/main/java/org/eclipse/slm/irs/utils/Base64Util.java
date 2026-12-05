package org.eclipse.slm.irs.utils;

import java.nio.charset.StandardCharsets;
import java.util.Base64;

public class Base64Util {

    public static String encodeToBase64(byte[] data) {
        return Base64.getEncoder().encodeToString(data);
    }

    public static String decodeFromBase64(String base64String) {
        byte[] decodedBytes = Base64.getDecoder().decode(base64String);
        return new String(decodedBytes);
    }

    /**
     * Decodes an identifier of a path: Base64URL as the specification says; the standard alphabet ({@code +},
     * {@code /}), which the IRS accepted before, is accepted as well.
     *
     * @throws IllegalArgumentException if the value is not Base64
     */
    public static String decodeIdentifier(String encoded) {
        var urlSafe = encoded.replace('+', '-').replace('/', '_');
        return new String(Base64.getUrlDecoder().decode(urlSafe), StandardCharsets.UTF_8);
    }

}
