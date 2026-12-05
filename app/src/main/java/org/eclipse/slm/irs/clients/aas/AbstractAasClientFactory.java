package org.eclipse.slm.irs.clients.aas;

import org.eclipse.slm.aas.clients.core.auth.ApiKeyAuthRequestInterceptor;
import org.eclipse.slm.aas.clients.core.auth.AuthRequestInterceptor;
import org.eclipse.slm.aas.clients.core.auth.BasicAuthRequestInterceptor;
import org.eclipse.slm.aas.clients.core.auth.OAuth2AuthRequestInterceptor;
import org.eclipse.slm.aas.core.version.ApiVersion;
import org.eclipse.slm.irs.config.AasServersConfig;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public abstract class AbstractAasClientFactory<T> {

    private final Map<AasServersConfig.AasServer, T> clients = new ConcurrentHashMap<>();

    protected abstract T createClient(String url, AuthRequestInterceptor authRequestInterceptor, ApiVersion apiVersion);

    protected abstract String getUrl(AasServersConfig.AasServer aasServerConfig);

    /**
     * Returns the client of the AAS server. The client is created on first use and reused afterwards (it keeps the
     * HTTP connections and, for OAuth2, the access token).
     */
    public T create(AasServersConfig.AasServer aasServerConfig) {
        return clients.computeIfAbsent(aasServerConfig, this::build);
    }

    private T build(AasServersConfig.AasServer aasServerConfig) {
        AuthRequestInterceptor authRequestInterceptor = null;
        if (aasServerConfig.getAuth() != null) {
            authRequestInterceptor = switch (aasServerConfig.getAuth().getAuthType()) {
                case "basic" -> new BasicAuthRequestInterceptor(
                        aasServerConfig.getAuth().getUsername(),
                        aasServerConfig.getAuth().getPassword()
                );
                case "oauth2" -> new OAuth2AuthRequestInterceptor(
                        aasServerConfig.getAuth().getTokenUrl(),
                        aasServerConfig.getAuth().getClientId(),
                        aasServerConfig.getAuth().getClientSecret()
                );
                case "apikey" -> new ApiKeyAuthRequestInterceptor(aasServerConfig.getAuth().getApiKey());

                default -> throw new IllegalArgumentException("Unsupported auth type: " + aasServerConfig.getAuth().getAuthType());
            };
        }
        return createClient(this.getUrl(aasServerConfig), authRequestInterceptor, aasServerConfig.resolveApiVersion());
    }
}
