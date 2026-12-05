package org.eclipse.slm.irs.clients.aas;

import org.eclipse.slm.aas.clients.core.auth.AuthRequestInterceptor;
import org.eclipse.slm.aas.clients.shellregistry.AasRegistryClient;
import org.eclipse.slm.aas.core.version.ApiVersion;
import org.eclipse.slm.irs.config.AasServersConfig;
import org.springframework.stereotype.Component;

@Component
public class ShellRegistryClientFactory extends AbstractAasClientFactory<AasRegistryClient> {

    @Override
    protected AasRegistryClient createClient(String url, AuthRequestInterceptor authRequestInterceptor, ApiVersion apiVersion) {
        return AasRegistryClient.builder(url)
                .auth(authRequestInterceptor)
                .apiVersion(apiVersion)
                .build();
    }

    @Override
    protected String getUrl(AasServersConfig.AasServer aasServerConfig) {
        return aasServerConfig.getShellRegistry();
    }
}
