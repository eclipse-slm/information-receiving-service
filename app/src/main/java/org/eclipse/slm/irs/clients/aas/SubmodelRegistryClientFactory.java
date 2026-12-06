package org.eclipse.slm.irs.clients.aas;

import org.eclipse.slm.aas.clients.core.auth.AuthRequestInterceptor;
import org.eclipse.slm.aas.clients.submodelregistry.SubmodelRegistryClient;
import org.eclipse.slm.aas.core.version.ApiVersion;
import org.eclipse.slm.irs.config.AasServersConfig;
import org.springframework.stereotype.Component;

@Component
public class SubmodelRegistryClientFactory extends AbstractAasClientFactory<SubmodelRegistryClient> {

    @Override
    protected SubmodelRegistryClient createClient(String url, AuthRequestInterceptor authRequestInterceptor, ApiVersion apiVersion) {
        return SubmodelRegistryClient.builder(url)
                .auth(authRequestInterceptor)
                .apiVersion(apiVersion)
                .build();
    }

    @Override
    protected String getUrl(AasServersConfig.AasServer aasServerConfig) {
        return aasServerConfig.getSubmodelRegistry();
    }
}
