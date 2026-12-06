package org.eclipse.slm.irs.clients.aas;

import org.eclipse.slm.aas.clients.core.auth.AuthRequestInterceptor;
import org.eclipse.slm.aas.clients.shellrepository.AasRepositoryClient;
import org.eclipse.slm.aas.core.version.ApiVersion;
import org.eclipse.slm.irs.config.AasServersConfig;
import org.springframework.stereotype.Component;

@Component
public class ShellRepositoryClientFactory extends AbstractAasClientFactory<AasRepositoryClient> {

    @Override
    protected AasRepositoryClient createClient(String url, AuthRequestInterceptor authRequestInterceptor, ApiVersion apiVersion) {
        return AasRepositoryClient.builder(url)
                .auth(authRequestInterceptor)
                .apiVersion(apiVersion)
                .build();
    }

    @Override
    protected String getUrl(AasServersConfig.AasServer aasServerConfig) {
        return aasServerConfig.getShellRepository();
    }
}
