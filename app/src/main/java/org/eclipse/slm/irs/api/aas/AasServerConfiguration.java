package org.eclipse.slm.irs.api.aas;

import org.eclipse.slm.aas.core.version.ApiVersion;
import org.eclipse.slm.aas.server.core.endpoint.AasEndpoint;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class AasServerConfiguration {

    /**
     * The shell and submodel repository of the IRS at the root of the service ({@code /shells/{id}},
     * {@code /submodels/{id}}, ...), served by the AAS SDK. It speaks API V3.0 like the SLM registries and
     * repositories. The registry, discovery and query APIs stay with the application's own controllers: they are not
     * part of {@code aas.server}.
     */
    @Bean
    public AasEndpoint irsEndpoint(AggregatedShellProvider shells, AggregatedSubmodelProvider submodels) {
        return AasEndpoint.builder("")
                .apiVersion(ApiVersion.V3_0)
                .shells(shells)
                .submodels(submodels)
                .build();
    }
}
