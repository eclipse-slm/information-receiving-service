package org.eclipse.slm.irs.config;

import tools.jackson.databind.PropertyNamingStrategies;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.dataformat.yaml.YAMLMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.io.File;
import java.io.IOException;

@Configuration
public class ConfigLoader {

    private final static Logger LOG = LoggerFactory.getLogger(ConfigLoader.class);

    private final String configFilePath;

    public ConfigLoader(@Value("${config.file-path:}")String configFilePath) {
        this.configFilePath = configFilePath;
    }

    @Bean
    public AasServersConfig aasServersConfig() throws IOException {
        String appConfigEnv = System.getenv("APP_CONFIG");
        if (appConfigEnv != null && !appConfigEnv.isEmpty()) {
            // Load config from environment variable 'APP_CONFIG'
            try {
                var jsonMapper = JsonMapper.builder()
                        .propertyNamingStrategy(PropertyNamingStrategies.KEBAB_CASE)
                        .build();
                var appConfig = jsonMapper.readValue(appConfigEnv, AasServersConfig.class);
                return appConfig;
            } catch (Exception e) {
                LOG.error("Failed to parse APP_CONFIG environment variable: " + e.getMessage());
                throw e;
            }
        } else {
            // Load config from YAML
            var yamlMapper = YAMLMapper.builder()
                    .propertyNamingStrategy(PropertyNamingStrategies.KEBAB_CASE)
                    .build();

            File externalFile = new File(this.configFilePath);
            if (externalFile.exists()) {
                return yamlMapper.readValue(externalFile, AasServersConfig.class);
            }

            var classpathStream = getClass().getClassLoader().getResourceAsStream(configFilePath.replace("classpath:", ""));
            if (classpathStream != null) {
                var config = yamlMapper.readValue(classpathStream, AasServersConfig.class);
                return config;
            }
        }

        throw new RuntimeException("Failed to load config from environment variable 'APP_CONFIG' or file path: " + this.configFilePath);
    }

}
