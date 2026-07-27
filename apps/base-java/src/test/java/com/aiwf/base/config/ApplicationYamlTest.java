package com.aiwf.base.config;

import org.junit.jupiter.api.Test;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.core.io.ClassPathResource;
import org.springframework.mock.env.MockEnvironment;

import static org.assertj.core.api.Assertions.assertThat;

class ApplicationYamlTest {

    @Test
    void privateLifecycleApiDefaultsToLoopback() throws Exception {
        var environment = new MockEnvironment();
        var loader = new YamlPropertySourceLoader();
        for (var propertySource : loader.load("application", new ClassPathResource("application.yaml"))) {
            environment.getPropertySources().addLast(propertySource);
        }

        assertThat(environment.getProperty("server.address")).isEqualTo("127.0.0.1");
    }
}
