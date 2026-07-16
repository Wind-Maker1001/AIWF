package com.aiwf.base.config;

import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.stereotype.Component;

@Component("runtimeRelease")
public final class RuntimeReleaseHealthIndicator implements HealthIndicator {
    private final AppProperties properties;

    public RuntimeReleaseHealthIndicator(AppProperties properties) {
        this.properties = properties;
    }

    @Override
    public Health health() {
        return Health.up()
                .withDetail("release_version", properties.getReleaseVersion())
                .withDetail("contract_version", properties.getContractVersion())
                .build();
    }
}
