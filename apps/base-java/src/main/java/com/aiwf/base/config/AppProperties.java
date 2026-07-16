package com.aiwf.base.config;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.PositiveOrZero;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;


@Validated
@ConfigurationProperties(prefix = "aiwf")
public class AppProperties {
    @NotBlank
    private String releaseVersion = "0.1.0";
    @NotBlank
    private String contractVersion = "workflow.v1";
    @NotBlank
    private String root;
    @NotBlank
    private String bus;
    @NotBlank
    private String lake;
    @NotBlank
    private String glueUrl;
    @NotBlank
    private String accelUrl;
    private String apiKey;
    @Min(1)
    private int glueConnectTimeoutMs = 3000;
    @Min(1)
    private int glueReadTimeoutMs = 30000;
    @Min(1)
    private int glueHealthMaxAttempts = 3;
    @PositiveOrZero
    private long glueRetryDelayMs = 250L;
    @Min(1)
    private int accelConnectTimeoutMs = 3000;
    @Min(1)
    private int accelReadTimeoutMs = 30000;

    public String getReleaseVersion() { return releaseVersion; }
    public void setReleaseVersion(String releaseVersion) { this.releaseVersion = releaseVersion; }

    public String getContractVersion() { return contractVersion; }
    public void setContractVersion(String contractVersion) { this.contractVersion = contractVersion; }

    public String getRoot() { return root; }
    public void setRoot(String root) { this.root = root; }

    public String getBus() { return bus; }
    public void setBus(String bus) { this.bus = bus; }

    public String getLake() { return lake; }
    public void setLake(String lake) { this.lake = lake; }

    public String getGlueUrl() { return glueUrl; }
    public void setGlueUrl(String glueUrl) { this.glueUrl = glueUrl; }

    public String getAccelUrl() { return accelUrl; }
    public void setAccelUrl(String accelUrl) { this.accelUrl = accelUrl; }

    public String getApiKey() { return apiKey; }
    public void setApiKey(String apiKey) { this.apiKey = apiKey; }

    public int getGlueConnectTimeoutMs() { return glueConnectTimeoutMs; }
    public void setGlueConnectTimeoutMs(int glueConnectTimeoutMs) { this.glueConnectTimeoutMs = glueConnectTimeoutMs; }

    public int getGlueReadTimeoutMs() { return glueReadTimeoutMs; }
    public void setGlueReadTimeoutMs(int glueReadTimeoutMs) { this.glueReadTimeoutMs = glueReadTimeoutMs; }

    public int getGlueHealthMaxAttempts() { return glueHealthMaxAttempts; }
    public void setGlueHealthMaxAttempts(int glueHealthMaxAttempts) { this.glueHealthMaxAttempts = glueHealthMaxAttempts; }

    public long getGlueRetryDelayMs() { return glueRetryDelayMs; }
    public void setGlueRetryDelayMs(long glueRetryDelayMs) { this.glueRetryDelayMs = glueRetryDelayMs; }

    public int getAccelConnectTimeoutMs() { return accelConnectTimeoutMs; }
    public void setAccelConnectTimeoutMs(int accelConnectTimeoutMs) { this.accelConnectTimeoutMs = accelConnectTimeoutMs; }

    public int getAccelReadTimeoutMs() { return accelReadTimeoutMs; }
    public void setAccelReadTimeoutMs(int accelReadTimeoutMs) { this.accelReadTimeoutMs = accelReadTimeoutMs; }
}
