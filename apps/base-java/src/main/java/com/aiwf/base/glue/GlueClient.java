package com.aiwf.base.glue;

import com.aiwf.base.config.AppProperties;
import com.aiwf.base.generated.GluePythonApiClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

import java.util.Map;
import java.util.function.Supplier;

@Component
public class GlueClient implements GlueGateway {
    private static final Logger log = LoggerFactory.getLogger(GlueClient.class);

    private final GluePythonApiClient client;
    private final int glueHealthMaxAttempts;
    private final long glueRetryDelayMs;

    public GlueClient(AppProperties props, RestClient.Builder restClientBuilder) {
        RestClient transport = restClientBuilder
                .requestFactory(GlueClientSupport.createRequestFactory(
                        props.getGlueConnectTimeoutMs(),
                        props.getGlueReadTimeoutMs()
                ))
                .baseUrl(props.getGlueUrl())
                .build();
        this.client = new GluePythonApiClient(transport);
        this.glueHealthMaxAttempts = GlueClientSupport.sanitizePositive(props.getGlueHealthMaxAttempts(), 3);
        this.glueRetryDelayMs = Math.max(0L, props.getGlueRetryDelayMs());
    }

    @Override
    @SuppressWarnings("unchecked")
    public GlueRunResult runReference(String jobId, GlueRunReferenceReq request) {
        Map<String, String> pathParameters = Map.of("job_id", jobId);
        String operation = GluePythonApiClient.OPERATION_RUN_REFERENCE;
        Map<String, Object> response = executeWithRetry(
                client.operationMethod(operation),
                client.operationPath(operation, pathParameters),
                1,
                () -> client.runReference(request == null ? Map.of() : request, pathParameters)
        );
        return GlueRunResult.fromMap(response, jobId, "");
    }

    @Override
    @SuppressWarnings("unchecked")
    public GlueHealthResult health() {
        String operation = GluePythonApiClient.OPERATION_HEALTH;
        Map<String, Object> response = executeWithRetry(
                client.operationMethod(operation),
                client.operationPath(operation, Map.of()),
                glueHealthMaxAttempts,
                () -> client.health(null, Map.of())
        );
        return GlueHealthResult.fromMap(response);
    }

    @Override
    @SuppressWarnings("unchecked")
    public Map<String, Object> capabilities() {
        String operation = GluePythonApiClient.OPERATION_CAPABILITIES;
        return executeWithRetry(
                client.operationMethod(operation),
                client.operationPath(operation, Map.of()),
                glueHealthMaxAttempts,
                () -> client.capabilities(null, Map.of())
        );
    }

    private <T> T executeWithRetry(String method, String path, int maxAttempts, Supplier<T> action) {
        return GlueClientSupport.executeWithRetry(
                log,
                method,
                path,
                maxAttempts,
                glueRetryDelayMs,
                action
        );
    }
}
