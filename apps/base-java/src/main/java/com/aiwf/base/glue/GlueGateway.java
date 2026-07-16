package com.aiwf.base.glue;

public interface GlueGateway {

    GlueHealthResult health();

    java.util.Map<String, Object> capabilities();

    GlueRunResult runReference(String jobId, GlueRunReferenceReq request);
}
