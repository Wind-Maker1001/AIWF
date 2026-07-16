package com.aiwf.base.service;

import com.aiwf.base.db.JobRepository;
import com.aiwf.base.db.model.AuditEvent;
import com.aiwf.base.db.model.JobRow;
import com.aiwf.base.db.model.JobStatus;
import com.aiwf.base.db.model.StepRow;
import com.aiwf.base.db.model.StepStatus;
import com.aiwf.base.db.model.StepTransitionResult;
import com.aiwf.base.glue.GlueGateway;
import com.aiwf.base.glue.GlueRunResult;
import com.aiwf.base.web.ApiException;
import com.aiwf.base.web.dto.StepFailReq;
import com.aiwf.base.web.dto.StepFailResp;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.test.util.ReflectionTestUtils;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class JobServiceTest {

    @Mock
    private JobRepository jobs;

    @Mock
    private JobStatusService jobStatus;

    @Mock
    private GlueGateway glue;

    private JobService service;

    @BeforeEach
    void setUp() throws Exception {
        service = new JobService(jobs, jobStatus, glue);
        Path busRoot = Files.createTempDirectory("aiwf-jobservice-test");
        ReflectionTestUtils.setField(service, "jobsBusRoot", busRoot.toString());
    }

    @Test
    void manualStepFailAlsoUpdatesJobStatus() {
        when(jobs.getJob("job1")).thenReturn(new JobRow("job1", null, "owner", JobStatus.RUNNING));
        when(jobs.markStepFailed("job1", "step1", "boom"))
                .thenReturn(new StepTransitionResult(
                        new StepRow("job1", "step1", StepStatus.FAILED, null, null, "v1", "{}", null, null, null, "boom"),
                        true
                ));

        StepFailResp out = service.stepFail("job1", "step1", "manual", new StepFailReq(null, "boom"));

        assertThat(out.ok()).isTrue();
        assertThat(out.jobId()).isEqualTo("job1");
        assertThat(out.stepId()).isEqualTo("step1");
        verify(jobStatus).onStepFail("job1");
        verify(jobs).audit(new AuditEvent("job1", "manual", "STEP_FAIL", "step1", "boom"));
    }

    @Test
    void manualStepFailRejectsUnknownStep() {
        when(jobs.getJob("job1")).thenReturn(new JobRow("job1", null, "owner", JobStatus.RUNNING));
        when(jobs.markStepFailed("job1", "missing", "boom"))
                .thenReturn(new StepTransitionResult(null, false));

        assertThatThrownBy(() -> service.stepFail("job1", "missing", "manual", new StepFailReq(null, "boom")))
                .isInstanceOf(ApiException.class)
                .hasMessageContaining("step not found");

        verify(jobStatus, never()).onStepFail("job1");
    }

    @Test
    void manualStepFailRejectsDoneStep() {
        when(jobs.getJob("job1")).thenReturn(new JobRow("job1", null, "owner", JobStatus.RUNNING));
        when(jobs.markStepFailed("job1", "step1", "boom"))
                .thenReturn(new StepTransitionResult(
                        new StepRow("job1", "step1", StepStatus.DONE, null, null, "v1", "{}", null, null, "abc123", null),
                        false
                ));

        assertThatThrownBy(() -> service.stepFail("job1", "step1", "manual", new StepFailReq(null, "boom")))
                .isInstanceOf(ApiException.class)
                .hasMessageContaining("cannot transition to FAILED");

        verify(jobStatus, never()).onStepFail("job1");
        verify(jobs, never()).audit(org.mockito.ArgumentMatchers.any());
    }

    @Test
    void manualStepFailIsIdempotentWhenAlreadyFailed() {
        when(jobs.getJob("job1")).thenReturn(new JobRow("job1", null, "owner", JobStatus.RUNNING));
        when(jobs.markStepFailed("job1", "step1", "boom"))
                .thenReturn(new StepTransitionResult(
                        new StepRow("job1", "step1", StepStatus.FAILED, null, null, "v1", "{}", null, null, null, "boom"),
                        false
                ));

        StepFailResp out = service.stepFail("job1", "step1", "manual", new StepFailReq(null, "boom"));

        assertThat(out.ok()).isTrue();
        verify(jobStatus, never()).onStepFail("job1");
        verify(jobs, never()).audit(org.mockito.ArgumentMatchers.any());
    }

    @Test
    void manualStepFailRejectsUnknownJob() {
        when(jobs.getJob("missing-job")).thenReturn(null);

        assertThatThrownBy(() -> service.stepFail("missing-job", "step1", "manual", new StepFailReq(null, "boom")))
                .isInstanceOf(ApiException.class)
                .hasMessageContaining("job not found");

        verifyNoInteractions(jobStatus);
        verify(glue, never()).health();
    }

    @Test
    void listStepsRejectsUnknownJob() {
        when(jobs.getJob("missing-job")).thenReturn(null);

        assertThatThrownBy(() -> service.listSteps("missing-job"))
                .isInstanceOf(ApiException.class)
                .hasMessageContaining("job not found");
    }

    @Test
    void runWorkflowReferenceDispatchesPublishedReferenceWithoutLegacyVersionParam() {
        when(jobs.getJob("job1")).thenReturn(new JobRow("job1", null, "owner", JobStatus.RUNNING));
        when(glue.runReference(org.mockito.ArgumentMatchers.eq("job1"), any()))
                .thenReturn(GlueRunResult.fromMap(Map.of("ok", true, "job_id", "job1", "version_id", "ver_finance_001"), "job1", ""));

        org.mockito.ArgumentCaptor<com.aiwf.base.glue.GlueRunReferenceReq> reqCap =
                org.mockito.ArgumentCaptor.forClass(com.aiwf.base.glue.GlueRunReferenceReq.class);

        GlueRunResult out = service.runWorkflowReference("job1", "ver_finance_001", "ops", "v3", Map.of("region", "cn"));

        assertThat(out.isOk()).isTrue();
        verify(glue).runReference(org.mockito.ArgumentMatchers.eq("job1"), reqCap.capture());
        com.aiwf.base.glue.GlueRunReferenceReq req = reqCap.getValue();
        assertThat(req.publishedVersionId()).isEqualTo("ver_finance_001");
        assertThat(req.rulesetVersion()).isEqualTo("v3");
        assertThat(req.params())
                .containsEntry("region", "cn")
                .doesNotContainKeys("version_id", "published_version_id");
    }

    @Test
    void createJobFailsWhenDirectoriesCannotBePrepared() throws Exception {
        when(jobs.createJob("owner")).thenReturn("job1");
        Path busRootFile = Files.createTempFile("aiwf-jobservice-bus-file", ".tmp");
        ReflectionTestUtils.setField(service, "jobsBusRoot", busRootFile.toString());

        assertThatThrownBy(() -> service.createJob("owner"))
                .isInstanceOf(ApiException.class)
                .hasMessageContaining("failed to prepare job directories");

        verify(jobs).audit(argThat(event ->
                event != null
                        && "job1".equals(event.jobId())
                        && "owner".equals(event.actor())
                        && "JOB_DIRS_FAIL".equals(event.action())
                        && event.stepId() == null
                        && String.valueOf(event.detailJson()).contains("failed to prepare job directories")
        ));
        verify(jobStatus).onStepFail("job1");
        verifyNoInteractions(glue);
    }

    @Test
    void runWorkflowReferenceReturnsFailureWhenDirectoriesCannotBePrepared() throws Exception {
        when(jobs.getJob("job1")).thenReturn(new JobRow("job1", null, "owner", JobStatus.RUNNING));
        Path busRootFile = Files.createTempFile("aiwf-jobservice-bus-file", ".tmp");
        ReflectionTestUtils.setField(service, "jobsBusRoot", busRootFile.toString());

        GlueRunResult out = service.runWorkflowReference("job1", "ver_cleaning_001", "ops", "v1", Map.of("sample", true));

        assertThat(out.isOk()).isFalse();
        assertThat(out.getError()).isEqualTo("failed to prepare job directories");
        verify(jobs).audit(argThat(event ->
                event != null
                        && "job1".equals(event.jobId())
                        && "ops".equals(event.actor())
                        && "JOB_DIRS_FAIL".equals(event.action())
                        && event.stepId() == null
        ));
        verify(jobStatus).onStepFail("job1");
        verify(glue, never()).runReference(org.mockito.ArgumentMatchers.anyString(), any());
    }
}
