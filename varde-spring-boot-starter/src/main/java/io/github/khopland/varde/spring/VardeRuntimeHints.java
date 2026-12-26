package io.github.khopland.varde.spring;

import java.sql.Connection;
import java.sql.Statement;
import javax.sql.DataSource;

import io.github.khopland.varde.AdminAction;
import io.github.khopland.varde.BatchInfo;
import io.github.khopland.varde.Diagnosis;
import io.github.khopland.varde.Diagnostic;
import io.github.khopland.varde.Insertion;
import io.github.khopland.varde.LaneBlocking;
import io.github.khopland.varde.Ordering;
import io.github.khopland.varde.Retention;
import io.github.khopland.varde.TaskExplanation;
import io.github.khopland.varde.TaskProgress;
import io.github.khopland.varde.TopicHealthPolicy;
import io.github.khopland.varde.VardeAdmin;
import io.github.khopland.varde.VardeHealth;

import org.jspecify.annotations.Nullable;
import org.springframework.aot.hint.MemberCategory;
import org.springframework.aot.hint.ReflectionHints;
import org.springframework.aot.hint.RuntimeHints;
import org.springframework.aot.hint.RuntimeHintsRegistrar;
import org.springframework.aot.hint.TypeReference;

/**
 * Spring AOT / GraalVM Native Image hints for Varde: registers SQL schema and engine statement
 * scripts, admin UI static assets, reflective HikariCP getters used by {@code PoolInfo} and
 * {@link VardeHeartbeatPool}, Actuator/Admin JSON DTO records (the feed and flow admin APIs' and the dashboard's
 * included), and JDBC
 * dynamic proxies used by
 * {@code SchemaJdbc} for non-default schemas.
 */
public final class VardeRuntimeHints implements RuntimeHintsRegistrar {

    private static final MemberCategory[] DTO_CATEGORIES = {
        MemberCategory.INVOKE_DECLARED_CONSTRUCTORS,
        MemberCategory.INVOKE_PUBLIC_METHODS,
        MemberCategory.ACCESS_DECLARED_FIELDS
    };

    /** {@code varde-workflow} types the flow admin API reads or writes as JSON, by name so the jar stays optional. */
    static final String[] FLOW_DTO_TYPES = {
        "io.github.khopland.varde.spring.VardeWorkflowAdminController$RunsPage",
        "io.github.khopland.varde.spring.VardeWorkflowAdminController$ReasonRequest",
        "io.github.khopland.varde.spring.VardeWorkflowAdminController$ResetRequest",
        "io.github.khopland.varde.spring.VardeWorkflowAdminController$ActionResult",
        "io.github.khopland.varde.workflow.WorkflowAdmin$RunInfo",
        "io.github.khopland.varde.workflow.WorkflowAdmin$JournalEntry",
        "io.github.khopland.varde.workflow.WorkflowAdmin$SignalInfo",
        "io.github.khopland.varde.workflow.WorkflowAdmin$StateEntry",
        "io.github.khopland.varde.workflow.WorkflowAdmin$RunQuery",
        "io.github.khopland.varde.workflow.WorkflowAdmin$ForkPreview",
        "io.github.khopland.varde.workflow.WorkflowAdmin$ForkResult",
        "io.github.khopland.varde.workflow.WorkflowAdmin$PatchResult",
        "io.github.khopland.varde.workflow.WorkflowError",
        "io.github.khopland.varde.workflow.ReplayResult$Problem",
        "io.github.khopland.varde.workflow.ReplayResult$Kind",
        "io.github.khopland.varde.workflow.RunStatus",
        "io.github.khopland.varde.workflow.StepStatus",
        "io.github.khopland.varde.workflow.EventKind"
    };

    /**
     * {@code varde-ui} records the dashboard server writes as JSON with Jackson, by name so the jar stays optional.
     * Its UI is not a Spring MVC app, but it runs in the same native image when the starter serves it.
     */
    static final String[] UI_DTO_TYPES = {
        "io.github.khopland.varde.ui.FlowsUiHandler$CountsDto",
        "io.github.khopland.varde.ui.FlowsUiHandler$RunDto",
        "io.github.khopland.varde.ui.FlowsUiHandler$JournalDto",
        "io.github.khopland.varde.ui.FlowsUiHandler$StateDto",
        "io.github.khopland.varde.ui.FlowsUiHandler$SignalDto",
        "io.github.khopland.varde.ui.FlowsUiHandler$RunDetailDto",
        "io.github.khopland.varde.ui.FlowsUiHandler$ReplayDto",
        "io.github.khopland.varde.ui.FlowsUiHandler$SnapshotDto",
        "io.github.khopland.varde.ui.TasksUiHandler$ReproExportDto",
        "io.github.khopland.varde.ui.UiJson$TopicRow",
        "io.github.khopland.varde.ui.UiJson$DeadLetterRow",
        "io.github.khopland.varde.ui.UiJson$HealthDto",
        "io.github.khopland.varde.ui.UiJson$OutcomeDto",
        "io.github.khopland.varde.ui.UiJson$QueuedTaskDto",
        "io.github.khopland.varde.ui.UiJson$DecodeCheckDto",
        "io.github.khopland.varde.ui.UiJson$AttemptDto",
        "io.github.khopland.varde.ui.UiJson$TaskPayloadDto",
        "io.github.khopland.varde.ui.UiJson$TaskDetailDto",
        "io.github.khopland.varde.ui.UiJson$RateLimitDto",
        "io.github.khopland.varde.ui.UiJson$PreviewDto",
        "io.github.khopland.varde.ui.UiJson$DeletedTopicDto",
        "io.github.khopland.varde.ui.UiQueries$Capabilities",
        "io.github.khopland.varde.ui.UiQueries$TaskPayload",
        "io.github.khopland.varde.ui.UiQueries$ScheduleRow"
    };

    @Override
    public void registerHints(RuntimeHints hints, @Nullable ClassLoader classLoader) {
        hints.resources()
            .registerPattern("io/github/khopland/varde/db/**")
            .registerPattern("io/github/khopland/varde/engine/sql/**")
            .registerPattern("io/github/khopland/varde/resilience/sql/*")
            .registerPattern("io/github/khopland/varde/feed/sql/*")
            .registerPattern("io/github/khopland/varde/workflow/sql/*")
            .registerPattern("io/github/khopland/varde/ui/**");

        ReflectionHints reflection = hints.reflection();
        reflection.registerType(
            TypeReference.of("com.zaxxer.hikari.HikariDataSource"),
            MemberCategory.INVOKE_PUBLIC_METHODS);

        // Core DTOs serialized/deserialized by VardeActuatorEndpoint and VardeAdminController
        registerDtoTypes(reflection,
            VardeHealth.class,
            VardeHealth.Status.class,
            VardeHealth.IssueKind.class,
            VardeHealth.TopicIssue.class,
            TopicHealthPolicy.class,
            Retention.class,
            Ordering.class,
            LaneBlocking.class,
            Insertion.class,
            VardeAdmin.TopicInfo.class,
            VardeAdmin.TopicStats.class,
            VardeAdmin.TopicQueueSnapshot.class,
            VardeAdmin.NodeInfo.class,
            VardeAdmin.ActiveTaskInfo.class,
            VardeAdmin.QueuedTask.class,
            VardeAdmin.QueueState.class,
            VardeAdmin.DeadLetterTask.class,
            VardeAdmin.CompletedTask.class,
            VardeAdmin.Outcome.class,
            VardeAdmin.OutcomeCursor.class,
            VardeAdmin.OutcomeCounts.class,
            VardeAdmin.TaskSummary.class,
            VardeAdmin.RateLimitOverride.class,
            VardeAdmin.ConcurrencyOverride.class,
            VardeAdmin.SelectorScope.class,
            VardeAdmin.ManualTask.class,
            VardeAdmin.DeletedTopic.class,
            VardeAdmin.ReplayResult.class,
            VardeAdmin.AttemptError.class,
            VardeAdmin.LogLine.class,
            VardeAdmin.AttemptKind.class,
            VardeAdmin.IndexStats.class,
            VardeAdmin.DecodeCheck.class,
            VardeAdmin.DeadLetterGroup.class,
            VardeAdmin.PatchPreview.class,
            VardeAdmin.PatchSample.class,
            Diagnostic.class,
            Diagnostic.Severity.class,
            Diagnostic.Location.class,
            Diagnostic.Location.Kind.class,
            Diagnostic.Comparison.class,
            Diagnostic.Fix.class,
            TaskProgress.class,
            BatchInfo.class,
            BatchInfo.State.class,
            TaskExplanation.class,
            TaskExplanation.Reason.class,
            TaskExplanation.Cause.class,
            Diagnosis.class,
            Diagnosis.Finding.class,
            Diagnosis.Problem.class,
            AdminAction.class,
            AdminAction.Kind.class
        );

        // Optional WebMVC / Feed Admin DTOs (registered by name so Native Image builds without optional jars)
        registerOptionalDtoTypes(reflection,
            "io.github.khopland.varde.spring.VardeActuatorEndpoint$QueueTotals",
            "io.github.khopland.varde.spring.VardeAdminController$PauseRequest",
            "io.github.khopland.varde.spring.VardeAdminController$DiscardDeadLettersRequest",
            "io.github.khopland.varde.spring.VardeAdminController$RevivePayloadRequest",
            "io.github.khopland.varde.spring.VardeAdminController$ManualTaskRequest",
            "io.github.khopland.varde.spring.VardeAdminController$SuspendRequest",
            "io.github.khopland.varde.spring.VardeAdminController$BulkActionRequest",
            "io.github.khopland.varde.spring.VardeAdminController$RescheduleRequest",
            "io.github.khopland.varde.spring.VardeAdminController$RateLimitRequest",
            "io.github.khopland.varde.spring.VardeAdminController$ConcurrencyRequest",
            "io.github.khopland.varde.spring.VardeAdminController$QueryRequest",
            "io.github.khopland.varde.spring.VardeAdminController$DryRunRequest",
            "io.github.khopland.varde.spring.VardeAdminController$DryRunResponse",
            "io.github.khopland.varde.spring.VardeFeedAdminController$PauseRequest",
            "io.github.khopland.varde.spring.VardeFeedAdminController$SeekRequest",
            "io.github.khopland.varde.spring.VardeFeedAdminController$ReplayRequest",
            "io.github.khopland.varde.feed.FeedStatus",
            "io.github.khopland.varde.feed.PartitionStatus",
            "io.github.khopland.varde.feed.FeedHistoryEntry",
            "io.github.khopland.varde.feed.ReplayStatus",
            "io.github.khopland.varde.feed.PeekPage",
            // What SequenceJsonFormat writes and PublishedFeedSource reads
            "io.github.khopland.varde.feed.web.SequenceJsonFormat$Document",
            "io.github.khopland.varde.feed.web.PublishedEntry"
        );

        // Optional varde-workflow DTOs served by VardeWorkflowAdminController and VardeWorkflowHealthIndicator
        registerOptionalDtoTypes(reflection, FLOW_DTO_TYPES);

        // Optional varde-ui DTOs written by the dashboard's JSON API
        registerOptionalDtoTypes(reflection, UI_DTO_TYPES);

        // A feed looks up which methods its handler has, also when the handler is Varde's own. See HandlerHints for others
        reflection.registerType(TypeReference.of("io.github.khopland.varde.feed.FeedHandler"));
        reflection.registerType(TypeReference.of("io.github.khopland.varde.feed.RelayHandler"));

        hints.proxies()
            .registerJdkProxy(DataSource.class)
            .registerJdkProxy(Connection.class)
            .registerJdkProxy(Statement.class);
    }

    private static void registerDtoTypes(ReflectionHints reflection, Class<?>... types) {
        for (Class<?> type : types) {
            reflection.registerType(type, DTO_CATEGORIES);
        }
    }

    private static void registerOptionalDtoTypes(ReflectionHints reflection, String... classNames) {
        for (String name : classNames) {
            reflection.registerType(TypeReference.of(name), DTO_CATEGORIES);
        }
    }
}
