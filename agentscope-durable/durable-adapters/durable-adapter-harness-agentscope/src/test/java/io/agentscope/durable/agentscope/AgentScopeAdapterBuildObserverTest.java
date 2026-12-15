/*
 * Copyright 2024-2026 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.agentscope.durable.agentscope;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.agentscope.core.message.Msg;
import io.agentscope.core.message.TextBlock;
import io.agentscope.core.model.ChatResponse;
import io.agentscope.core.model.GenerateOptions;
import io.agentscope.core.model.Model;
import io.agentscope.core.model.ToolSchema;
import io.agentscope.durable.DurableRuntime;
import io.agentscope.durable.DurableTypes.SessionKey;
import io.agentscope.durable.DurableTypes.ThreadKey;
import io.agentscope.durable.DurableTypes.TurnStatus;
import io.agentscope.durable.SessionBackend;
import io.agentscope.durable.agentscope.AgentScopeAdapter.BuildObservation;
import io.agentscope.durable.agentscope.AgentScopeAdapter.BuildObserver;
import io.agentscope.durable.codec.agentscope.AgentScopeCheckpoints;
import io.agentscope.extensions.durable.jdbc.LocalBackend;
import io.agentscope.harness.agent.HarnessAgent;
import io.agentscope.harness.agent.filesystem.spec.LocalFilesystemSpec;
import io.agentscope.harness.agent.filesystem.spec.RemoteFilesystemSpec;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.function.Function;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import reactor.core.publisher.Flux;

class AgentScopeAdapterBuildObserverTest {
    @TempDir Path directory;

    @Test
    void reportsSuccessfulBuildDurationAndBinding() {
        var observations = new CopyOnWriteArrayList<BuildObservation>();
        var key = new SessionKey("user-success", "session-success");
        var adapter =
                adapter(
                        binding -> directory.resolve(binding.context().getUserId()),
                        observations::add);

        try (var backend = LocalBackend.open(directory.resolve("success"));
                var runtime = runtime(backend, adapter)) {
            var turn = runtime.createSession(key, "agent").submit("request", "hello");
            runtime.tick(new ThreadKey(key, "main"));

            assertEquals(TurnStatus.SUCCEEDED, turn.status().status());
        }

        assertEquals(1, observations.size());
        var observation = observations.get(0);
        assertEquals("user-success", observation.binding().context().getUserId());
        assertTrue(observation.succeeded());
        assertNull(observation.failure());
        assertFalse(observation.duration().isNegative());
    }

    @Test
    void reportsHarnessBuildExceptionWithoutReplacingIt() {
        var observations = new CopyOnWriteArrayList<BuildObservation>();
        var key = new SessionKey("user-failure", "session-failure");
        var adapter =
                AgentScopeAdapter.forHarness(
                        ignored ->
                                HarnessAgent.builder()
                                        .name("build-observer-failure")
                                        .model(new ReplyModel())
                                        .filesystem(new LocalFilesystemSpec())
                                        .filesystem(new RemoteFilesystemSpec()),
                        List.of(),
                        observations::add);

        try (var backend = LocalBackend.open(directory.resolve("failure"));
                var runtime = runtime(backend, adapter)) {
            var turn = runtime.createSession(key, "agent").submit("request", "hello");
            runtime.tick(new ThreadKey(key, "main"));

            assertEquals(TurnStatus.FAILED, turn.status().status());
        }

        assertEquals(1, observations.size());
        var observation = observations.get(0);
        assertEquals("user-failure", observation.binding().context().getUserId());
        assertFalse(observation.succeeded());
        assertNotNull(observation.failure());
        assertTrue(observation.failure().getMessage().contains("At most one"));
        assertFalse(observation.duration().isNegative());
    }

    @Test
    void reportsConcurrentBuildsAgainstTheirOwnBindings() throws Exception {
        var observations = new CopyOnWriteArrayList<BuildObservation>();
        var adapter =
                adapter(
                        binding -> directory.resolve(binding.context().getUserId()),
                        observations::add);
        var firstKey = new SessionKey("user-first", "session-first");
        var secondKey = new SessionKey("user-second", "session-second");
        var pool = Executors.newFixedThreadPool(2);

        try (var firstBackend = LocalBackend.open(directory.resolve("first-backend"));
                var secondBackend = LocalBackend.open(directory.resolve("second-backend"));
                var firstRuntime = runtime(firstBackend, adapter);
                var secondRuntime = runtime(secondBackend, adapter)) {
            var first = firstRuntime.createSession(firstKey, "agent").submit("first", "hello");
            var second = secondRuntime.createSession(secondKey, "agent").submit("second", "hello");

            var firstExecution =
                    pool.submit(() -> firstRuntime.tick(new ThreadKey(firstKey, "main")));
            var secondExecution =
                    pool.submit(() -> secondRuntime.tick(new ThreadKey(secondKey, "main")));
            firstExecution.get();
            secondExecution.get();

            assertEquals(TurnStatus.SUCCEEDED, first.status().status());
            assertEquals(TurnStatus.SUCCEEDED, second.status().status());
        } finally {
            pool.shutdownNow();
        }

        assertEquals(2, observations.size());
        assertEquals(
                List.of("user-first", "user-second"),
                observations.stream()
                        .map(observation -> observation.binding().context().getUserId())
                        .sorted()
                        .toList());
        assertTrue(observations.stream().allMatch(BuildObservation::succeeded));
    }

    private AgentScopeAdapter adapter(
            Function<AgentScopeAdapter.Binding, Path> workspace, BuildObserver observer) {
        return AgentScopeAdapter.forHarness(
                binding ->
                        HarnessAgent.builder()
                                .name("build-observer-test")
                                .workspace(workspace.apply(binding))
                                .model(new ReplyModel()),
                List.of(),
                observer);
    }

    private DurableRuntime runtime(SessionBackend backend, AgentScopeAdapter adapter) {
        return DurableRuntime.builder()
                .backend(backend)
                .harness("agent", "v1", adapter)
                .checkpoints("agent", AgentScopeCheckpoints::restore)
                .pollInterval(Duration.ofMillis(1))
                .build();
    }

    private static final class ReplyModel implements Model {
        @Override
        public String getModelName() {
            return "build-observer-test";
        }

        @Override
        public Flux<ChatResponse> stream(
                List<Msg> messages, List<ToolSchema> tools, GenerateOptions options) {
            return Flux.just(
                    ChatResponse.builder()
                            .content(List.of(TextBlock.builder().text("done").build()))
                            .build());
        }
    }
}
