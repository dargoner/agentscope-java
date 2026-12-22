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
package io.agentscope.extensions.sandbox.opensandbox;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.agentscope.harness.agent.sandbox.ExecResult;
import io.agentscope.harness.agent.sandbox.SandboxException;
import io.agentscope.harness.agent.sandbox.WorkspaceSpec;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class OpenSandboxTest {
    @Test
    void startCreatesWhenStateHasNoId() throws Exception {
        Fixture fixture = fixture();

        fixture.sandbox.start();

        assertEquals(1, fixture.sdk.createCalls);
        assertEquals("created-id", fixture.state.getSandboxId());
    }

    @Test
    void startCreatesWorkspaceFromExistingRootDirectory() throws Exception {
        Fixture fixture = fixture();

        fixture.sandbox.start();

        assertEquals("/", fixture.sdk.handle.workingDirectories.get(0));
    }

    @Test
    void startRecreatesOnlyAfterExplicitNotFound() throws Exception {
        Fixture fixture = fixture();
        fixture.state.setSandboxId("gone");
        fixture.sdk.connectFailure = new NotFoundException();

        fixture.sandbox.start();

        assertEquals(1, fixture.sdk.connectCalls);
        assertEquals(1, fixture.sdk.createCalls);
        assertEquals("created-id", fixture.state.getSandboxId());
    }

    @Test
    void startDoesNotRecreateAfterConnectionFailure() {
        Fixture fixture = fixture();
        fixture.state.setSandboxId("temporarily-unreachable");
        fixture.sdk.connectFailure = new IOException("timeout");

        assertThrows(Exception.class, fixture.sandbox::start);
        assertEquals(0, fixture.sdk.createCalls);
    }

    @Test
    void startExistingNeverRecreatesAfterNotFound() {
        Fixture fixture = fixture();
        fixture.state.setSandboxId("gone");
        fixture.sdk.connectFailure = new NotFoundException();

        assertThrows(NotFoundException.class, fixture.sandbox::startExisting);

        assertEquals(1, fixture.sdk.connectCalls);
        assertEquals(0, fixture.sdk.createCalls);
    }

    @Test
    void ownedResumeRenewsProviderTimeout() throws Exception {
        Fixture fixture = fixture();
        fixture.state.setSandboxId("retained");
        fixture.state.setSandboxTimeoutSeconds(900);

        fixture.sandbox.start();

        assertEquals(1, fixture.sdk.connectCalls);
        assertEquals(List.of(Duration.ofSeconds(900)), fixture.sdk.handle.renewedTimeouts);
    }

    @Test
    void nonOwnedResumeDoesNotRenewProviderTimeout() throws Exception {
        Fixture fixture = fixture();
        fixture.state.setSandboxId("external");
        fixture.state.setSandboxOwned(false);

        fixture.sandbox.start();

        assertEquals(1, fixture.sdk.connectCalls);
        assertTrue(fixture.sdk.handle.renewedTimeouts.isEmpty());
    }

    @Test
    void createDoesNotRenewProviderTimeout() throws Exception {
        Fixture fixture = fixture();

        fixture.sandbox.start();

        assertEquals(1, fixture.sdk.createCalls);
        assertTrue(fixture.sdk.handle.renewedTimeouts.isEmpty());
    }

    @Test
    void renewFailureClosesConnectedHandle() {
        Fixture fixture = fixture();
        fixture.state.setSandboxId("retained");
        fixture.sdk.handle.renewFailure = new IOException("renew failed");

        assertThrows(IOException.class, fixture.sandbox::start);

        assertEquals(1, fixture.sdk.handle.closeCalls);
        assertEquals(0, fixture.sdk.createCalls);
    }

    @Test
    void notFoundFromRenewDoesNotRecreateSandbox() {
        Fixture fixture = fixture();
        fixture.state.setSandboxId("retained");
        fixture.sdk.handle.renewFailure = new NotFoundException();

        assertThrows(NotFoundException.class, fixture.sandbox::start);

        assertEquals(1, fixture.sdk.connectCalls);
        assertEquals(0, fixture.sdk.createCalls);
        assertEquals("retained", fixture.state.getSandboxId());
    }

    @Test
    void shutdownKillsOwnedSandboxByIdAfterHandleWasClosed() throws Exception {
        Fixture fixture = fixture();
        fixture.sandbox.start();

        fixture.sandbox.stop();
        fixture.sandbox.shutdown();

        assertEquals(1, fixture.sdk.handle.closeCalls);
        assertEquals(List.of("created-id"), fixture.sdk.killedIds);
        assertNull(fixture.state.getSandboxId());
        assertFalse(fixture.state.isWorkspaceRootReady());
    }

    @Test
    void disconnectIsIdempotentAndOnlyClosesLocalHandle() throws Exception {
        Fixture fixture = fixture();
        fixture.sandbox.start();

        fixture.sandbox.disconnect();
        fixture.sandbox.disconnect();

        assertEquals(1, fixture.sdk.handle.closeCalls);
        assertTrue(fixture.sdk.killedIds.isEmpty());
        assertTrue(fixture.sdk.handle.commands.stream().noneMatch(c -> c.contains("tar -cf")));
    }

    @Test
    void createPassesMetadataAndNativeSnapshotToSdk() throws Exception {
        Fixture fixture = fixture();
        fixture.state.setRestoreSnapshotId("snapshot-1");
        fixture.state.setMetadata(Map.of("agentscope.workspace-id", "workspace-1"));

        fixture.sandbox.start();

        assertEquals("snapshot-1", fixture.sdk.createdState.getRestoreSnapshotId());
        assertEquals(
                "workspace-1",
                fixture.sdk.createdState.getMetadata().get("agentscope.workspace-id"));
    }

    @Test
    void imageRecreateClearsProjectionHashButSnapshotRecreatePreservesIt() throws Exception {
        Fixture image = fixture();
        image.state.setSandboxId("gone-image");
        image.state.setWorkspaceProjectionHash("old-hash");
        image.sdk.connectFailure = new NotFoundException();

        image.sandbox.start();

        assertNull(image.state.getWorkspaceProjectionHash());

        Fixture snapshot = fixture();
        snapshot.state.setSandboxId("gone-snapshot");
        snapshot.state.setRestoreSnapshotId("snapshot-1");
        snapshot.state.setWorkspaceRootReady(true);
        snapshot.state.setWorkspaceProjectionHash("snapshot-hash");
        snapshot.sdk.connectFailure = new NotFoundException();

        snapshot.sandbox.start();

        assertEquals("snapshot-hash", snapshot.state.getWorkspaceProjectionHash());
    }

    @Test
    void nonZeroExecUsesHarnessExceptionContract() throws Exception {
        Fixture fixture = fixture();
        fixture.sandbox.start();
        fixture.sdk.handle.nextResult = new ExecResult(7, "out", "bad", false);

        SandboxException.ExecException error =
                assertThrows(
                        SandboxException.ExecException.class,
                        () -> fixture.sandbox.exec(null, "false", 5));

        assertEquals(7, error.getExitCode());
        assertEquals("out", error.getStdout());
        assertEquals("bad", error.getStderr());
    }

    @Test
    void nativeFileTransferCreatesParentAndPreservesBinaryBytes() throws Exception {
        Fixture fixture = fixture();
        fixture.sandbox.start();
        byte[] bytes = new byte[] {0, 1, 2, (byte) 255};

        fixture.sandbox.uploadFile("/workspace/nested/data.bin", bytes);

        assertArrayEquals(bytes, fixture.sandbox.downloadFile("/workspace/nested/data.bin"));
        assertTrue(fixture.sdk.handle.commands.stream().anyMatch(c -> c.contains("mkdir -p")));
    }

    @Test
    void cleanupAfterStartFailureKillsOnlySandboxCreatedDuringStart() throws Exception {
        Fixture fixture = fixture();
        fixture.sandbox.start();

        fixture.sandbox.cleanupAfterStartFailure();

        assertEquals(List.of("created-id"), fixture.sdk.killedIds);
        assertNull(fixture.state.getSandboxId());
    }

    @Test
    void cleanupAfterStartFailurePreservesReusedSandbox() throws Exception {
        Fixture fixture = fixture();
        fixture.state.setSandboxId("retained");

        fixture.sandbox.start();
        fixture.sandbox.cleanupAfterStartFailure();

        assertTrue(fixture.sdk.killedIds.isEmpty());
        assertEquals("created-id", fixture.state.getSandboxId());
    }

    @Test
    void nonOwnedStateWithoutSandboxIdIsRejected() {
        Fixture fixture = fixture();
        fixture.state.setSandboxOwned(false);

        assertThrows(SandboxException.SandboxConfigurationException.class, fixture.sandbox::start);
        assertEquals(0, fixture.sdk.createCalls);
    }

    @Test
    void nonOwnedMissingSandboxIsNotRecreated() {
        Fixture fixture = fixture();
        fixture.state.setSandboxId("gone");
        fixture.state.setSandboxOwned(false);
        fixture.sdk.connectFailure = new NotFoundException();

        assertThrows(NotFoundException.class, fixture.sandbox::start);
        assertEquals(0, fixture.sdk.createCalls);
    }

    @Test
    void hydrateUploadsTarExtractsAndCleansTemporaryFile() throws Exception {
        Fixture fixture = fixture();
        fixture.sandbox.start();

        fixture.sandbox.hydrateWorkspace(new ByteArrayInputStream(new byte[] {1, 2, 3}));

        assertTrue(fixture.sdk.handle.commands.stream().anyMatch(c -> c.contains("tar -xpf")));
        assertTrue(fixture.sdk.handle.commands.stream().anyMatch(c -> c.contains("rm -f")));
    }

    private static Fixture fixture() {
        OpenSandboxState state = new OpenSandboxState();
        state.setSessionId("session-1");
        WorkspaceSpec workspace = new WorkspaceSpec();
        workspace.setRoot("/workspace");
        state.setWorkspaceSpec(workspace);
        RecordingSdk sdk = new RecordingSdk();
        return new Fixture(state, sdk, new OpenSandbox(state, new OpenSandboxClientOptions(), sdk));
    }

    private record Fixture(OpenSandboxState state, RecordingSdk sdk, OpenSandbox sandbox) {}

    private static final class NotFoundException extends Exception {}

    private static final class RecordingSdk implements OpenSandboxSdk {
        private int createCalls;
        private int connectCalls;
        private Exception connectFailure;
        private OpenSandboxState createdState;
        private final List<String> killedIds = new ArrayList<>();
        private final RecordingHandle handle = new RecordingHandle();

        @Override
        public Handle create(OpenSandboxState state, OpenSandboxClientOptions options) {
            createCalls++;
            createdState = state;
            return handle;
        }

        @Override
        public Handle connect(String sandboxId, OpenSandboxClientOptions options) throws Exception {
            connectCalls++;
            if (connectFailure != null) throw connectFailure;
            return handle;
        }

        @Override
        public void kill(String sandboxId, OpenSandboxClientOptions options) {
            killedIds.add(sandboxId);
        }

        @Override
        public boolean isNotFound(Throwable error) {
            return error instanceof NotFoundException;
        }
    }

    private static final class RecordingHandle implements OpenSandboxSdk.Handle {
        private final List<String> commands = new ArrayList<>();
        private final List<String> workingDirectories = new ArrayList<>();
        private final Map<String, byte[]> files = new HashMap<>();
        private ExecResult nextResult = new ExecResult(0, "", "", false);
        private int closeCalls;
        private Exception renewFailure;
        private final List<Duration> renewedTimeouts = new ArrayList<>();

        @Override
        public String id() {
            return "created-id";
        }

        @Override
        public ExecResult exec(String command, String workingDirectory, int timeoutSeconds) {
            commands.add(command);
            workingDirectories.add(workingDirectory);
            ExecResult result = nextResult;
            nextResult = new ExecResult(0, "", "", false);
            return result;
        }

        @Override
        public InputStream read(String absolutePath) {
            return new ByteArrayInputStream(files.getOrDefault(absolutePath, new byte[0]));
        }

        @Override
        public void write(String absolutePath, byte[] content) {
            files.put(absolutePath, content.clone());
        }

        @Override
        public void close() {
            closeCalls++;
        }

        @Override
        public void renew(Duration timeout) throws Exception {
            if (renewFailure != null) {
                throw renewFailure;
            }
            renewedTimeouts.add(timeout);
        }
    }
}
