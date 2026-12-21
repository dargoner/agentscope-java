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

import com.alibaba.opensandbox.sandbox.domain.models.sandboxes.RenewalPolicy;
import io.agentscope.harness.agent.sandbox.SandboxClient;
import io.agentscope.harness.agent.sandbox.SandboxClientOptions;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Options for the OpenSandbox-backed {@link SandboxClient}. */
public class OpenSandboxClientOptions extends SandboxClientOptions {

    public static final String DEFAULT_IMAGE =
            "sandbox-registry.cn-zhangjiakou.cr.aliyuncs.com/opensandbox/"
                    + "code-interpreter:v1.1.0";

    private String endpoint = "http://localhost:8080";
    private String apiKey;
    private String image = DEFAULT_IMAGE;
    private List<String> entrypoint = List.of();
    private Map<String, String> resourceLimits = Map.of();
    private String restoreSnapshotId;
    private Map<String, String> metadata = Map.of();
    private int sandboxTimeoutSeconds = 600;
    private int readyTimeoutSeconds = 30;
    private int requestTimeoutSeconds = 30;
    private int renewalExtendSeconds;
    private boolean useServerProxy;

    private boolean endpointSet;
    private boolean apiKeySet;
    private boolean imageSet;
    private boolean entrypointSet;
    private boolean resourceLimitsSet;
    private boolean restoreSnapshotIdSet;
    private boolean metadataSet;
    private boolean sandboxTimeoutSecondsSet;
    private boolean readyTimeoutSecondsSet;
    private boolean requestTimeoutSecondsSet;
    private boolean renewalExtendSecondsSet;
    private boolean useServerProxySet;

    @Override
    public String getType() {
        return "opensandbox";
    }

    @Override
    public SandboxClient<? extends SandboxClientOptions> createClient() {
        return new OpenSandboxClient(this, null);
    }

    public String getEndpoint() {
        return endpoint;
    }

    public void setEndpoint(String endpoint) {
        OpenSandboxEndpoint.parse(endpoint);
        this.endpoint = endpoint.trim();
        endpointSet = true;
    }

    public String getApiKey() {
        return apiKey;
    }

    public void setApiKey(String apiKey) {
        this.apiKey = apiKey;
        apiKeySet = apiKey != null;
    }

    public String getImage() {
        return image;
    }

    public void setImage(String image) {
        if (image == null || image.isBlank()) {
            throw new IllegalArgumentException("image must not be blank");
        }
        this.image = image;
        imageSet = true;
    }

    public List<String> getEntrypoint() {
        return List.copyOf(entrypoint);
    }

    public void setEntrypoint(List<String> entrypoint) {
        if (entrypoint == null || entrypoint.stream().anyMatch(String::isBlank)) {
            throw new IllegalArgumentException("entrypoint must not contain blank commands");
        }
        this.entrypoint = List.copyOf(entrypoint);
        entrypointSet = true;
    }

    public Map<String, String> getResourceLimits() {
        return Map.copyOf(resourceLimits);
    }

    public void setResourceLimits(Map<String, String> resourceLimits) {
        if (resourceLimits == null) {
            throw new IllegalArgumentException("resourceLimits must not be null");
        }
        Map<String, String> copy = new LinkedHashMap<>();
        resourceLimits.forEach(
                (key, value) -> {
                    if (key == null || key.isBlank() || value == null || value.isBlank()) {
                        throw new IllegalArgumentException(
                                "resourceLimits must contain nonblank entries");
                    }
                    copy.put(key, value);
                });
        this.resourceLimits = Map.copyOf(copy);
        resourceLimitsSet = true;
    }

    public String getRestoreSnapshotId() {
        return restoreSnapshotId;
    }

    public void setRestoreSnapshotId(String restoreSnapshotId) {
        if (restoreSnapshotId != null && restoreSnapshotId.isBlank()) {
            throw new IllegalArgumentException("restoreSnapshotId must not be blank");
        }
        this.restoreSnapshotId = restoreSnapshotId;
        restoreSnapshotIdSet = true;
    }

    public Map<String, String> getMetadata() {
        return Map.copyOf(metadata);
    }

    public void setMetadata(Map<String, String> metadata) {
        if (metadata == null) {
            throw new IllegalArgumentException("metadata must not be null");
        }
        Map<String, String> copy = new LinkedHashMap<>();
        metadata.forEach(
                (key, value) -> {
                    if (key == null || key.isBlank() || value == null || value.isBlank()) {
                        throw new IllegalArgumentException(
                                "metadata must contain nonblank entries");
                    }
                    copy.put(key, value);
                });
        this.metadata = Map.copyOf(copy);
        metadataSet = true;
    }

    public int getSandboxTimeoutSeconds() {
        return sandboxTimeoutSeconds;
    }

    public void setSandboxTimeoutSeconds(int seconds) {
        requirePositive(seconds, "sandboxTimeoutSeconds");
        this.sandboxTimeoutSeconds = seconds;
        sandboxTimeoutSecondsSet = true;
    }

    public int getReadyTimeoutSeconds() {
        return readyTimeoutSeconds;
    }

    public void setReadyTimeoutSeconds(int seconds) {
        requirePositive(seconds, "readyTimeoutSeconds");
        this.readyTimeoutSeconds = seconds;
        readyTimeoutSecondsSet = true;
    }

    public int getRequestTimeoutSeconds() {
        return requestTimeoutSeconds;
    }

    public void setRequestTimeoutSeconds(int seconds) {
        requirePositive(seconds, "requestTimeoutSeconds");
        this.requestTimeoutSeconds = seconds;
        requestTimeoutSecondsSet = true;
    }

    public int getRenewalExtendSeconds() {
        return renewalExtendSeconds;
    }

    /**
     * Opts into server-side renew-on-access by declaring {@code
     * lifecycle.renewalPolicy.extendSeconds} when the sandbox is created. {@code 0} (the default)
     * leaves the lifecycle policy unset, so the server decides.
     *
     * <p>This only controls the server-side policy. Reusing an owned sandbox still refreshes its
     * provider timeout via an explicit renew on every acquire. The policy is honored only when the
     * server has renew-on-access enabled and traffic reaches it through the ingress gateway;
     * file-system-backed or direct-connection backends reject or ignore it, so the value should be
     * enabled per deployment.
     */
    public void setRenewalExtendSeconds(int seconds) {
        if (seconds != 0
                && (seconds < RenewalPolicy.MIN_EXTEND_SECONDS
                        || seconds > RenewalPolicy.MAX_EXTEND_SECONDS)) {
            throw new IllegalArgumentException(
                    "renewalExtendSeconds must be 0 or between "
                            + RenewalPolicy.MIN_EXTEND_SECONDS
                            + " and "
                            + RenewalPolicy.MAX_EXTEND_SECONDS);
        }
        this.renewalExtendSeconds = seconds;
        renewalExtendSecondsSet = true;
    }

    public boolean isUseServerProxy() {
        return useServerProxy;
    }

    public void setUseServerProxy(boolean useServerProxy) {
        this.useServerProxy = useServerProxy;
        useServerProxySet = true;
    }

    boolean isEndpointSet() {
        return endpointSet;
    }

    boolean isApiKeySet() {
        return apiKeySet;
    }

    boolean isImageSet() {
        return imageSet;
    }

    boolean isEntrypointSet() {
        return entrypointSet;
    }

    boolean isResourceLimitsSet() {
        return resourceLimitsSet;
    }

    boolean isRestoreSnapshotIdSet() {
        return restoreSnapshotIdSet;
    }

    boolean isMetadataSet() {
        return metadataSet;
    }

    boolean isSandboxTimeoutSecondsSet() {
        return sandboxTimeoutSecondsSet;
    }

    boolean isReadyTimeoutSecondsSet() {
        return readyTimeoutSecondsSet;
    }

    boolean isRequestTimeoutSecondsSet() {
        return requestTimeoutSecondsSet;
    }

    boolean isRenewalExtendSecondsSet() {
        return renewalExtendSecondsSet;
    }

    boolean isUseServerProxySet() {
        return useServerProxySet;
    }

    public static OpenSandboxClientOptions copyOf(OpenSandboxClientOptions source) {
        OpenSandboxClientOptions copy = new OpenSandboxClientOptions();
        copy.setEndpoint(source.getEndpoint());
        copy.setApiKey(source.getApiKey());
        copy.setImage(source.getImage());
        copy.setEntrypoint(new ArrayList<>(source.getEntrypoint()));
        copy.setResourceLimits(new LinkedHashMap<>(source.getResourceLimits()));
        copy.setRestoreSnapshotId(source.getRestoreSnapshotId());
        copy.setMetadata(new LinkedHashMap<>(source.getMetadata()));
        copy.setSandboxTimeoutSeconds(source.getSandboxTimeoutSeconds());
        copy.setReadyTimeoutSeconds(source.getReadyTimeoutSeconds());
        copy.setRequestTimeoutSeconds(source.getRequestTimeoutSeconds());
        copy.setRenewalExtendSeconds(source.getRenewalExtendSeconds());
        copy.setUseServerProxy(source.isUseServerProxy());
        copy.endpointSet = source.endpointSet;
        copy.apiKeySet = source.apiKeySet;
        copy.imageSet = source.imageSet;
        copy.entrypointSet = source.entrypointSet;
        copy.resourceLimitsSet = source.resourceLimitsSet;
        copy.restoreSnapshotIdSet = source.restoreSnapshotIdSet;
        copy.metadataSet = source.metadataSet;
        copy.sandboxTimeoutSecondsSet = source.sandboxTimeoutSecondsSet;
        copy.readyTimeoutSecondsSet = source.readyTimeoutSecondsSet;
        copy.requestTimeoutSecondsSet = source.requestTimeoutSecondsSet;
        copy.renewalExtendSecondsSet = source.renewalExtendSecondsSet;
        copy.useServerProxySet = source.useServerProxySet;
        return copy;
    }

    private static void requirePositive(int value, String name) {
        if (value <= 0) {
            throw new IllegalArgumentException(name + " must be positive");
        }
    }
}
