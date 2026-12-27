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
package io.agentscope.harness.agent.context;

import io.agentscope.core.message.Msg;
import io.agentscope.core.middleware.ModelCallInput;
import io.agentscope.core.model.GenerateOptions;
import java.util.List;

final class ApproximateContextTokenEstimator implements ContextTokenEstimator {
    static final ContextTokenEstimator INSTANCE = new ApproximateContextTokenEstimator();

    private static final TokenAccountingService SERVICE = TokenAccountingService.defaults();

    private ApproximateContextTokenEstimator() {}

    @Override
    public Estimate estimate(ModelCallInput input) {
        GenerateOptions options =
                input.model() == null
                        ? input.options()
                        : input.model().resolveOptions(input.options());
        var estimate =
                SERVICE.estimate(
                        new TokenAccountingService.TokenSurface(
                                input.messages(),
                                input.tools(),
                                options == null ? null : options.getResponseFormat()));
        return new Estimate(estimate.totalTokens(), estimate.method(), estimate.exact());
    }

    @Override
    public long estimateMessages(ModelCallInput input) {
        return messageTokens(input.messages());
    }

    static long messageTokens(Msg msg) {
        if (msg == null) {
            return 0;
        }
        return messageTokens(List.of(msg));
    }

    private static long messageTokens(List<Msg> messages) {
        if (messages == null || messages.isEmpty()) {
            return 0;
        }
        return SERVICE.estimate(new TokenAccountingService.TokenSurface(messages, List.of(), null))
                .totalTokens();
    }
}
