/*
 * Copyright Aurelien Broszniowski
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.baton;

import io.baton.core.BatonFabric;

/**
 * Entry point for creating a {@link Fabric}.
 *
 * <p>Lives in {@code baton-core} and constructs {@link BatonFabric} directly.
 * Declare {@code baton-core} as a dependency to use this factory.
 *
 * <pre>{@code
 * try (Fabric fabric = FabricFactory.create(0)) {
 *     NodeId worker = fabric.deployAndConnect("host", SshConfig.of("user", "~/.ssh/id_rsa"));
 *     fabric.executeAsync(worker, () -> System.out.println("Hello from remote!")).get();
 * }
 * }</pre>
 */
public final class FabricFactory {

    private FabricFactory() {}

    /** Creates a local-only {@link Fabric} with no HTTP server. */
    public static Fabric create() {
        return create(-1); // -1 = local-only, no HTTP server
    }

    /**
     * Creates a {@link Fabric} whose orchestrator listens on {@code orchestratorPort}.
     * Pass {@code 0} to pick any free port.
     */
    public static Fabric create(int orchestratorPort) {
        return new BatonFabric(orchestratorPort);
    }
}
