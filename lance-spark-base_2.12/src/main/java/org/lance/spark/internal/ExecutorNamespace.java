/*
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
package org.lance.spark.internal;

import org.lance.namespace.DirectoryNamespace;
import org.lance.namespace.LanceNamespace;
import org.lance.namespace.RestNamespace;
import org.lance.spark.LanceRuntime;
import org.lance.spark.LanceSparkReadOptions;
import org.lance.spark.read.LanceInputPartition;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.Map;
import java.util.UUID;

/** Owns a namespace client created on an executor for one Spark task or scan handle. */
public final class ExecutorNamespace implements AutoCloseable {
  private final LanceSparkReadOptions readOptions;
  private LanceNamespace namespace;

  private ExecutorNamespace(LanceSparkReadOptions readOptions, LanceNamespace namespace) {
    this.readOptions = readOptions;
    this.namespace = namespace;
  }

  /**
   * Initializes the executor namespace when credential refresh is enabled for this implementation.
   * The returned owner must be closed after every dataset or scanner using the namespace.
   */
  public static ExecutorNamespace acquire(LanceInputPartition inputPartition) {
    return acquire(
        inputPartition.getReadOptions(),
        inputPartition.getNamespaceImpl(),
        inputPartition.getNamespaceProperties());
  }

  /**
   * Same as {@link #acquire(LanceInputPartition)} for a task that is not a fragment scan partition.
   */
  public static ExecutorNamespace acquire(
      LanceSparkReadOptions readOptions,
      String namespaceImpl,
      Map<String, String> namespaceProperties) {
    if (namespaceImpl == null || !readOptions.isExecutorCredentialRefresh()) {
      return new ExecutorNamespace(readOptions, null);
    }
    if (!LanceRuntime.useNamespaceOnWorkers(namespaceImpl)) {
      readOptions.setNamespace(null);
      return new ExecutorNamespace(readOptions, null);
    }

    LanceNamespace namespace =
        isolateConnection(LanceRuntime.getOrCreateNamespace(namespaceImpl, namespaceProperties));
    readOptions.setNamespace(namespace);
    return new ExecutorNamespace(readOptions, namespace);
  }

  private static LanceNamespace isolateConnection(LanceNamespace namespace) {
    if (!(namespace instanceof AutoCloseable)
        || namespace instanceof DirectoryNamespace
        || namespace instanceof RestNamespace) {
      return namespace;
    }

    // Rust retains native clients; cached Java credential callbacks must stay task-local.
    String connectionId = UUID.randomUUID().toString();
    return (LanceNamespace)
        Proxy.newProxyInstance(
            LanceNamespace.class.getClassLoader(),
            new Class<?>[] {LanceNamespace.class, AutoCloseable.class},
            (proxy, method, arguments) -> {
              switch (method.getName()) {
                case "namespaceId":
                  return namespace.namespaceId() + ";connection=" + connectionId;
                case "equals":
                  return proxy == arguments[0];
                case "hashCode":
                  return System.identityHashCode(proxy);
                default:
                  try {
                    return method.invoke(namespace, arguments);
                  } catch (InvocationTargetException invocationFailure) {
                    throw invocationFailure.getCause();
                  }
              }
            });
  }

  @Override
  public void close() {
    LanceNamespace toClose = namespace;
    namespace = null;
    if (toClose != null && readOptions.getNamespace() == toClose) {
      readOptions.setNamespace(null);
    }
    if (toClose instanceof AutoCloseable) {
      try {
        ((AutoCloseable) toClose).close();
      } catch (RuntimeException | Error e) {
        throw e;
      } catch (Exception e) {
        throw new RuntimeException("Failed to close executor namespace", e);
      }
    }
  }
}
