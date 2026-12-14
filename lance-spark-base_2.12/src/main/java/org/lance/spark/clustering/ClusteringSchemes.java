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
package org.lance.spark.clustering;

import org.lance.Dataset;
import org.lance.spark.sharding.ShardingClusteringSchemeProvider;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;

/** The clustering scheme providers available to lance-spark. */
public final class ClusteringSchemes {
  private static final ClusteringSchemeProvider DEFAULT = new ShardingClusteringSchemeProvider();

  /** Session conf naming the provider of new keyed tables that name none themselves. */
  public static final String DEFAULT_SCHEME_CONF = "spark.sql.lance.clustering.scheme";

  private ClusteringSchemes() {}

  /** The built-in provider, which keyed tables get when nothing names another. */
  public static ClusteringSchemeProvider defaultProvider() {
    return DEFAULT;
  }

  /**
   * Returns the provider of the given name: the built-in one or one found through {@link
   * ServiceLoader}. Throws {@link IllegalArgumentException} if none has the name and {@link
   * IllegalStateException} if several do.
   */
  public static ClusteringSchemeProvider byName(String name) {
    List<String> names = new ArrayList<>();
    names.add(DEFAULT.name());
    ClusteringSchemeProvider found = DEFAULT.name().equals(name) ? DEFAULT : null;
    for (ClusteringSchemeProvider provider : installed()) {
      names.add(provider.name());
      if (provider.name().equals(name)) {
        if (found != null) {
          throw new IllegalStateException(
              "Two clustering scheme providers are named '"
                  + name
                  + "': "
                  + found.getClass().getName()
                  + " and "
                  + provider.getClass().getName());
        }
        found = provider;
      }
    }
    if (found == null) {
      throw new IllegalArgumentException(
          "No clustering scheme provider is named '" + name + "'; the available ones are " + names);
    }
    return found;
  }

  /**
   * Returns the scheme of an existing table, as the built-in provider loads it: a table with a
   * MemWAL sharding spec has the sharding scheme, any other is plain.
   */
  public static ClusteringScheme load(TableContext table, Dataset snapshot) {
    return DEFAULT.load(table, snapshot).orElse(ClusteringScheme.NONE);
  }

  /**
   * Looked up on each call, in the context class loader of the thread as well as in this class's
   * own, so that providers of jars Spark adds at runtime ({@code --jars}, {@code ADD JAR}) are
   * found.
   */
  private static List<ClusteringSchemeProvider> installed() {
    Map<String, ClusteringSchemeProvider> providers = new LinkedHashMap<>();
    ClassLoader[] loaders = {
      Thread.currentThread().getContextClassLoader(), ClusteringSchemes.class.getClassLoader()
    };
    for (ClassLoader loader : loaders) {
      if (loader != null) {
        for (ClusteringSchemeProvider provider :
            ServiceLoader.load(ClusteringSchemeProvider.class, loader)) {
          providers.putIfAbsent(provider.getClass().getName(), provider);
        }
      }
    }
    return new ArrayList<>(providers.values());
  }
}
