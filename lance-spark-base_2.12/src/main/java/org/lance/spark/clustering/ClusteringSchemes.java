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
import org.lance.operation.UpdateConfig;
import org.lance.operation.UpdateMap;
import org.lance.spark.sharding.ShardingClusteringSchemeProvider;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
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
    ClusteringSchemeProvider found = find(name, names);
    if (found == null) {
      throw new IllegalArgumentException(
          "No clustering scheme provider is named '" + name + "'; the available ones are " + names);
    }
    return found;
  }

  /** The provider of the given name, or null; adds the names of all available ones to names. */
  private static ClusteringSchemeProvider find(String name, List<String> names) {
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
    return found;
  }

  /** Returns the scheme of an existing table; see {@link #resolve}. */
  public static ClusteringScheme load(TableContext table, Dataset snapshot) {
    return resolve(table, snapshot).scheme();
  }

  /**
   * Returns how an existing table is organized: by its {@link #registrant} when that is installed
   * and returns a scheme for it, else by the built-in provider (a table with a MemWAL sharding
   * spec), else as a plain table. No other provider is asked.
   */
  public static Resolved resolve(TableContext table, Dataset snapshot) {
    String registrant = registrant(snapshot);
    if (registrant != null) {
      ClusteringSchemeProvider provider = find(registrant, new ArrayList<>());
      if (provider != null) {
        Optional<ClusteringScheme> scheme = provider.load(table, snapshot);
        if (scheme.isPresent()) {
          return new Resolved(registrant, scheme.get());
        }
      }
    }
    return DEFAULT
        .load(table, snapshot)
        .map(scheme -> new Resolved(DEFAULT.name(), scheme))
        .orElse(new Resolved(null, ClusteringScheme.NONE));
  }

  /**
   * The name of the provider that registered the newest clustering definition of a table, installed
   * or not; null when the table has no definition.
   */
  public static String registrant(Dataset snapshot) {
    return snapshot.getClusteringDefinitions().stream()
        .max(Comparator.comparingLong(org.lance.ClusteringDefinition::getId))
        .map(org.lance.ClusteringDefinition::getProvider)
        .orElse(null);
  }

  /**
   * Removes the clustering definitions of a replaced table, with the table metadata their providers
   * keep under keys starting with their name and a dot. Replacing a table keeps both, but the new
   * table must not be loaded as organized the way the old one was.
   */
  public static Dataset clearDefinitions(TableContext table, Dataset replaced) {
    List<org.lance.ClusteringDefinition> definitions = replaced.getClusteringDefinitions();
    if (definitions.isEmpty()) {
      return replaced;
    }
    Map<String, String> removed = new HashMap<>();
    for (String key : replaced.getTableMetadata().keySet()) {
      if (definitions.stream().anyMatch(held -> key.startsWith(held.getProvider() + "."))) {
        removed.put(key, null);
      }
    }
    return table.commit(
        replaced,
        UpdateConfig.builder()
            .tableMetadataUpdates(UpdateMap.builder().updates(removed).replace(false).build())
            .build(),
        Collections.emptyList());
  }

  /** The scheme of a table and the name of the provider it comes from; null for a plain table. */
  public static final class Resolved {
    private final String providerName;
    private final ClusteringScheme scheme;

    private Resolved(String providerName, ClusteringScheme scheme) {
      this.providerName = providerName;
      this.scheme = scheme;
    }

    public String providerName() {
      return providerName;
    }

    public ClusteringScheme scheme() {
      return scheme;
    }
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
