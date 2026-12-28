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
package org.lance.spark.read;

import org.lance.spark.LanceConstant;
import org.lance.spark.join.FragmentAwareJoinUtils;

import org.apache.spark.sql.connector.expressions.Expression;
import org.apache.spark.sql.connector.expressions.Literal;
import org.apache.spark.sql.connector.expressions.NamedReference;
import org.apache.spark.sql.connector.expressions.filter.And;
import org.apache.spark.sql.connector.expressions.filter.Not;
import org.apache.spark.sql.connector.expressions.filter.Or;
import org.apache.spark.sql.connector.expressions.filter.Predicate;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Analyzes pushed Spark predicates to extract target fragment IDs from {@code _rowaddr} and {@code
 * _rowid} constraints.
 *
 * <p>Since {@code _rowaddr = (fragment_id << 32) | row_index}, we can extract the fragment ID
 * directly from any {@code _rowaddr} constant value (and from {@code _rowid} on datasets without
 * stable row IDs, where {@code _rowid == _rowaddr}). On datasets with stable row IDs, logical
 * {@code _rowid} literals are resolved in a single batch via a caller-supplied resolver (backed by
 * {@code Dataset.getRowAddresses}) to obtain physical row addresses and extract their fragment IDs.
 *
 * <p>This provides fragment-level pruning analogous to partition pruning in traditional Spark data
 * sources — eliminating unnecessary fragment opens, scan setup, and task scheduling.
 *
 * <p>This also serves as a correctness fix for a lance-core bug where {@code Fragment.newScan()}
 * returns wrong results for {@code _rowaddr} filters on non-matching fragments (see
 * lance-format/lance#5351).
 */
public final class RowAddressFilterAnalyzer {

  private static final Logger LOG = LoggerFactory.getLogger(RowAddressFilterAnalyzer.class);

  private static final Set<String> ROW_ADDR_ONLY = Collections.singleton(LanceConstant.ROW_ADDRESS);

  private static final Set<String> ROW_ADDR_AND_ROW_ID =
      Collections.unmodifiableSet(
          new HashSet<>(Arrays.asList(LanceConstant.ROW_ADDRESS, LanceConstant.ROW_ID)));

  private RowAddressFilterAnalyzer() {}

  /**
   * Batch resolver mapping logical {@code _rowid} values to physical row addresses (aligned
   * positionally, with {@code null} for missing or deleted rows). May throw checked exceptions such
   * as {@link java.io.IOException} (for example, when reading row-ID metadata from storage).
   */
  @FunctionalInterface
  public interface RowIdResolver {
    List<Long> resolve(List<Long> rowIds) throws Exception;
  }

  /**
   * Extracts the set of fragment IDs that could match the given pushed predicates based on {@code
   * _rowaddr} constraints. Multiple predicates are treated as conjuncts (implicit AND); their
   * fragment sets are intersected.
   *
   * @param predicates the pushed V2 predicates
   * @return present with the set of matching fragment IDs if pruning is possible; empty if no
   *     pruning can be applied
   */
  public static Optional<Set<Integer>> extractTargetFragmentIds(Predicate[] predicates) {
    return extractTargetFragmentIds(predicates, false, null);
  }

  /**
   * Same as {@link #extractTargetFragmentIds(Predicate[])}, optionally also treating {@code _rowid}
   * as a row address. Only pass {@code true} for datasets without stable row IDs, where Lance emits
   * {@code _rowid} equal to {@code _rowaddr}.
   */
  public static Optional<Set<Integer>> extractTargetFragmentIds(
      Predicate[] predicates, boolean rowIdIsRowAddress) {
    return extractTargetFragmentIds(predicates, rowIdIsRowAddress, null);
  }

  /**
   * Extracts the set of fragment IDs that could match the given predicates based on {@code
   * _rowaddr} and {@code _rowid} constraints.
   *
   * <p>When {@code rowIdIsRowAddress} is {@code true}, {@code _rowid} values are decoded directly
   * via bit-shift and {@code rowIdResolver} is not invoked. When {@code rowIdIsRowAddress} is
   * {@code false} and {@code rowIdResolver} is non-null, all distinct {@code _rowid} literals that
   * contribute to pruning are resolved in a single batched call to {@code rowIdResolver}. Each
   * returned physical row address yields a fragment ID, while {@code null} entries denote missing
   * or deleted row IDs (which match no fragment).
   *
   * @param predicates the V2 predicates (treated as implicit AND)
   * @param rowIdIsRowAddress true when the dataset does not use stable row IDs
   * @param rowIdResolver optional batch resolver mapping logical row IDs to physical row addresses
   *     (aligned positionally, with {@code null} for missing/deleted rows)
   * @return present with the set of matching fragment IDs (possibly empty if unsatisfiable); empty
   *     if no pruning can be applied
   */
  public static Optional<Set<Integer>> extractTargetFragmentIds(
      Predicate[] predicates, boolean rowIdIsRowAddress, RowIdResolver rowIdResolver) {
    if (predicates == null || predicates.length == 0) {
      return Optional.empty();
    }

    Set<String> directAddressColumns = rowIdIsRowAddress ? ROW_ADDR_AND_ROW_ID : ROW_ADDR_ONLY;
    boolean resolveStableRowIds = !rowIdIsRowAddress && rowIdResolver != null;

    // Pass 1: build an in-memory constraint AST so unconstrained subtrees (e.g. OR with a
    // non-_rowid branch or NOT) never trigger dataset opens or JNI calls.
    Constraint root = null;
    for (Predicate predicate : predicates) {
      Constraint constraint =
          analyzePredicate(predicate, directAddressColumns, resolveStableRowIds);
      if (constraint != null) {
        root = root == null ? constraint : new AndConstraint(root, constraint);
      }
    }
    if (root == null) {
      return Optional.empty();
    }

    // Pass 2: collect all distinct logical _rowid literals from pruning-contributing nodes and
    // resolve them in a single batched call. On resolution failure (including IOException thrown
    // from JNI), leave rowIdToFragmentId null so only RowIdConstraint nodes become unconstrained
    // while FragmentConstraint (_rowaddr) pruning is preserved.
    Set<Long> uniqueRowIds = new LinkedHashSet<>();
    root.collectRowIds(uniqueRowIds);

    Map<Long, Integer> rowIdToFragmentId = Collections.emptyMap();
    if (!uniqueRowIds.isEmpty()) {
      List<Long> rowIdList = new ArrayList<>(uniqueRowIds);
      List<Long> addresses;
      try {
        addresses = rowIdResolver.resolve(rowIdList);
      } catch (Exception e) {
        LOG.warn(
            "Failed to resolve {} stable _rowid value(s) to row addresses for fragment pruning;"
                + " falling back to unpruned scan",
            rowIdList.size(),
            e);
        addresses = null;
        rowIdToFragmentId = null;
      }
      if (rowIdToFragmentId != null) {
        if (addresses == null || addresses.size() != rowIdList.size()) {
          LOG.warn(
              "Row ID resolution returned {} addresses for {} row IDs; skipping _rowid pruning",
              addresses == null ? "null" : addresses.size(),
              rowIdList.size());
          rowIdToFragmentId = null;
        } else {
          rowIdToFragmentId = new HashMap<>(addresses.size());
          for (int i = 0; i < rowIdList.size(); i++) {
            Long address = addresses.get(i);
            if (address != null) {
              rowIdToFragmentId.put(
                  rowIdList.get(i), FragmentAwareJoinUtils.extractFragmentId(address));
            }
          }
        }
      }
    }

    // Pass 3: evaluate the constraint tree into target fragment IDs.
    Set<Integer> result = root.evaluate(rowIdToFragmentId);
    return result == null ? Optional.empty() : Optional.of(Collections.unmodifiableSet(result));
  }

  private static Constraint analyzePredicate(
      Predicate predicate, Set<String> directAddressColumns, boolean resolveStableRowIds) {
    if (predicate instanceof And) {
      return analyzeAnd((And) predicate, directAddressColumns, resolveStableRowIds);
    }
    if (predicate instanceof Or) {
      return analyzeOr((Or) predicate, directAddressColumns, resolveStableRowIds);
    }
    if (predicate instanceof Not) {
      // Cannot safely prune for NOT predicates — any fragment might match the negation.
      return null;
    }
    switch (predicate.name()) {
      case "=":
        return analyzeEqualTo(predicate, directAddressColumns, resolveStableRowIds);
      case "IN":
        return analyzeIn(predicate, directAddressColumns, resolveStableRowIds);
      default:
        // Range predicates on _rowaddr could in principle compute the range of fragment IDs
        // covered (e.g. _rowaddr >= X AND _rowaddr < Y). Conservatively skipped for now.
        return null;
    }
  }

  private static Constraint analyzeEqualTo(
      Predicate predicate, Set<String> directAddressColumns, boolean resolveStableRowIds) {
    Expression[] children = predicate.children();
    if (children.length != 2
        || !(children[0] instanceof NamedReference)
        || !(children[1] instanceof Literal)) {
      return null;
    }
    String column = columnName((NamedReference) children[0]);
    boolean isDirectAddress = directAddressColumns.contains(column);
    boolean isStableRowId =
        !isDirectAddress && resolveStableRowIds && LanceConstant.ROW_ID.equals(column);
    if (!isDirectAddress && !isStableRowId) {
      return null;
    }
    Optional<Long> parsed = toLong(((Literal<?>) children[1]).value(), column);
    if (!parsed.isPresent()) {
      return null;
    }
    if (isDirectAddress) {
      int fragmentId = FragmentAwareJoinUtils.extractFragmentId(parsed.get());
      return new FragmentConstraint(Collections.singleton(fragmentId));
    }
    return new RowIdConstraint(Collections.singleton(parsed.get()));
  }

  private static Constraint analyzeIn(
      Predicate predicate, Set<String> directAddressColumns, boolean resolveStableRowIds) {
    Expression[] children = predicate.children();
    if (children.length == 0 || !(children[0] instanceof NamedReference)) {
      return null;
    }
    String column = columnName((NamedReference) children[0]);
    boolean isDirectAddress = directAddressColumns.contains(column);
    boolean isStableRowId =
        !isDirectAddress && resolveStableRowIds && LanceConstant.ROW_ID.equals(column);
    if (!isDirectAddress && !isStableRowId) {
      return null;
    }
    Set<Long> values = new LinkedHashSet<>();
    // Empty values list (or all-null values) -> empty fragment set means "no fragment can match"
    // (IN([]) and IN(NULL) are unsatisfiable in a WHERE clause).
    for (int i = 1; i < children.length; i++) {
      if (!(children[i] instanceof Literal)) {
        return null;
      }
      Object value = ((Literal<?>) children[i]).value();
      if (value == null) {
        continue;
      }
      Optional<Long> parsed = toLong(value, column);
      if (!parsed.isPresent()) {
        return null;
      }
      values.add(parsed.get());
    }
    if (isDirectAddress) {
      Set<Integer> fragmentIds = new HashSet<>();
      for (Long rowAddr : values) {
        fragmentIds.add(FragmentAwareJoinUtils.extractFragmentId(rowAddr));
      }
      return new FragmentConstraint(fragmentIds);
    }
    // Empty or all-null IN list cannot match any row; no need to call rowIdResolver.
    if (values.isEmpty()) {
      return new FragmentConstraint(Collections.emptySet());
    }
    return new RowIdConstraint(values);
  }

  private static Constraint analyzeAnd(
      And predicate, Set<String> directAddressColumns, boolean resolveStableRowIds) {
    Constraint left = analyzePredicate(predicate.left(), directAddressColumns, resolveStableRowIds);
    Constraint right =
        analyzePredicate(predicate.right(), directAddressColumns, resolveStableRowIds);

    if (left != null && right != null) {
      return new AndConstraint(left, right);
    }
    return left != null ? left : right;
  }

  private static Constraint analyzeOr(
      Or predicate, Set<String> directAddressColumns, boolean resolveStableRowIds) {
    Constraint left = analyzePredicate(predicate.left(), directAddressColumns, resolveStableRowIds);
    Constraint right =
        analyzePredicate(predicate.right(), directAddressColumns, resolveStableRowIds);

    // For OR, both sides must constrain row address / row ID to allow pruning — otherwise any
    // fragment could match via the unconstrained side.
    if (left != null && right != null) {
      return new OrConstraint(left, right);
    }
    return null;
  }

  private static String columnName(NamedReference ref) {
    String[] names = ref.fieldNames();
    return names.length == 1 ? names[0] : String.join(".", names);
  }

  /**
   * Safely converts a predicate literal value to long. Only accepts integral types (Long, Integer,
   * Short, Byte) to avoid silent truncation of floating-point values. Returns empty for any other
   * type (Float, Double, BigDecimal, BigInteger, String, etc.), falling back to no-pruning rather
   * than crashing the query.
   */
  private static Optional<Long> toLong(Object value, String column) {
    if (value instanceof Long) {
      return Optional.of((Long) value);
    } else if (value instanceof Integer) {
      return Optional.of(((Integer) value).longValue());
    } else if (value instanceof Short) {
      return Optional.of(((Short) value).longValue());
    } else if (value instanceof Byte) {
      return Optional.of(((Byte) value).longValue());
    }
    LOG.warn(
        "Unsupported {} value type for fragment pruning: {}",
        column,
        value != null ? value.getClass().getSimpleName() : "null");
    return Optional.empty();
  }

  private interface Constraint {
    void collectRowIds(Set<Long> out);

    /**
     * Returns a fresh mutable set of matching fragment IDs, or {@code null} when this subtree is
     * unconstrained (for example, when stable {@code _rowid} resolution failed).
     */
    Set<Integer> evaluate(Map<Long, Integer> rowIdToFragmentId);
  }

  private static final class FragmentConstraint implements Constraint {
    private final Set<Integer> fragmentIds;

    FragmentConstraint(Set<Integer> fragmentIds) {
      this.fragmentIds = fragmentIds;
    }

    @Override
    public void collectRowIds(Set<Long> out) {}

    @Override
    public Set<Integer> evaluate(Map<Long, Integer> rowIdToFragmentId) {
      return new HashSet<>(fragmentIds);
    }
  }

  private static final class RowIdConstraint implements Constraint {
    private final Set<Long> rowIds;

    RowIdConstraint(Set<Long> rowIds) {
      this.rowIds = rowIds;
    }

    @Override
    public void collectRowIds(Set<Long> out) {
      out.addAll(rowIds);
    }

    @Override
    public Set<Integer> evaluate(Map<Long, Integer> rowIdToFragmentId) {
      if (rowIdToFragmentId == null) {
        return null;
      }
      Set<Integer> result = new HashSet<>();
      for (Long rowId : rowIds) {
        Integer fragmentId = rowIdToFragmentId.get(rowId);
        if (fragmentId != null) {
          result.add(fragmentId);
        }
      }
      return result;
    }
  }

  private static final class AndConstraint implements Constraint {
    private final Constraint left;
    private final Constraint right;

    AndConstraint(Constraint left, Constraint right) {
      this.left = left;
      this.right = right;
    }

    @Override
    public void collectRowIds(Set<Long> out) {
      left.collectRowIds(out);
      right.collectRowIds(out);
    }

    @Override
    public Set<Integer> evaluate(Map<Long, Integer> rowIdToFragmentId) {
      Set<Integer> leftResult = left.evaluate(rowIdToFragmentId);
      Set<Integer> rightResult = right.evaluate(rowIdToFragmentId);
      if (leftResult == null) {
        return rightResult;
      }
      if (rightResult == null) {
        return leftResult;
      }
      leftResult.retainAll(rightResult);
      return leftResult;
    }
  }

  private static final class OrConstraint implements Constraint {
    private final Constraint left;
    private final Constraint right;

    OrConstraint(Constraint left, Constraint right) {
      this.left = left;
      this.right = right;
    }

    @Override
    public void collectRowIds(Set<Long> out) {
      left.collectRowIds(out);
      right.collectRowIds(out);
    }

    @Override
    public Set<Integer> evaluate(Map<Long, Integer> rowIdToFragmentId) {
      Set<Integer> leftResult = left.evaluate(rowIdToFragmentId);
      Set<Integer> rightResult = right.evaluate(rowIdToFragmentId);
      if (leftResult == null || rightResult == null) {
        return null;
      }
      leftResult.addAll(rightResult);
      return leftResult;
    }
  }
}
