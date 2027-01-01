/**
 * The MIT License
 * Copyright (c) 2025 Benoit Chatain Lacelle - SOLVEN
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in
 * all copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
 * THE SOFTWARE.
 */
package eu.solven.adhoc.table.composite;

import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.NavigableSet;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.jspecify.annotations.NonNull;

import com.google.common.collect.HashMultimap;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.MultimapBuilder.SetMultimapBuilder;
import com.google.common.collect.SetMultimap;
import com.google.common.collect.Sets;
import com.google.common.util.concurrent.ListeningExecutorService;

import eu.solven.adhoc.beta.schema.CoordinatesSample;
import eu.solven.adhoc.column.ColumnMetadata;
import eu.solven.adhoc.column.ColumnsManager;
import eu.solven.adhoc.column.IColumnsManager;
import eu.solven.adhoc.column.generated_column.IColumnGenerator;
import eu.solven.adhoc.cube.CubeWrapper;
import eu.solven.adhoc.cube.ICubeWrapper;
import eu.solven.adhoc.cuboid.slice.ISlice;
import eu.solven.adhoc.dataframe.row.ITabularRecord;
import eu.solven.adhoc.dataframe.row.ITabularRecordStream;
import eu.solven.adhoc.dataframe.row.TabularRecordOverMaps;
import eu.solven.adhoc.dataframe.stream.SuppliedTabularRecordConsumingStream;
import eu.solven.adhoc.dataframe.tabular.ITabularView;
import eu.solven.adhoc.engine.context.QueryPod;
import eu.solven.adhoc.engine.observability.IHasHealthDetails;
import eu.solven.adhoc.engine.query.CubeQuery;
import eu.solven.adhoc.engine.step.ICubeQuery;
import eu.solven.adhoc.exception.AdhocExceptionHelpers;
import eu.solven.adhoc.factories.AdhocFactoriesUnsafe;
import eu.solven.adhoc.filter.FilterHelpers;
import eu.solven.adhoc.filter.IColumnFilter;
import eu.solven.adhoc.filter.ISliceFilter;
import eu.solven.adhoc.filter.editor.SimpleFilterEditor;
import eu.solven.adhoc.filter.value.IValueMatcher;
import eu.solven.adhoc.measure.forest.IMeasureForest;
import eu.solven.adhoc.measure.forest.MeasureForest;
import eu.solven.adhoc.measure.model.MeasureHelpers;
import eu.solven.adhoc.measure.sum.EmptyAggregation;
import eu.solven.adhoc.measure.sum.SumAggregation;
import eu.solven.adhoc.measure.transformator.IHasAggregationKey;
import eu.solven.adhoc.measure.transformator.IHasUnderlyingMeasures;
import eu.solven.adhoc.model.column.IAdhocColumn;
import eu.solven.adhoc.model.measure.Filtrator;
import eu.solven.adhoc.model.measure.IAdhocTags;
import eu.solven.adhoc.model.measure.IMeasure;
import eu.solven.adhoc.model.query.IGroupBy;
import eu.solven.adhoc.model.query.groupby.GroupByColumns;
import eu.solven.adhoc.options.StandardQueryOptions;
import eu.solven.adhoc.query.AdhocSubQuery;
import eu.solven.adhoc.query.ICountMeasuresConstants;
import eu.solven.adhoc.query.table.FilteredAggregator;
import eu.solven.adhoc.query.table.TableQueryV2;
import eu.solven.adhoc.query.table.TableQueryV4;
import eu.solven.adhoc.stream.IConsumingStream;
import eu.solven.adhoc.table.IQueryPod;
import eu.solven.adhoc.table.ITableWrapper;
import eu.solven.adhoc.table.TableWrapperHelpers;
import eu.solven.adhoc.table.composite.CompositeCubeHelper.CompatibleMeasures;
import eu.solven.adhoc.table.composite.SubMeasureAsAggregator.SubMeasureAsAggregatorBuilder;
import eu.solven.adhoc.util.IHasCache;
import lombok.Builder;
import lombok.Builder.Default;
import lombok.Getter;
import lombok.Singular;
import lombok.Value;
import lombok.extern.slf4j.Slf4j;

/**
 * This enables combining multiple {@link ICubeWrapper}, each appearing as an underlying {@link ITableWrapper}, and to
 * evaluate {@link IMeasure} on top of them.
 * 
 * @author Benoit Lacelle
 */
@Builder
@Slf4j
// GodClass: large class kept whole because the methods coordinate composite-cube dispatch and splitting them would
// require leaking many private invariants. Refactor tracked separately.
@SuppressWarnings({ "PMD.GodClass", "PMD.CouplingBetweenObjects" })
public class CompositeCubesTableWrapper implements ITableWrapper, IHasHealthDetails, IHasCache {

	/**
	 * Default name for the virtual column (see {@link #optCubeSlicer}) exposed by the composite cube to let a user
	 * slice through underlying cubes. The leading {@code ~} ensures it sorts after most standard column names.
	 */
	public static final String DEFAULT_SLICER = "~CompositeSlicer";

	@NonNull
	@Default
	@Getter
	final String name = "composite";

	@Singular
	final List<ICubeWrapper> cubes;

	// Enable managing missing columns for subCubes
	@NonNull
	@Default
	final IColumnsManager columnsManager = ColumnsManager.builder().build();

	// A column which shall not exist in any underlying cube
	// Useful to let a user slice through underlying cubes
	@NonNull
	@Default
	final Optional<String> optCubeSlicer = Optional.of(DEFAULT_SLICER);

	@Override
	public List<ColumnMetadata> getColumns() {
		SetMultimap<String, ColumnMetadata> columnToMeta = SetMultimapBuilder.treeKeys().hashSetValues().build();
		SetMultimap<String, String> columnToCubes = SetMultimapBuilder.treeKeys().hashSetValues().build();

		// Each subCube's getColumns() is itself @Blocking (probes its own data source). Fan out the calls on the
		// shared executor service so a composite over N subCubes does not pay N sequential round-trips. We use
		// AdhocFactoriesUnsafe.factories.getExecutorService() because getColumns() has no QueryPod in scope and
		// therefore no per-query executor — falling back on the global one keeps every blocking call off the
		// FJP common pool while reusing the project's standard mixed/VT pool.
		ListeningExecutorService executor = AdhocFactoriesUnsafe.getFactories().getExecutorService();
		Map<ICubeWrapper, Collection<ColumnMetadata>> cubeToColumns = LinkedHashMap.newLinkedHashMap(cubes.size());
		Map<ICubeWrapper, CompletableFuture<Collection<ColumnMetadata>>> futures =
				LinkedHashMap.newLinkedHashMap(cubes.size());
		cubes.forEach(cube -> futures.put(cube, CompletableFuture.supplyAsync(cube::getColumns, executor)));
		futures.forEach((cube, future) -> cubeToColumns.put(cube, future.join()));

		cubeToColumns.forEach((cube, cubeColumns) -> cubeColumns.forEach(c -> {
			String columnName = c.getName();

			columnToMeta.put(columnName, c);
			columnToCubes.put(columnName, cube.getName());
		}));

		// Add a column enables to groupBy/filter through subCubes
		optCubeSlicer.ifPresent(cubeColumn -> columnToMeta.put(cubeColumn,
				ColumnMetadata.builder().name(cubeColumn).tag(IAdhocTags.TAG_META).type(String.class).build()));

		return columnToMeta.asMap()
				.entrySet()
				.stream()
				// merge types through subCubes
				.map(e -> {
					return ColumnMetadata.merge(e.getValue());
				})
				// add composite-transverse tag
				.map(c -> {
					return toMeta(columnToCubes, c);
				})
				.toList();
	}

	protected ColumnMetadata toMeta(SetMultimap<String, String> columnToCubes, ColumnMetadata c) {
		ColumnMetadata.ColumnMetadataBuilder builder = c.toBuilder();
		Set<String> cubesWithColumn = columnToCubes.get(c.getName());
		if (optCubeSlicer.isPresent() && optCubeSlicer.get().equals(c.getName())
				|| cubesWithColumn.size() == cubes.size()) {
			return builder.tag(IAdhocTags.TAG_COMPOSITE_FULL).build();
		} else {
			// Current column is unknown by some cube
			builder.tag("composite-partial");

			cubes.forEach(cube -> {
				String cubeName = cube.getName();
				if (cubesWithColumn.contains(cubeName)) {
					builder.tag("composite-known:" + cubeName);
				} else {
					builder.tag("composite-unknown:" + cubeName);
				}
			});

			return builder.build();
		}
	}

	/**
	 * Bulk per-column coordinates over a composite cube: dispatches the requested columns to each sub-cube that
	 * actually carries them, in a single bulk call per sub-cube, and merges the results.
	 *
	 * Overriding the default {@link ITableWrapper} fan-out (which would call
	 * {@link #getCoordinates(String, IValueMatcher, int)} once per column and ultimately re-stream a full composite
	 * query for each column) is what preserves the {@link eu.solven.adhoc.table.sql.JooqTableWrapper} bulk-query
	 * optimisation end-to-end — a Pivotable navbar search across N columns issues one SQL round-trip per Jooq-backed
	 * sub-cube rather than one round-trip per (column × sub-cube) pair.
	 *
	 * Sub-cube fan-out runs on the shared executor service (see {@link AdhocFactoriesUnsafe}), same as
	 * {@link #getColumns()}; no per-query {@code QueryPod} is in scope here.
	 *
	 * The {@link #optCubeSlicer cube-slicer} virtual column, when requested, is materialised locally from the list of
	 * sub-cube names rather than dispatched.
	 *
	 * @param columnToValueMatcher
	 *            the requested columns, each with the {@link IValueMatcher} restricting the returned coordinates
	 * @param limit
	 *            the maximum number of sample coordinates to return per column; non-positive values mean unlimited
	 * @return one {@link CoordinatesSample} per requested column; columns unknown to every sub-cube map to
	 *         {@link CoordinatesSample#empty()}
	 */
	@Override
	public Map<String, CoordinatesSample> getCoordinates(Map<String, IValueMatcher> columnToValueMatcher, int limit) {
		if (columnToValueMatcher.isEmpty()) {
			return ImmutableMap.of();
		}

		Map<String, CoordinatesSample> merged = LinkedHashMap.newLinkedHashMap(columnToValueMatcher.size());

		// Synthesize the slicer column locally: its coordinates are exactly the sub-cube names.
		Optional<String> requestedSlicer = optCubeSlicer.filter(columnToValueMatcher::containsKey);
		requestedSlicer.ifPresent(slicerColumn -> {
			IValueMatcher valueMatcher = columnToValueMatcher.get(slicerColumn);
			Objects.requireNonNull(valueMatcher);
			merged.put(slicerColumn, makeSlicerSample(valueMatcher, limit));
		});

		Map<String, IValueMatcher> dispatchable;
		if (requestedSlicer.isPresent()) {
			dispatchable = new LinkedHashMap<>(columnToValueMatcher);
			dispatchable.remove(requestedSlicer.get());
		} else {
			dispatchable = columnToValueMatcher;
		}

		if (!dispatchable.isEmpty()) {
			// Fan-out the per-sub-cube bulk calls on the shared executor — each sub-cube call is @Blocking and we want
			// N
			// parallel round-trips, not N sequential ones.
			ListeningExecutorService executor = AdhocFactoriesUnsafe.getFactories().getExecutorService();
			Map<ICubeWrapper, CompletableFuture<Map<String, CoordinatesSample>>> futures =
					LinkedHashMap.newLinkedHashMap(cubes.size());

			cubes.forEach(subCube -> {
				Map<String, IValueMatcher> subRequest = subCubeRequest(subCube, dispatchable);
				if (subRequest.isEmpty()) {
					return;
				}
				futures.put(subCube,
						CompletableFuture.supplyAsync(() -> subCube.getCoordinates(subRequest, limit), executor));
			});

			futures.forEach((subCube, future) -> {
				Map<String, CoordinatesSample> subResult = future.join();
				subResult.forEach((column, sample) -> merged
						.merge(column, sample, (left, right) -> mergeSamples(left, right, limit)));
			});
		}

		// Columns that no sub-cube recognises: surface an empty sample so callers see them in the response shape.
		dispatchable.keySet().forEach(column -> merged.putIfAbsent(column, CoordinatesSample.empty()));

		return merged;
	}

	/**
	 * Restricts the bulk request to the columns the sub-cube actually exposes — sub-cubes silently drop unknown columns
	 * from a bulk request, but pre-filtering keeps the SQL projection tight.
	 *
	 * @return the entries of {@code dispatchable} whose column is in {@code subCube.getColumnsAsMap().keySet()}, in
	 *         insertion order
	 */
	protected Map<String, IValueMatcher> subCubeRequest(ICubeWrapper subCube, Map<String, IValueMatcher> dispatchable) {
		Set<String> subColumns = subCube.getColumnsAsMap().keySet();
		Map<String, IValueMatcher> subRequest = LinkedHashMap.newLinkedHashMap(dispatchable.size());
		dispatchable.forEach((column, valueMatcher) -> {
			if (subColumns.contains(column)) {
				subRequest.put(column, valueMatcher);
			}
		});
		return subRequest;
	}

	/**
	 * Synthesizes the {@link #optCubeSlicer cube-slicer} virtual column's coordinates from the list of sub-cube names.
	 * Honours {@code valueMatcher} (returning the matching names) and the {@code limit} (truncating the sample to the
	 * first {@code limit} matches while still counting them all into {@code estimatedCardinality}).
	 */
	protected CoordinatesSample makeSlicerSample(IValueMatcher valueMatcher, int limit) {
		int sampleSize;
		if (limit < 1) {
			sampleSize = Integer.MAX_VALUE;
		} else {
			sampleSize = limit;
		}
		ImmutableSet.Builder<Object> sample = ImmutableSet.builder();
		long matching = 0;
		for (ICubeWrapper subCube : cubes) {
			String cubeName = subCube.getName();
			if (!valueMatcher.match(cubeName)) {
				continue;
			}
			if (matching < sampleSize) {
				sample.add(cubeName);
			}
			matching++;
		}
		return CoordinatesSample.builder().coordinates(sample.build()).estimatedCardinality(matching).build();
	}

	/**
	 * Merges two per-column {@link CoordinatesSample}s coming from different sub-cubes. Coordinates are de-duplicated
	 * and truncated to {@code limit}; estimated cardinalities are summed (taking the non-estimated side when only one
	 * is known). The sum is an upper bound when sub-cubes share coordinates, but is the best we can do without
	 * inspecting the full coordinate sets.
	 */
	protected CoordinatesSample mergeSamples(CoordinatesSample left, CoordinatesSample right, int limit) {
		int sampleSize;
		if (limit < 1) {
			sampleSize = Integer.MAX_VALUE;
		} else {
			sampleSize = limit;
		}

		Set<Object> mergedCoordinates = Stream.concat(left.getCoordinates().stream(), right.getCoordinates().stream())
				.limit(sampleSize)
				.collect(ImmutableSet.toImmutableSet());

		long mergedCardinality;
		long leftCardinality = left.getEstimatedCardinality();
		long rightCardinality = right.getEstimatedCardinality();
		if (leftCardinality == CoordinatesSample.NO_ESTIMATION) {
			mergedCardinality = rightCardinality;
		} else if (rightCardinality == CoordinatesSample.NO_ESTIMATION) {
			mergedCardinality = leftCardinality;
		} else {
			mergedCardinality = leftCardinality + rightCardinality;
		}

		return CoordinatesSample.builder()
				.coordinates(mergedCoordinates)
				.estimatedCardinality(mergedCardinality)
				.build();
	}

	@Override
	public String toString() {
		return "CompositeCube over " + cubes.stream().map(ICubeWrapper::getName).collect(Collectors.joining("&"));
	}

	/**
	 * The parameters of a {@link ICubeQuery} for a sub- {@link ICubeWrapper} .
	 * 
	 * @author Benoit Lacelle
	 */
	@Value
	@Builder
	public static class SubQueryParameters {
		@NonNull
		ICubeWrapper cube;
		@NonNull
		ICubeQuery query;
	}

	@Override
	public ITabularRecordStream streamSlices(IQueryPod queryPod, TableQueryV4 compositeQuery) {
		return TableWrapperHelpers.v3TovV2(queryPod, compositeQuery.streamV3(), this);
	}

	@Override
	public ITabularRecordStream streamSlices(IQueryPod queryPod, TableQueryV2 compositeQuery) {
		Map<String, ICubeQuery> cubeToQuery = makeSubQueries(queryPod, compositeQuery);

		// Actual execution is the only concurrent section
		final Map<String, ITabularView> cubeToView = executeSubQueries(queryPod, cubeToQuery);

		// not distinct slices as different subCubes may refer to the same slices
		return new SuppliedTabularRecordConsumingStream(compositeQuery,
				false,
				() -> IConsumingStream.fromStream(openStream(compositeQuery, cubeToView)));
	}

	protected Map<String, ICubeQuery> makeSubQueries(IQueryPod queryPod, TableQueryV2 compositeQuery) {
		if (!Objects.equals(this, queryPod.getTable())) {
			throw new IllegalStateException("Inconsistent tables: %s vs %s".formatted(queryPod.getTable(), this));
		}

		checkColumns(compositeQuery);

		Map<String, ICubeQuery> cubeToQuery = new LinkedHashMap<>();

		cubes.stream().filter(subCube -> isEligible(subCube, compositeQuery)).forEach(subCube -> {
			ICubeQuery subQuery = makeSubQuery(queryPod, compositeQuery, subCube);

			var previous = cubeToQuery.put(subCube.getName(), subQuery);
			if (previous != null) {
				throw new IllegalStateException("Multiple cubes are named: " + subCube.getName());
			}
		});

		// Checked before pruning: a subCube whose subQuery is pruned below still recognises its measures, they simply
		// contribute nothing to this query
		checkAllMeasuresHaveSubQuery(compositeQuery, cubeToQuery);

		pruneMatchNoneSubQueries(cubeToQuery);

		return cubeToQuery;
	}

	/**
	 * Throws if a queried measure has no subQuery — meaning no subCube recognises it.
	 */
	protected void checkAllMeasuresHaveSubQuery(TableQueryV2 compositeQuery, Map<String, ICubeQuery> cubeToQuery) {
		if (EmptyAggregation.isEmpty(compositeQuery.getAggregators())) {
			return;
		}

		Set<String> coveredMeasures = cubeToQuery.values()
				.stream()
				.flatMap(q -> q.getMeasures().stream().map(IMeasure::getName))
				.collect(Collectors.toSet());

		Set<String> queriedMeasures =
				compositeQuery.getAggregators().stream().map(FilteredAggregator::getAlias).collect(Collectors.toSet());

		// BEWARE Do not check only for cubeToQuery emptyness as we may have both a valid measure and an unknown measure
		Set<String> orphans = Sets.difference(queriedMeasures, coveredMeasures);
		if (!orphans.isEmpty()) {
			throw new IllegalArgumentException(
					"Measures %s are not known by any subCube — check measure definitions.".formatted(orphans));
		}
	}

	/**
	 * Drops the subQueries whose filter is {@code matchNone}: they would return no row, so the round-trip to the
	 * subCube is spared. Happens typically on a filter on the compositeSlicer, which is awkward to catch in
	 * {@link #isEligible(ICubeWrapper, TableQueryV2)}.
	 */
	protected void pruneMatchNoneSubQueries(Map<String, ICubeQuery> cubeToQuery) {
		List<String> prunedCubes = cubeToQuery.entrySet()
				.stream()
				.filter(cubeAndQuery -> cubeAndQuery.getValue().getFilter().isMatchNone())
				.map(Map.Entry::getKey)
				.toList();

		prunedCubes.forEach(cube -> log.debug("Skipping subQuery on cube={} as its filter is matchNone", cube));
		cubeToQuery.keySet().removeAll(prunedCubes);
	}

	/**
	 * This method will check the columns in the compositeQuery are valid. This is done early as in later phase, each
	 * subCube will discard unknown columns, supposing another cube will take it in charge.
	 *
	 * @param compositeQuery
	 */
	protected void checkColumns(TableQueryV2 compositeQuery) {
		NavigableSet<String> groupedByColumns =
				new ConcurrentSkipListSet<>(compositeQuery.getGroupBy().getSortedColumns());
		Set<String> filteredColumns =
				new ConcurrentSkipListSet<>(FilterHelpers.getFilteredColumns(compositeQuery.getFilter()));

		optCubeSlicer.ifPresent(cubeSlicer -> {
			groupedByColumns.remove(cubeSlicer);
			filteredColumns.remove(cubeSlicer);
		});

		Stream<ICubeWrapper> cubeStream = cubes.stream();

		// `.getColumnsAsMap` can be slow, so we consider concurrency
		if (StandardQueryOptions.CONCURRENT.isActive(compositeQuery.getOptions())) {
			cubeStream = cubeStream.parallel();
		}

		// Due to concurrency, we can not stop early as soon as we confirmed all columns as known by at least one
		// subCube
		cubeStream.forEach(cube -> {
			Set<String> cubeColumns = cube.getColumnsAsMap().keySet();
			groupedByColumns.removeAll(cubeColumns);
			filteredColumns.removeAll(cubeColumns);
		});

		if (!groupedByColumns.isEmpty()) {
			throw new IllegalArgumentException(
					"unknown groupedBy columns: %s for query=%s".formatted(groupedByColumns, compositeQuery));
		} else if (!filteredColumns.isEmpty()) {
			throw new IllegalArgumentException(
					"unknown filtered columns: %s for query=%s".formatted(filteredColumns, compositeQuery));
		}

	}

	protected Stream<ITabularRecord> openStream(TableQueryV2 compositeQuery,
			final Map<String, ITabularView> cubeToView) {
		Map<String, ICubeWrapper> nameToCube = getNameToCube();
		Set<String> crossCubeCalculated = computeCrossCubeCalculatedColumns();

		return cubeToView.entrySet().stream().flatMap(e -> {
			ICubeWrapper subCube =
					Objects.requireNonNull(nameToCube.get(e.getKey()), () -> "Unknown cube=" + e.getKey());
			Set<String> subColumns = subCube.getColumnsAsMap().keySet();

			// Columns which are requested (hence present in the composite Cube/ one of the subCube) but missing
			// from current subCube.
			NavigableSet<String> subMissingColumns =
					new TreeSet<>(Sets.difference(compositeQuery.getGroupBy().getSortedColumns(), subColumns));

			Map<String, Object> missingColumnsAsmask;

			if (subMissingColumns.isEmpty()) {
				missingColumnsAsmask = ImmutableMap.of();
			} else {
				missingColumnsAsmask = LinkedHashMap.newLinkedHashMap(subMissingColumns.size());
				subMissingColumns.forEach(column -> missingColumnsAsmask.put(column,
						missingColumnMask(subCube, column, crossCubeCalculated)));
			}

			ITabularView subView = e.getValue();
			return streamRecords(compositeQuery, subCube, missingColumnsAsmask, subView);
		});
	}

	protected Stream<? extends ITabularRecord> streamRecords(TableQueryV2 compositeQuery,
			ICubeWrapper subCube,
			Map<String, Object> missingColumnsAsmask,
			ITabularView subView) {
		return subView.stream(slice -> {
			return oAsMap -> {
				return transcodeSliceToComposite(compositeQuery
						.getGroupBy(), subCube, slice, oAsMap, missingColumnsAsmask);
			};
		});
	}

	/**
	 * Resolves the value to mask into a sub-cube's slice for a missing groupBy column. Cross-cube calculated columns
	 * (see {@link #computeCrossCubeCalculatedColumns()}) collapse to {@link IColumnGenerator#COORDINATE_GENERATED} so
	 * the sub-cube's row merges with rows from cubes that declare the calculated column; other missing columns fall
	 * back to {@link #missingColumn(ICubeWrapper, String)} (typically the sub-cube name).
	 */
	protected Object missingColumnMask(ICubeWrapper subCube, String column, Set<String> crossCubeCalculated) {
		if (crossCubeCalculated.contains(column)) {
			return IColumnGenerator.COORDINATE_GENERATED;
		}
		return missingColumn(subCube, column);
	}

	protected Map<String, ICubeWrapper> getNameToCube() {
		Map<String, ICubeWrapper> nameToCube = new LinkedHashMap<>();
		cubes.forEach(cube -> nameToCube.put(cube.getName(), cube));
		return nameToCube;
	}

	protected CompatibleMeasures computeSubMeasures(TableQueryV2 compositeQuery,
			ICubeWrapper subCube,
			Predicate<String> isSubColumn) {
		Set<String> cubeMeasures = subCube.getNameToMeasure().keySet();

		Map<Boolean, List<FilteredAggregator>> predefinedToAggregators = compositeQuery.getAggregators()
				.stream()
				.collect(Collectors.partitioningBy(a -> cubeMeasures.contains(a.getAggregator().getColumnName())));
		// `Collectors.partitioningBy` always populates both keys; narrow @Nullable Map.get into non-null locals.
		List<FilteredAggregator> predefinedAggregators = Objects.requireNonNull(predefinedToAggregators.get(true));
		List<FilteredAggregator> notPredefinedAggregators = Objects.requireNonNull(predefinedToAggregators.get(false));

		// Measures which are known by the subCube
		Set<IMeasure> predefinedMeasures =
				// The subCube measure is in the Aggregator columnName
				// the Aggregator name may be an alias in the compositeCube (e.g. in case of conflict)
				predefinedAggregators.stream().map(fa -> {
					ISliceFilter compositeFilter = fa.getFilter();
					if (compositeFilter.isMatchAll()) {
						return MeasureHelpers.alias(fa.getAlias(), fa.getAggregator().getColumnName());
					} else {
						ISliceFilter subFilter = filterForColumns(subCube, compositeFilter, isSubColumn);

						return Filtrator.builder()
								.name(fa.getAlias())
								.underlying(fa.getAggregator().getColumnName())
								.filter(subFilter)
								.build();
					}
				}).collect(Collectors.toCollection(LinkedHashSet::new));

		// We also propagate to the subCube some measures which definition can be computed on the fly
		Set<FilteredAggregator> defined =
				// subCube does not know about `measure=k1`
				notPredefinedAggregators.stream()
						// EmptyAggregation needs no underlying column — it only materializes slices, so it must reach
						// every
						// subCube unconditionally (even those that do not declare any matching measure or column).
						// Otherwise: the subCube has a `column=k1` and we want to aggregate over `k1`,
						// so we propagate the provided definition to the subCube.
						// TODO Could we also propagate some transformators?
						.filter(a -> EmptyAggregation.isEmpty(a.getAggregator())
								|| isColumnAvailable(isSubColumn, a.getAggregator().getColumnName()))
						.collect(Collectors.toCollection(LinkedHashSet::new));

		return CompatibleMeasures.builder()
				.predefined(predefinedMeasures)
				.defined(defined.stream()
						.map(FilteredAggregator::toAggregator)
						.collect(Collectors.toCollection(LinkedHashSet::new)))
				.build();
	}

	protected boolean isEligible(ICubeWrapper subCube, TableQueryV2 compositeQuery) {
		Predicate<String> isSubColumn = makeSubColumnPredicate(subCube);
		CompatibleMeasures compatible = computeSubMeasures(compositeQuery, subCube, isSubColumn);

		// The cube is eligible if it has at least one relevant measure amongst the queried ones
		return !compatible.isEmpty();
	}

	protected ICubeQuery makeSubQuery(IQueryPod queryPod, TableQueryV2 compositeQuery, ICubeWrapper subCube) {
		Predicate<String> subCubeKnownColumns = makeSubColumnPredicate(subCube);

		// groupBy only by relevant columns. Other columns are ignored
		NavigableMap<String, IAdhocColumn> subGroupBy = new TreeMap<>();

		compositeQuery.getGroupBys()
				.forEach(compositeGroupBy -> subGroupBy.putAll(compositeGroupBy.getSortedNameToColumn()));

		subGroupBy.keySet().removeIf(Predicate.not(subCubeKnownColumns));

		ISliceFilter compositeFilter = compositeQuery.getFilter();
		ISliceFilter subFilter = filterForColumns(subCube, compositeFilter, subCubeKnownColumns);

		CompatibleMeasures subMeasures = computeSubMeasures(compositeQuery, subCube, subCubeKnownColumns);

		ICubeQuery query = CubeQuery.edit(compositeQuery)
				.filter(subFilter)
				.groupBy(GroupByColumns.of(subGroupBy.values()))
				// Reference the measures already known by the subCube
				.measures(subMeasures.getPredefined())
				// Add some measure given their definitions
				.measures(subMeasures.getDefined())

				// Some of the queried measures may be unknown to some cubes
				// (Is this relevant given we queried only the relevant measures?)
				.option(StandardQueryOptions.UNKNOWN_MEASURES_ARE_EMPTY)
				// We want carriers from the underlying cubes, to aggregate them properly
				// (e.g. a Top2 cross-cubes needs each cube to return its Top2)
				.option(StandardQueryOptions.AGGREGATION_CARRIERS_STAY_WRAPPED)

				.build();

		return AdhocSubQuery.builder().subQuery(query).parentQueryId(queryPod.getQueryId()).build();
	}

	protected Predicate<String> makeSubColumnPredicate(ICubeWrapper subCube) {
		Set<String> subColumns = subCube.getColumnsAsMap().keySet();

		// TODO Enable a subColumn to allow additional columns given some additional Predicate
		// It is useful to handle the fact a ICubeWrapper does not express explicitely all its columns (e.g. due to
		// aliasing)
		return subColumns::contains;
	}

	protected boolean isColumnAvailable(Predicate<String> isSubColumn, String subColumn) {
		// `*` is relevant if we're requesting `COUNT(*)`
		return ICountMeasuresConstants.ASTERISK.equals(subColumn) || isSubColumn.test(subColumn);
	}

	/**
	 * Executes all sub-queries and returns their results keyed by cube name in insertion order.
	 * <p>
	 * {@link CompositeCubesTableWrapper} is an in-process fan-out. It uses {@link QueryPod#getExecutorService()} which
	 * is a Virtual Thread executor when the query is concurrent, so all sub-queries can run in parallel without
	 * exhausting platform threads.
	 */
	@SuppressWarnings("PMD.ExceptionAsFlowControl")
	protected Map<String, ITabularView> executeSubQueries(IQueryPod queryPod, Map<String, ICubeQuery> cubeToQuery) {
		Map<String, ICubeWrapper> nameToCube = getNameToCube();

		try {
			if (!StandardQueryOptions.CONCURRENT.isActive(queryPod.getOptions())) {
				// Sequential path: run every sub-query on the calling thread
				Map<String, ITabularView> result = new LinkedHashMap<>();
				cubeToQuery.forEach((cubeName, query) -> {
					ICubeWrapper subCube =
							Objects.requireNonNull(nameToCube.get(cubeName), () -> "Unknown cube=" + cubeName);
					try {
						result.put(cubeName, executeSubQuery(subCube, query));
					} catch (RuntimeException e) {
						throw new IllegalArgumentException("Issue querying %s with %s".formatted(cubeName, query), e);
					}
				});
				return result;
			} else {
				// Concurrent path: submit to the CPU pool (not the DB/I-O pool) to avoid pool re-entrancy deadlock
				ListeningExecutorService cpuPool = queryPod.getExecutorService();
				Map<String, CompletableFuture<ITabularView>> futures = new LinkedHashMap<>();
				cubeToQuery.forEach((cubeName, query) -> {
					ICubeWrapper subCube =
							Objects.requireNonNull(nameToCube.get(cubeName), () -> "Unknown cube=" + cubeName);
					futures.put(cubeName, CompletableFuture.supplyAsync(() -> {
						try {
							return executeSubQuery(subCube, query);
						} catch (RuntimeException e) {
							throw new IllegalArgumentException("Issue querying %s with %s".formatted(cubeName, query),
									e);
						}
					}, cpuPool));
				});
				Map<String, ITabularView> result = new LinkedHashMap<>();
				futures.forEach((cubeName, future) -> result.put(cubeName, future.join()));
				return result;
			}
		} catch (RuntimeException e) {
			throw AdhocExceptionHelpers.wrap("Issue querying table=%s".formatted(queryPod.getTable().getName()), e);
		}
	}

	protected ITabularView executeSubQuery(ICubeWrapper subCube, ICubeQuery query) {
		return subCube.execute(query);
	}

	/**
	 *
	 * @param cube
	 *            the underlying cube
	 * @param slice
	 *            a slice from the underlying cube
	 * @param measures
	 * @param missingColumnsMask
	 *            the columns in the compositeQuery groupBy, missing in the underlying cube
	 * @return
	 */
	protected ITabularRecord transcodeSliceToComposite(IGroupBy groupBy,
			ICubeWrapper cube,
			ISlice slice,
			Map<String, ?> measures,
			Map<String, ?> missingColumnsMask) {
		ISlice compositeSlice;
		if (missingColumnsMask.isEmpty()) {
			compositeSlice = slice;
		} else {
			compositeSlice = slice.addColumns(missingColumnsMask);
		}

		return TabularRecordOverMaps.builder().aggregates(measures).slice(groupBy, compositeSlice).build();
	}

	protected Object missingColumn(ICubeWrapper cube, String column) {
		return columnsManager.onMissingColumn(cube, column);
	}

	/**
	 * A column is <em>cross-cube calculated</em> if at least one sub-cube exposes it with the {@code generated} or
	 * {@code calculated} tag in {@link ICubeWrapper#getColumns()} — i.e. it is produced by an {@link IColumnGenerator}
	 * (e.g. an {@code IDecomposition} inside a Dispatchor) or by a {@code FunctionCalculatedColumn} /
	 * {@code EvaluatedExpressionColumn} registered on a {@code ColumnsManager}.
	 *
	 * When such a column appears in a composite query, sub-cubes that do NOT declare it must treat filters / groupBys
	 * on it as orthogonal (the column is calculated from their perspective too), rather than translating them to
	 * {@code matchNone} or a cube-name fallback coordinate. This preserves the same semantics as a declaring sub-cube,
	 * where a filter on a calculated column is auto-suppressed for measures that do not flow through it, and a groupBy
	 * collapses to {@link IColumnGenerator#COORDINATE_GENERATED}.
	 *
	 * @return the set of column names calculated in at least one sub-cube.
	 */
	protected Set<String> computeCrossCubeCalculatedColumns() {
		Set<String> calculated = new LinkedHashSet<>();
		cubes.forEach(cube -> cube.getColumns().forEach(metadata -> {
			Set<String> tags = metadata.getTags();
			// Tag strings are produced by CubeWrapper.getColumnsWithoutAliases; no shared constant exists today.
			if (tags.contains(IAdhocTags.TAG_GENERATED) || tags.contains(IAdhocTags.TAG_CALCULATED)) {
				calculated.add(metadata.getName());
			}
		}));
		return calculated;
	}

	/**
	 *
	 * @param subCube
	 * @param filter
	 *            a {@link ICubeQuery} filter
	 * @param isSubColumn
	 *            is the column available in a {@link ICubeWrapper}
	 * @return the equivalent {@link ISliceFilter} given the subset of columns
	 */
	protected ISliceFilter filterForColumns(ICubeWrapper subCube, ISliceFilter filter, Predicate<String> isSubColumn) {
		Set<String> crossCubeCalculated = computeCrossCubeCalculatedColumns();
		return SimpleFilterEditor.suppressColumn(filter, isSubColumn.negate(), f -> {
			if (crossCubeCalculated.contains(f.getColumn())) {
				// The column is calculated in some other sub-cube; treat it as calculated for this sub-cube too,
				// so the filter is auto-suppressed rather than translated to matchNone.
				return ISliceFilter.MATCH_ALL;
			}
			return onMissingFilterColumn(subCube, f);
		}, Optional.empty());
	}

	protected ISliceFilter onMissingFilterColumn(ICubeWrapper subCube, IColumnFilter columnFilter) {
		Object cubeCoordinateIfMissing = missingColumn(subCube, columnFilter.getColumn());

		if (columnFilter.getValueMatcher().match(cubeCoordinateIfMissing)) {
			// The filter matches the default coordinate: it matches the whole subCube
			return ISliceFilter.MATCH_ALL;
		} else {
			return ISliceFilter.MATCH_NONE;
		}
	}

	/**
	 * This will register all measure of underlying cubes into this {@link IMeasureForest}. It will enable querying
	 * subCube measures from the composite cube.
	 * 
	 * @param compositeForest
	 *            the forest with composite cube own measures.
	 */
	public IMeasureForest injectUnderlyingMeasures(IMeasureForest compositeForest) {
		Set<String> compositeMeasures = new LinkedHashSet<>(compositeForest.getNameToMeasure().keySet());

		SetMultimap<String, String> measureToCubes = HashMultimap.create();

		Set<IMeasure> measuresToAdd = new LinkedHashSet<>();

		cubes.forEach(subCube -> {
			subCube.getMeasures().stream().forEach(subMeasure -> {
				String subMeasureName = subMeasure.getName();

				String compositeMeasureName;

				String cubeName = subCube.getName();
				if (compositeMeasures.contains(subMeasureName)) {
					log.debug("{} is a measureName both in composite and in {}", subMeasureName, cubeName);
					compositeMeasureName = conflictingSubMeasureName(subMeasureName, cubeName);

					if (compositeMeasures.contains(compositeMeasureName)) {
						// TODO Loop until we find an available measureName
						throw new IllegalArgumentException(
								"%s is a measure in both composite and %s, and %s is a composite measure"
										.formatted(subMeasureName, cubeName, compositeMeasureName));
					}
				} else {
					compositeMeasureName = subMeasureName;
				}

				measureToCubes.put(compositeMeasureName, cubeName);

				IMeasure compositeMeasure = wrapAsCompositeMeasure(subCube, subMeasure, compositeMeasureName);
				measuresToAdd.add(compositeMeasure);
			});
		});

		measureToCubes.asMap()
				.entrySet()
				.stream()
				.filter(e -> e.getValue().size() >= 2)
				.forEach(e -> log.debug("measure={} is provided by cubes: {}", e.getKey(), e.getValue()));

		MeasureForest.MeasureForestBuilder builder = MeasureForest.edit(compositeForest);

		builder.measures(measuresToAdd);

		return builder.build();
	}

	/**
	 * 
	 * @param subCube
	 * @param subMeasure
	 *            the measure as defined in the cub cube
	 * @param compositeMeasureName
	 *            the name for given measure in the composite cube
	 * @return
	 */
	protected IMeasure wrapAsCompositeMeasure(ICubeWrapper subCube, IMeasure subMeasure, String compositeMeasureName) {
		SubMeasureAsAggregatorBuilder measureBuilder = SubMeasureAsAggregator.builder()
				// this may or may not match the underlyingCube name
				.name(compositeMeasureName)
				.subMeasure(subMeasure.getName());

		// If some measure is returned by different cubes, we SUM the returned values
		// TODO The aggregationKey should be evaluated given the Set of providing Cubes
		measureBuilder.aggregationKey(aggregationKeyForSubMeasure(subCube, subMeasure))
				.aggregationOptions(aggregationOptionsForSubMeasure(subCube, subMeasure));

		if (subMeasure instanceof IHasUnderlyingMeasures hasUndelryingMeasures) {
			// The underlying measure of subCube measure are useful for information purposes
			// e.g. enabling easy underlying measure selection in Pivotable
			measureBuilder.underlyings(hasUndelryingMeasures.getUnderlyingNames());
		}

		return measureBuilder.build();
	}

	protected String conflictingSubMeasureName(String measureName, String cubeName) {
		return measureName + "." + cubeName;
	}

	protected String aggregationKeyForSubMeasure(ICubeWrapper cube, IMeasure subMeasure) {
		if (subMeasure instanceof IHasAggregationKey hasAggregationKey) {
			return hasAggregationKey.getAggregationKey();
		} else {
			return SumAggregation.KEY;
		}
	}

	protected Map<String, ?> aggregationOptionsForSubMeasure(ICubeWrapper subCube, IMeasure subMeasure) {
		if (subMeasure instanceof IHasAggregationKey hasAggregationKey) {
			return hasAggregationKey.getAggregationOptions();
		} else {
			return ImmutableMap.of();
		}
	}

	@Override
	public Map<String, ?> getHealthDetails() {
		Map<String, Object> details = new LinkedHashMap<>();

		cubes.forEach(cube -> {
			details.put("subCube." + cube.getName(), CubeWrapper.makeDetails(cube));
		});

		return details;
	}

	/**
	 * Fans out the invalidation to every sub-cube that is itself an {@link IHasCache} (typically a {@link CubeWrapper},
	 * whose own {@link CubeWrapper#invalidateAll()} also propagates to the underlying {@link ITableWrapper}). Sub-cubes
	 * that do not opt into {@link IHasCache} are left untouched.
	 */
	@Override
	public void invalidateAll() {
		cubes.forEach(cube -> {
			if (cube instanceof IHasCache cubeCache) {
				cubeCache.invalidateAll();
			}
		});
	}

}
