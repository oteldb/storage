# `query/` — the read seam (L4) and what sits just above it

The library **stops at the fetch contract**. Query languages and planners are the embedder's.

`query/xregexp` extracts required literal substrings and their word-boundary hints. Embedders can
derive whole-word Bloom probes with `index/bloom.SafeTokens`. Exact byte predicates use the same
extractor for a substring precheck before evaluating the regexp.

## `fetch` — the dual-shape contract

`Request{Tenant, Signal, Start, End, Matchers, Conditions, AllConditions, BloomHints, Projection, SecondPass,
Limit, Reverse, Recycle, Scope}` carries two **operator-free** predicate families:

- **Matchers** — `Matcher{Name, Match func(signal.Value) bool, Spec, StringValues}` resolve **identity** over postings
  (a metric series, a log stream). Absent labels are passed to the callback as
  `signal.EmptyValue`; local postings and requester-side RPC rechecks apply the same rule.
  `StringValues` carries a finite necessary set for string-valued labels: owners reject other
  strings but retain non-string and absent values for the callback recheck. This avoids imposing
  one text projection on typed attributes. Unlike exact `Spec`, it cannot justify remote limits,
  numeric counts, label-only metadata, or cache hits without the original callback.
- **Conditions** — `Condition{Column, Match, Tokens, Equal, AnyEqual}` filter the **per-record
  columns** within that identity. `Tokens`/`Equal`/`AnyEqual` are pruning hints checked against a
  part's blooms, never a replacement for `Match`. `AnyEqual` is a disjunction *inside* one condition
  — conditions AND, so an N-value equality cannot be spelled as N conditions; build it with
  `AnyEqualSet`, which sorts and dedups. Nil and empty both mean "no hint".
  `Int64Range` applies only to fixed physical signed-integer columns. Optional inclusive/exclusive
  bounds compare directly without floating conversion or endpoint arithmetic. Callers must never
  attach it to attributes (including colliding names) or logical floats stored as integer bits.
  Unknown/missing/wrong-kind column statistics retain parts; the callback still judges rows.

`BloomHints` are required tokens used by the record planner to reject parts before opening columns.
`RequiredLogLabels` similarly tests key presence across stream and record attributes. The
requester rechecks the actual label value, and callers omit labels that can be synthesized.
The cluster RPC uses them where the caller's exact row predicate cannot travel over the wire.
The requester still verifies the surviving rows.

Neither is an operator enum, so equality/regex/negation and condition extraction live in the
language layer and storage stays operator-free. `Fetch` returns an `Iterator` of
`*Batch{ID, Series, Timestamps, Values, Columns, ScaleFactors}` — metrics populate `Values`,
record signals the named `Columns` (`Projection` narrows, `SecondPass` post-filters); the other
signal's fields stay zero-valued.

Optional capabilities, discovered by walking the `Unwraper` decorator chain:

- **`GridCounter`** — counts series presence across a nanosecond `WindowGrid`, optionally grouped
  by one label's canonical text. Windows are left-open and right-closed, additionally clipped by
  the request. Duplicate timestamps and sampling weights do not multiply presence. Single-child
  decorators expose it; fanouts require an explicit implementation. `promql.CountSeriesGrid`
  declines hidden-label predicates/grouping or an absent capability with
  `ErrCountGridUnsupported`, so the embedder retains its full-aggregate fallback.
  `MergeDisjoint` adds sequential grid-count fanout only under an explicit caller ownership
  proof. The proof includes effective IDs after overflow/remapping and is invalidated before
  overlap can be published. Ordinary `Merge` never sums child counts; sample fallback still
  deduplicates IDs, including when the proof or a child capability is unavailable.
  Instant `CountSeries`/`CountSeriesBy` can use a single-step presence grid when ordinary
  counters are absent. Its width is the inclusive request window; aggregate bucketing
  still declines synthetic one-step grids.

- **`Limit`/`Reverse`** — ordered top-N. Filtering runs first, the limit selects over survivors.
  The result is a deliberate **superset** (rows tying at the boundary timestamp are kept), so the
  caller's own exact ordering never loses a boundary row. Honored by the record engine; the metric
  engine ignores it (PromQL needs every sample).
- **`Counter`/`GroupCounter`** — count-shaped reads answered without materializing samples or
  labels: a lightweight existence plan over the live buffers plus, for flushed data, a sorted
  intersection against the part index (a fully-covered part decodes **nothing**; only window-edge
  parts decode, and only their timestamp column). `CountBy` groups by a label's canonical text over
  the same flattened key space postings sees.
- **`SeriesLister`** — identity enumeration, **series-only**: matched ids from the postings index
  plus the matched ids each window-overlapping part's series index holds. No column is read, so the
  cost is proportional to matched cardinality alone, not to the window's depth. It backs the label
  endpoints (`LabelNames`/`LabelValues`/`/series`), whose answer is a set of identities — a
  fetch-based answer decodes every sample of every matching series, so an unmatched selector cost
  (cardinality × window). The price is a **part-granular** window (a series in an overlapping part is
  listed even with no sample inside), which is what Prometheus' block-granular label endpoints
  return; exact existence checks use `Counter` or fetch samples. Enumeration **composes across a
  fan-out** — identities are
  content-addressed, so `Merge` unions and dedups them (a child without the capability contributes
  the identities of a plain fetch), and the cluster read seam re-exposes its shard gather.
- **`LabelLister`** — the label-metadata twin, answered from the **inverted index** rather than from
  series: with no matchers the walk is over the postings' (name → values) map, so a template
  variable's `/api/v1/label/<name>/values` costs O(distinct values) instead of O(series) — microseconds
  where the identity path takes seconds at high cardinality. Callers must push **every** matcher
  (the answer is strings, so a matcher that could not be pushed has nowhere to be re-checked); a
  fan-out with an incapable child returns `ErrLabelsUnsupported` rather than answering from a subset,
  and the caller drops to `SeriesLister` and then to Fetch.
- **`Recycle` + `Batch.Release`** — opt-in buffer reuse through a shared release hook.
  Pass-through decorators forward it; a decorator that retains or clones a batch emits hookless
  copies and releases its inputs.

The iterator is **streaming by contract**: a batch is produced per `Next`, so a consumer that folds
and releases stays O(1) in matched series. The flip side is that the producer's resources live until
`Close` — the metric engine's iterator pins its parts and holds its decode-memory reservation for the
whole iteration — so **every caller must Close** (`Drain` does it for you, at the cost of
materializing the result set it was meant to avoid).

`Merge(fetchers...)` is the fan-out combinator (union by series id, timestamp-ordered, later child
wins a duplicate) backing multi-tenant and cluster reads; `MergeBatches` is its batch-level form (a
materializing merge over already-drained groups, used by `SplitFetcher`). Children are opened
concurrently under a bound into per-index slots — child order decides the duplicate-timestamp winner
— then merged **lazily**: a k-way merge holds one pending batch per child and emits the smallest id,
so peak resident is O(children), not O(children × series). The ordering is a **min-heap** keyed on
`(pending id, child index)` — O(log children) a step, since a cross-tenant or wide-shard fan-out has
one child per engine — and the index tie-break is what preserves the later-child-wins rule. It relies
on each child yielding ascending series ids — every producer here does (postings resolution is
sorted, and `MergeBatches` sorts too), and a child that breaks it fails the iteration with an error
rather than being silently mis-merged.
A series only one child carries is passed through untouched, hook and columns intact; a federated one
is cloned and its contributors released, carrying each sample's sampling weight (`ScaleFactors`) with
it — a merged sampled series that lost its weights would under-report every count/sum/rate over it.

## `scale` — scale-out decorators

The part of an L5 query frontend expressible **purely over the contract**, so an embedder composes
it without the library owning a language:

- **`SplitFetcher`** splits a window into sub-windows **aligned to multiples of Interval** — grid
  alignment (not request-relative) is what makes overlapping queries share sub-windows — fetches
  them concurrently **under a bound** (a 30-day range at hourly interval is 720 sub-windows, each
  pinning parts and reserving decode memory while in flight) and merges. A narrow window is a transparent pass-through.
- **`CacheFetcher`** memoizes only **fully-pushable** requests: every matcher must carry a
  serializable equality `Spec`, so the key (tenant ‖ window ‖ sorted specs) is exact and a hit can
  never drop a matching series. An opaque matcher bypasses. There is no invalidation, so a
  **`Freshness`** guard keeps the recent window uncached.

Nested (`Split` over `Cache`), settled sub-windows cache while the most recent is always re-fetched
— the standard query-frontend behavior.

## `promql` — optional adapter

The library implements **no** query language. This package bridges the fetch seam to the Prometheus
`storage.Queryable` for embedders using the Prometheus engine; it contains **no engine** and is the
**only package importing prometheus** (importing it is opt-in).

- **Matcher lowering — condition extraction lives here, never in storage.** Visible-label
  predicates include negation and empty-string matches: absence projects to the empty string,
  and postings unions the missing-label series when the callback accepts it. Hidden internal
  labels stay in the adapter for checking after projection. Nonempty equality receives an exact
  serializable spec. Empty equality and finite positive regexps receive necessary string-value
  hints; absent and non-string values retain the full callback. Regexp candidates come from
  Prometheus after a nonexpanding syntax guard excludes incomplete empty branches and byte-ambiguous
  patterns. Cluster label-only metadata still declines necessary-only hints and falls back to identities.
  `Counter`/`GroupCounter` and local `LabelLister` receive these same predicates without a sample
  fetch. Every fetched identity is still re-checked against the full Prometheus matcher set.
- **Label projection.** `signal.Series` → `labels.Labels`: attributes flatten, scope name/version
  under `otel.scope.*`, internal reserved labels hidden, `__name__` kept. It is a pure function of
  the content-addressed id, so a `Queryable` memoizes it per id.
- **Series metadata.** `SelectHints.Func == "series"` uses `SeriesLister` through the same
  identity projection as label enumeration, with no sample fetch when the capability is available.
  Projected label sets are deduplicated (several physical identities can hide the same internal
  labels), and sorted when requested. Limits remain with the caller so truncation warnings retain
  their boundary lookahead.
- **Zero-copy samples.** Series iterators read the batch's slices directly (ns→ms on the fly), no
  per-sample copy or interface boxing; Select sets `Recycle` and `querier.Close` releases.
- **Sampling weights are carried and announced, never applied.** A `chunkenc.Iterator` is a plain
  sample stream with no weight channel, and `ScaleFactors` is a *row* weight whose meaning depends
  on the operator: `count_over_time`, `sum_over_time` and anything treating a point as an event
  want it; an instant read, `min`/`max`, and `rate`/`increase` over a cumulative counter (first/last
  point — sampling costs resolution, not mass) are exact without it. Folding the weight into the
  value would scale gauges and cumulative counters (a `rate` N× too high); emitting a kept sample N
  times fabricates points at a duplicate timestamp and breaks `changes`/`resets`/`deriv`; refusing
  sampled series turns an overload-degradation mechanism into a query outage for the majority of
  queries that are unbiased. So the adapter serves rows as stored, attaches **`SampledWarning`**
  (a `PromQLWarning` the engine propagates to the result's warnings) when any returned series has a
  weight above 1 — a weight counts the rows a point stands for (`ceil(observed/budget)` for a sampled
  row, the bucket's population for an Avg downsample representative), so a 0 or 1 carries no
  information and is never multiplied in — and exposes the weights on every series via
  **`WeightedSeries`**, in iterator order, for an embedder's weight-aware operator. Unbiased
  per-sample counts/sums over a sampled tenant belong to a consumer that reads the weight — this
  adapter or the fetch seam directly — not to the Prometheus engine.
- **The warning claims nothing is exact.** Only a sampling weight leaves a cumulative counter's
  `rate` intact; an Avg rollup replaces counter values with bucket means, so `rate`, `increase`,
  `resets` and other reset-sensitive functions over it are approximate. A weight does not say which
  kind it is, so `SampledWarning` says both counts and rates may be off.
- `PushableMatchers`/`MatchesAll`/`PromLabels` are exported as the single source of truth for the
  Prom↔storage projection, so an embedder building its own pushdown reuses them.

The embedder owns evaluation and result types — the library defines no query-result type.

## `profile` — EXPLAIN ANALYZE

Opt-in per query (`profile.WithCollector(ctx)`; nil collector ⇒ no-op, the default). Operators push
timed nodes onto a concurrency-safe tree. **Distributed:** the read RPC sets a header when a
collector is active, the peer runs under its own collector and prepends its encoded tree
(bounds-checked, fuzzed) to the response, which the requester grafts as a `remote {addr}` subtree.

`fetch.TryFetcher` is an optional local read capability for independently owned query producers.
It preserves fetch results and iterator cleanup, but decode admission never queues or force-admits:
contention returns `ErrDecodeBusy` with no reservation; unsupported decorators return
`ErrTryUnsupported`. Capability discovery must not unwrap routing or read-policy decorators.
An independent producer owns its own `fetch.Scope`; borrowing a waiting caller's scope would mix
lifetimes and defeat admission. Already-owned scope growth and oversized-alone admission retain
ordinary accounting. This is not a nonblocking I/O or engine-lock guarantee.

`Condition.PhysicalColumn` is an explicit caller claim used only to preserve routed projections.
Every condition must make that claim and name an explicitly projected column; `SecondPass` disables
it. Unmarked, attribute, mixed or incompletely projected conditions keep full-column fallback.
Requester callbacks remain authoritative, and conditions still prevent remote row-limit pushdown.
