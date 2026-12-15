# Bucket index

The index commits sample entries, WAL epochs, repair obligations and immutable series roots
in one conditional write. Sample block lineage applies only to `Entries` and `Wanted`.

`SeriesRoots` binds identity-only run prefixes to SHA-256 manifest digests. Roots carry no
sample times, coverage, statistics or ancestry. Missing roots must never become sample holes.

Readers accept v1 through v14. Without later features, writers preserve v8 or append sorted
series roots in v9. V10 adds retirements, and v11 fences ordinal sidecars and descriptor WAL
references. V12 persists metric capability bits, including the v11 compact-metadata flag. An
engine enables packed WAL only after the capability is confirmed by publication or catalog load.
Unrecognized flags fail closed.
Malformed paths, missing bindings, duplicate prefixes and conflicting bindings fail closed.

A v12 capability bit carries the optional metric reference allocation high-water mark. A range
is usable only after its owner publishes the updated mark by CAS. Rebase and private mirror
installation preserve the greatest observed mark even when the catalog contains no sample parts.
Readers that do not recognize the capability reject the catalog. A reference also needs an
immutable dictionary binding, so a mark alone can never identify a series.

V13 maps allocated ranges to descriptor root prefixes in the same catalog as their manifest
digests. Ranges are disjoint, stay within the high-water mark, and survive root retirement.
Catalogs without bindings retain their earlier versions.
V14 scopes private allocations to the ownership term. Mirror and repair preserve range bindings
alongside the active roots and retired dictionaries named by those allocations.
The compact reference WAL capability fences older readers before they replay shorter records.

Use `MergeSeriesRoots` during adoption/rebase and include pending roots in every retry.
The helper returns owned storage and preserves all inputs. `AddSeriesRoot` also refuses
replacement with a different digest; `Save` validates the canonical list before its CAS.

Roots are append-only until metadata GC implements dependency and snapshot ownership.
Callers must sync root objects before publishing the index, pin read snapshots, protect roots
from orphan sweeps, and copy/repair their closure before installing dependent sample catalogs.

Clustered catalogs declare the shared-series feature. Private mirrors sync the descriptor closure
before a local CAS, and repair publishes transferred roots with the sample entries. Callers must
reject incompatible root-bearing catalogs before mutation.

The assigned metric ID capability carries the shard's collision high-water mark. It
fences readers of the earlier metric layouts before they can replay assigned-ID records.
