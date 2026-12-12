---
ddx:
  id: FEAT-003
  type: feature-specification
  activity: frame
  status: draft
  authoring:
    home: repo
  links:
  - id: ashlar.prd
    kind: informed_by
---

# Feature Specification: FEAT-003 — Graph query path

**Feature ID**: FEAT-003
**Status**: Draft
**Priority**: P0
**Owner**: Ashlar owner; technical lead to designate
**Covered PRD Subsystem(s)**: Graph query path
**Covered PRD Requirements**: FR-3
**Cross-Subsystem Rationale**: None — single subsystem.

## Overview

Analytics engineers can follow typed relationships over the selected gold schema.
The capability is a supported query path with examples and limits; a new graph
language or compiler is not a prerequisite.

## Ideal Future State

An engineer answers a concrete TypeA–TypeB–TypeC question and can explain
which identities, parallel paths, snapshot, and unsupported behaviors it returns.

## Problem Statement

A physically valid table layout can still be unsuitable for graph queries.
Unbounded expansion, type filtering, and degree skew can make a small attractive
example misleading at the scale described in the brief.

## Functional Areas

Single capability: bounded relationship queries and their feasibility evidence.

## Requirements

- **QUERY-01:** The query path must support isolated-node lookup, filtered
  directed one-hop traversal, and a fixed two-hop pattern over typed properties.
- **QUERY-02:** Query examples must state direction, endpoint/type filters,
  duplicate-node versus distinct-path semantics, parallel-edge treatment,
  cycle handling, and which published snapshot they observe.
- **QUERY-03:** Execute Weft-compiled SQL joins on publication-pinned data and
  the shared graph corpus through GraphFrames, PuppyGraph Cypher/Gremlin and
  Microsoft Fabric Graph GQL. Qualify each runtime, model and supported subset
  independently; missing engine access affects that lane. Preserve compiler SQL
  and obligations. Recursive SQL remains an optional version-gated experiment.
- **QUERY-04:** Results must match a hand-auditable oracle on a shared fixture;
  adapters must preserve original node and edge identities without collisions.
- **QUERY-05:** The feasibility record must name node/edge counts, degree skew,
  isolated fraction, property width, selectivity, compute/version, query plan,
  elapsed time and cost where available. Extrapolation must be marked as such.

- **QUERY-06:** Identity lookup, filtered lists, one-hop and fixed-depth traversal,
  counts grouped by a property or related entity property, and changes-since reads
  must declare work/result bounds. List continuation and truncation must be
  observable; a partial count must never be presented as an exact complete count.
- **QUERY-07:** Every read must identify its publication boundary and per-source
  progress. A caller requiring a minimum source position must receive a result
  meeting it or an explicit not-yet-satisfied outcome under a bounded wait policy.
  Multi-feed progress must not be collapsed into an invented scalar position.
- **QUERY-08:** Reads on behalf of an end user must preserve the authorization
  context through the selected enforcement boundary. Empty authorized results,
  authorization refusals and unavailable execution must be distinguished when
  policy permits; refusal detail must not leak protected entity existence.
  Unsupported user delegation must be reported, never replaced silently with
  broader service permissions.
- **QUERY-09:** Counts and traversal must respect the same effective row/column
  policy as lookup. Cached or continued results must preserve the declared
  publication and authorization boundary or explicitly require a restart.

### Non-Functional Requirements

- 100% query result identity and multiplicity agreement on the selected corpus.
- Every reported measurement identifies workload and execution environment.
- No billion-node support claim from a smaller trial; latency/cost budgets are
  provisional operational targets. Report their measured status; they do not
  gate the physical-design/schema-package milestone. Production performance
  support still requires evidence at its claimed workload.

## User Stories

- [US-003 — Query a typed graph](../user-stories/US-003-query-typed-graph.md)

## Edge Cases and Error Handling

An absent starting node yields no matches; an isolated starting node remains
queryable with no outgoing results. Parallel edges must not disappear without
an explicit distinct-node request. Cycles must not expand a fixed-depth query
beyond its stated depth. Reaching a resource cap must be reported, not presented
as a complete result. Invalid unpublished snapshots must not be queried as valid.

## Success Metrics

The analytics engineer reproduces all bounded-query answers from the package
and can identify the selected execution path and its unsupported operations.

## Constraints and Assumptions

GraphFrames is a Spark compute library, not a store. A fixed two-hop join is
in scope; arbitrary multi-hop algorithms are deferred. CONTRACT-002 and
CONTRACT-004 govern read results and publication resolution. Target-specific
adapter mappings require explicit versioned contracts and runtime qualification
within those boundaries; unresolved PRD Q4–Q5 decisions remain target-specific.

## Consumer input and open decisions

Consumer input P4–P6 motivates
QUERY-06–QUERY-09. Exact cursor format, query syntax and response/error surfaces
belong in a read Contract. PRD Q11 must select count semantics, pagination order,
minimum-position timeout and authorization disclosure rules. Unity Catalog
(Databricks’ data governance service) is a candidate enforcement boundary;
end-user delegation and effective policy require version-specific execution
proof. “Interactive” and “a few seconds” are workload aspirations, not SLAs.

## Native lookup and scale direction

The owner selected 1B nodes with more edges and requested low-latency singleton
lookup directly on Databricks. SPIKE-001 records provisional performance targets
and table-layout candidates. These performance targets guide measurement and
tuning. The Fabric integration lane is required; the native Databricks singleton
path runs independently of Fabric.

## Dependencies

FEAT-002, FEAT-004 for incremental progress, PRD FR-3, and query research.
GraphFrames execution is a required integration lane; installing it is not a
prerequisite for native Databricks singleton reads or other independent engines.

## Local evidence

The pinned local image is PuppyGraph 1.13.0, digest
`sha256:0e0b1796ddc69744864db8709a5a908efeaaeeb4a3b37abb949e287842f72310`.
It answered the finite immutable-export corpus in Cypher and Gremlin, and all
seventeen original archaeology and ecology scenarios in both languages, against
independent expected results. PuppyGraph 1.23.1 answered those seventeen
Gremlin scenarios and failed the archaeology `evidence-links` Cypher check: the
optional source occurrence witness bag differed from the independent oracle.
The documented local commands therefore use 1.13.0 only. That image bundles
DuckDB 1.0.0, which reads storage version 64 and refuses a host DuckDB 2.0.0
file (storage version 999). `storage_compatibility_version` does not change
the header. The two local query commands export the carrier as Parquet and
import it with the image CLI, into the original filename, before sealing the
receipt. Every other DuckDB writer stays on the host 2.0.0 file. This is not
a CI engine and it does not make a support claim.

QUERY-03: the local PuppyGraph Cypher and Gremlin lanes can be qualified on
this finite corpus and on the seventeen scenarios. Weft SQL joins on
publication-pinned data, GraphFrames, and Fabric GQL still need their own
runtimes. Recursive SQL stays an optional version-gated experiment.

QUERY-05: a local run can name node and edge counts, degree skew, isolated
fraction, property width, engine version, and elapsed time for these tiny
graphs. Selectivity, a stored query plan, cost, and a cloud compute record
still need Databricks or Fabric. Do not extrapolate these timings.

DuckDB on Parquet is the recommended light local engine. Plain SQL joins and a
recursive CTE matched the finite two-hop oracle, including parallel self-loops
and an isolated node, and signed 64-bit extremes survived a Parquet round trip.
DuckPGQ (`CREATE PROPERTY GRAPH` and `GRAPH_TABLE` on real tables) matched the
same two-hop oracle and stays optional. Views cannot back a property graph.
This slice does not add a DuckDB engine adapter.

DataFusion is not planned. Its SELECT documentation supports `WITH RECURSIVE`
as an anchor `UNION ALL` step, enabled by default, and does not document a
property-graph language.

Polars is not planned. Stable SQL documents joins, windows, and `QUALIFY`, and
does not document `WITH` or a property-graph language. A later recursive-CTE
change accepts only an anchor `UNION ALL` step, not `UNION` without `ALL` and
not mutually recursive queries.

## Out of Scope

New query language/compiler, general path algorithms, GraphQL, MCP, production
graph projection deployments, and cross-store live query federation. PuppyGraph,
GraphFrames and Fabric graph-release/native-query integration are required
bounded toolkit workflows. Native singleton queries remain on Databricks.

## Review Requirements

Review verifies FR-3 and QUERY-01–QUERY-09 against governed contracts and the
selected runtime corpus. Support claims require actual result, identity,
multiplicity and publication-boundary evidence for each declared engine subset;
record execution outcomes in build evidence.
