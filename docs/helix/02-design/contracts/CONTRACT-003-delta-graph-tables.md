---
ddx:
  id: CONTRACT-003
  type: contract
  activity: design
  status: draft
  authoring:
    home: repo
  links:
  - id: FEAT-002
    kind: informed_by
  - id: FEAT-003
    kind: informed_by
  - id: FEAT-004
    kind: informed_by
  - id: ADR-001
    kind: informed_by
---

# Contract: Delta graph tables

**Contract ID**: CONTRACT-003
**Type**: schema
**Version**: proposed ashlar-delta/0.3
**Status**: Draft

## Purpose

Define actual warehouse tables close to Truss's accepted generic object/edge
layout, with rebuildable scalar-column projections for graph tools and filtered
analytics. Singleton lookup MUST be native Databricks SQL over Delta; no Fabric
Graph dependency is permitted for that path.

**Architecture:** Canonical state resides in Unity
Catalog managed Delta tables. Latency is an operational measurement, not an
architecture acceptance gate; preservation, identity and publication correctness
remain contract requirements.

## UMF model and generation

UMF MUST own reusable Delta DDL generation and explicit versioned extensions for
missing Delta semantics. Author the eight runtime carriers in the
[canonical UMF documents](../models/ashlar-delta-runtime/README.md), preserving
exact columns, nullability, clustering and table properties through
`umf.delta.definition` 0.1.0 and `umf.delta` 0.1.0. Installation MUST consume
checked generated output and refuse stale source/model hashes. Generation creates
managed CREATE proposals; migration and retention changes require explicit intent.

The microsite MUST consume the model for its runtime schema diagram and complete
physical fields. Logical identity Keys and edge endpoint Relationships state
publisher requirements, not Delta FK enforcement. Logical value families MUST NOT
replace native Delta types. A reusable physical endpoint-column binding requires
explicit correspondence. Optional adjacency, degree, typed and coordination
layouts require their own UMF coverage; the eight runtime carriers alone do not
cover them. Identify a manually authored conceptual map separately from a
UMF-generated diagram.

## Scope and Boundaries

The 0.3 DDL defines
the revised candidate surface. Preserve the
0.2 baseline and
0.1 baseline with their
original profiles; no in-place migration is implied. Publisher validation MUST
check degree direction and nonnegative counts rather than assume Delta CHECK
support. Retain Truss catalog IDs and source-local object/edge IDs without
renumbering. Exact UMF binding and accepted source catalogs require independently
qualified profiles; historical storage evidence cannot supply them.

## Physical policy and capacity requirements

The candidate default is unpartitioned identity-hash liquid clustering, an initial
64MiB file target and exact hash-plus-full-key predicates. targetFileSize is not a
maximum or promised file geometry. File-size and overlap-triggered maintenance
choices require measured ingest/read/write cost and complete preservation evidence;
blind range sweeps or per-batch cleanup promises are not admitted defaults.
Current physical heads MUST be reconciled independently of selected publication
pins before new writes. Autonomous maintenance must not silently repoint readers.

Canonical current, raw source, property journal, tombstone and derived roles are
independent preservation obligations. Raw custody cannot be replaced by parsed
current fields. Property-journal clustering must preserve source origin/version
meaning; an experimental source-delivery layout cannot silently replace the
selected position profile. Tombstones retain `entity_version` and latest-deletion fencing without expiry
(2026-12-12 owner decision, PRD Q10); deleted IDs stay banned from reuse in this
version (2026-12-12 owner decision, PRD Q3). Per the 2026-12-12 owner decision,
each feed records its earliest readable point and a bulk reload older than what
the feed still holds refuses (`RECOVERY_REQUIRED`) unless a new epoch is
declared. As implementation choices, this layout stores per-feed `earliest_after`
in `publication_manifest`'s `validation_report_json.feed_retention` and also
refuses same-epoch bulk reloads older than published feed progress. Late events,
snapshot visibility (PRD Q3), and actual retention periods (PRD Q10) remain open.

Capacity/performance accounting MUST include nodes, current edges, independent
raw/journal/tombstone roles, projections, staged inputs, logs, retained snapshots,
failed work and overlapping releases. Cached point reads, edge-only bytes or an
arithmetic extrapolation cannot qualify complete scale/capacity. Each claim MUST
name corpus, runtime, cache/concurrency/workload and measurement scope.

INSERT operations MUST name target columns or verify complete source/target
column-order correspondence. Schema-revision metadata MUST match the selected
source/profile before manifest advancement. Partial role commits are not a
publication and MUST preserve the prior descriptor for inspection/recovery.
Graph-tool runtime and protocol claims require separate execution evidence;
bounded graph releases do not qualify the full planning graph.

## Normative Surface

| Table | Logical key | Meaning and rules |
| --- | --- | --- |
| object_current | source_system, type_id, id | Canonical current object; isolated objects are valid |
| edge_current | source_system, rel_type_id, id | Canonical directed edge with independent identity and typed endpoints |
| property_journal | Source-profile origin: feed/epoch/delivery ID/event ordinal for native records; explicit legacy scalar profile separately | Property-level evidence, missing/null flags, revision and direct raw origin reference |
| source_record | source_feed, source_epoch, delivery_id | Complete exact transport envelope, cursor, kind and digest; preserves uninterpreted content |
| tombstone | source_system, entity_kind, type_id, id | Highest accepted deletion version; kept without expiry and deleted IDs stay banned from reuse in this version (2026-12-12 owner decision) |
| publication_manifest | publication_id | One immutable descriptor of all exact table versions and source progress |
| adjacency_forward / adjacency_reverse | source_system, rel_type_id, edge_id | Optional narrow endpoint access; independent edge identity retained |
| degree_summary | source_system, type_id, id, rel_type_id, direction | Optional independent-edge counts at the same structural boundary |
| publisher_fence | stream | Optional coordination state; publisher epoch/sequence distinct from producer origins |
| apply_receipt | apply_batch_id | Optional durable batch proof; uniqueness enforced by publisher |
| node_type_a | node_key | Example typed serving projection; not canonical |
| edge_ab | edge_key | Example typed edge projection preserving parallel edges |

IDs are signed 64-bit source-local integers in this initial Truss-compatible
profile. A source requiring another identity representation MUST use an explicit
profile/adapter; no hash or numeric narrowing is implicit. `logical_key_json`
retains the producer's exact logical primary-key tuple separately from Truss's
internal ID. The `(source_system,type_id,id)` tuple is physical source identity,
not an assertion that UMF logical identity is a generated surrogate.

All `*_json` fields are STRING containing validated exact JSON text. Property
maps use stable producer catalog property IDs as text keys. Missing member is
absent; JSON null is explicit null. `retained_json` holds unknown extension/data
content, with no silent rebinding. Exact parser and renderer are required:
JavaScript number decoding, decimal rounding and time-zone normalization are
not implicit. Native JSONB author lexical representation is retained as delivered;
this Contract does not promise recovery of a lexeme already normalized by Truss.

Edge source/target IDs resolve in the same source_system in this profile. A
cross-source relationship requires a profile revision carrying endpoint authority
explicitly. Endpoints MUST resolve by both id and type, never id alone. Catalog
relationship endpoint restrictions MUST be validated before publication. The
same endpoint pair MAY have distinct edge IDs; a producer's multiplicity rule
may reject that but MUST NOT collapse identities during projection.

`property_journal` preserves property-level source events; null property_id is
reserved for entity lifecycle events. `old_present/new_present` distinguish
absent values from explicit JSON null. Raw source event/time text MUST be retained
where interpretation is unsupported. Version scope and source transaction
boundaries are adapter inputs requiring proof; the scalar fixture entity_version
MUST NOT be inferred by taking a maximum across unrelated property versions.
Whole-entity fixture batches in CONTRACT-001 remain a synthetic profile. A Truss
property-feed adapter reconstructs accepted object/edge state at a completed
source boundary while retaining the original journal. Its native feed semantics
and missing ordering guarantees require explicit reporting before adoption.

### Graph key projection

For ASCII source-system s, numeric type t and numeric id i, node key is
`N` + decimal character count of s + `:` + s + `:` + decimal t + `:` + decimal i.
Edge key substitutes `E` and relationship type. The length prefix prevents
source-name delimiter collisions; integer components use canonical signed
base-10 without leading zeros. This encoding is injective in the selected
profile; it is not a truncated hash. src/dst are node keys of typed endpoints.
Non-ASCII source names require an explicit encoding revision, not locale coercion.

The `ashlar-graph-release/0.1` profile uses the separately named `ashlar-key/1`
encoding for Unicode sources. Its key is `ashlar-key/1:` followed by unpadded
base64url of UTF-8 compact JSON `[kind,source,type,id]`. Kind is `node` or `edge`;
source preserves Unicode scalar spelling without normalization; type and ID are
canonical signed-64 decimal strings. Decode must reproduce the exact canonical
encoding. This profile does not relabel earlier ASCII keys or infer storage IDs.

A complete release binds original manifest carriers and all consumed native
UUID/version pairs. It preserves isolated nodes, independent edge IDs, self-loops,
parallel edges and typed endpoints. Duplicate identity, missing endpoints,
unsupported native carriers or exceeded explicit row budgets refuse the entire
release. Budgets never authorize truncation. Exact canonical props/retained text
remains available alongside an explicit capability/loss inventory: preserving
text does not imply selected scalar interpretation or any engine compatibility.
Source semantic admission, reader authorization, retention and pin custody must
hold until complete result release. External materialization, activation, refresh
and rollback require their own engine-specific validation.

Serving tables keep exact props/retained text plus explicitly selected scalar
columns and boolean presence flags. Conversion failure MUST block projection or
produce a named residual; it MUST NOT convert unsupported values to null silently.
No generic decimal-to-DOUBLE conversion is allowed. Graph exports may use exact
text plus a separate evidenced analytic cast. Native typed columns remain bounded
by their declared precision/range. JSON strings are preservation carriers, not
proof that every graph consumer can interpret their contents.

### Exact commerce graph arithmetic projection

The opt-in `ashlar-commerce-exact-graph-arithmetic/0.1` profile MAY project
original quantity values to signed-64 integer columns and authored scale-2 money
values to signed-64 integer coefficients. These are finite native carriers:
quantity's logical mathematical Integer domain remains unbounded, and the money
coefficient is not the logical Decimal value. The adapter MUST retain the full
original value and presence carriers, exact money tokens (including negative
zero), authored scale, and an explicit coefficient-to-value mapping. It MUST NOT
use floating-point conversion or infer source validity from native capacity.

Public UMF source admission MUST precede this projection. The adapter MUST check
native representability separately for every consumed source value and every
intermediate subtraction, addition and multiplication over the complete
unfiltered candidate bags, using arbitrary-precision arithmetic. Bounds checks
MUST precede native execution and MUST NOT be hidden by filtering, cancellation,
ordering or limits. Native results MUST independently match exact original-source
oracles, including multiplicities. Overflow or any unsupported expression MUST
refuse the complete query before releasing results. The profile's finite carrier
capacity MUST NOT narrow the original schema or qualify an engine's general
support for unbounded integer or decimal arithmetic.

### Publication and lookup

Publication MUST write/validate each table, capture its Delta version, then append
one complete manifest row. Only one fenced publisher may commit a manifest for
a stream; competing publishers require a later coordination design. Readers
resolve one manifest and time-travel every table to its recorded literal version.
Unmanifested newer table writes MUST remain invisible to boundary reads.
Retention MUST protect every referenced version; expired versions return
RECOVERY_REQUIRED. No cross-table atomicity claim follows from independent MERGEs.

Independent physical write lanes may leave committed versions before manifest
validation. A validation refusal MUST retain the previous manifest and MUST NOT
advance source progress; unmanifested versions require explicit state inspection
before recovery, not blind mutation replay.

Native lookup filters object_current by source_system, type_id and id at the
manifest's fixed version. Clustering/data skipping is the candidate optimization;
uniqueness and referential integrity require publication checks. Ordinary NOT NULL
columns do not enforce semantic keys, type rules or multi-table integrity.

Graph tools that cannot pin Delta versions MUST read immutable export tables from
one completed publication, retaining its descriptor. A mutable table/view pointer
swap is not assumed atomic across graph sources. Export materialization, engine
refresh and retained snapshots are measured separately; copying 1B nodes for every
microbatch is not an acceptable default. Frequent native publications and less
frequent bounded graph releases are separate policies.

## Precedence and Compatibility

CONTRACT-001 governs accepted state; CONTRACT-002 governs read outcomes. This
Contract maps them physically while preserving source evidence. Catalog additions
must not force canonical per-type columns; derived projection columns may evolve
through a versioned projection with explicit rebuild and loss report.

Delta clustering feature/protocol compatibility MUST be verified with each reader.
Liquid and partitioned/Z-ordered layouts are separate candidates. Type/id columns
must have statistics; key columns are never high-cardinality partition directories.
No PostgreSQL index, FK or JSONB capability is presumed to exist on Delta.

The edge statistics candidate includes entity_version and apply_batch_id alongside
lookup_hash/source_system/rel_type_id/id without changing logical identity or
columns. Existing tables require explicit measured statistics backfill; older
publication snapshots retain their original statistics. Update-only eligibility
in MERGE ON requires separate insertion/source-fencing qualification.

The journal statistics candidate includes apply_batch_id alongside
feed/epoch/source-position/id without partitioning or changing logical columns.
Statistics backfill and pruning gains require measured evidence at actual pinned
versions; they do not establish freshness or scale guarantees.

## Error Semantics

| Condition | Outcome | Recovery |
| --- | --- | --- |
| Duplicate identity, bad endpoint or broken type restriction | Validation refusal | Correct source/projection before manifest |
| Exact cast fails or meaning is unsupported | Projection refusal/residual | Preserve exact input; select explicit mapping |
| Manifest table version expired | RECOVERY_REQUIRED | Rebuild consistent publication |
| Unknown Delta reader feature | Compatibility refusal | Compatible export profile |
| Native singleton returns several rows | Integrity failure | Do not choose an arbitrary row |
| External graph release exceeds target limits | Unsupported projection | Bound scope or select another engine |

## Examples

Truss source `pilot`, TypeA catalog id 1, object id 123 maps to node key
`N5:pilot:1:123`. AB relationship id 7, edge id 800 maps to `E5:pilot:7:800`.
Singleton lookup uses source_system='pilot', type_id=1, id=123 on Delta directly.
The same edge's src/dst carry the endpoint node keys; no graph import renumbers it.

## Experimental narrow serving variant

The normative candidate DDL still duplicates full bags in serving tables.
`native_stream_narrow.py` tests an alternative with only source/type/id,
entity version, and two promoted scalar properties in the serving fixture.
Exact property-ID maps and all retained content remain in canonical state;
property 103 is deliberately unpromoted. A consumer requesting complete content
MUST resolve canonical state using the same immutable publication table-version
vector, typed identity, and matching entity version. A scalar-only external
graph export MUST declare residual properties and retained content unavailable
in that export and provide an explicit canonical retrieval path where supported.
No automatic completeness claim follows from the scalar graph projection.

Narrow serving requires independent validation of missing/null/cast policy,
source reconstruction, edge mappings and publication recovery. Validate canonical
exact text, scalar promotion, journal old/new values and version parity; hydrate
each published version against independent complete source carriers before
adopting the variant in the normative DDL and ADR.

A scalar surface MAY use canonical VERSION AS OF directly instead of a physical
serving copy, with injective keys and explicit residuals. The manifest records
only actual table versions and MUST NOT invent a serving-table version. Complete
reads consume the same canonical version; parsing cost, connector support, policy
and query performance require separate qualification.

## Validation Requirements

Require native DDL creation, duplicate/endpoint/exact-value refusal controls,
interrupted-publication recovery, measured lookup pruning/latency with workload
scope, and separate engine mapping/protocol/identity/policy/progress evidence.
Tuning objectives do not gate the Unity Catalog Delta architecture.

- [x] Delta DDL executes in the recorded dbw-aidev-cus synthetic sandbox.
- [ ] Duplicate/endpoint/exact-value checks and interrupted publication proven.
- [ ] Record native lookup latency and pruning with workload/compute/cache scope; tuning objectives do not gate the UC Delta architecture.
- [ ] Each engine proves mapping, protocol, identity, policy and progress limits.

## Physical design refinement to carry into the next DDL revision

The logical current-state tables remain generic Truss-compatible carriers.
Canonical identity-oriented clustering uses an optional publisher-computed
`lookup_hash` with an explicitly versioned exact-tuple encoding and validation.
It cannot replace native key predicates or identity checks. Preserve the existing
DDL as the executed baseline until the revised profile is authored and verified;
experimental hash/publisher columns are not silently normative additions.

Add narrow adjacency keyed by source authority, relationship and independent
edge ID, retaining source/target type and ID. Indexing layouts for forward and
reverse traversal may differ; parallel endpoint pairs never collapse. Degree
summaries are derived from that same published structural state and declare what
counts they represent. A logical expansion cap is not a physical scan bound.

Publisher batch IDs, fencing epochs and durable receipts are coordination
metadata. They must not overwrite or manufacture producer source-feed positions
or event ordinals. The property journal remains source evidence, with exact
missing/null and old/new token semantics. Catalog-managed atomic transactions are
an optional implementation profile with explicit protocol/reader qualifications;
the immutable manifest remains the consumer boundary in either implementation.

Graph mapping adapters consume selected typed scalar projections with complete
native identity and explicit residual/cast declarations. Their physical copies
and refresh cadence are optional workload decisions, not an automatic copy of
all canonical bags for every microbatch. Preserve an exact canonical retrieval
path where the selected consumer supports it. UMF vocabulary/source binding requires an explicitly pinned supported profile.

### Revision 0.2 field and projection rules

`lookup_hash` is required derived metadata in both current tables. Compute it as
lower-case SHA-256 hex of UTF-8 compact JSON with named members in exact order:
`source_system,type_id,id` for objects; `source_system,rel_type_id,id` for edges.
The publisher validates this value; readers still filter the full native tuple.
The Python encoder uses ensure_ascii=False. Default DEL escaping or serializing
numeric IDs as JSON strings changes the bytes and MUST NOT be substituted.
The encoding must have adapter differential evidence before a non-SQL producer
uses it. Hash equality does not establish native identity.

### Proposed versioned native 64-bit lookup profile

The current `ashlar-delta/0.3` SHA-256 hex `lookup_hash STRING` layout above
remains unchanged. [TD-007](../technical-designs/TD-007-native-xxhash64-lookup-layout.md)
proposes a separate `ashlar-delta/0.4-xxhash64` layout with
`lookup_hash BIGINT NOT NULL` for `object_current` and `edge_current`. The
proposed value is Spark SQL `xxhash64` with its documented seed 42 over three
typed arguments in this exact order: `CAST(source_system AS STRING)`,
`CAST(type_id AS BIGINT)` or `CAST(rel_type_id AS BIGINT)`, then
`CAST(id AS BIGINT)`. Source and both numeric identity values are non-NULL;
negative signed 64-bit hash outputs are valid. The writer derives the value in
native SQL after type casts, and read predicates derive it with bound values
using the same function and casts. No JSON/text encoding or Python hash
implementation is an authority for this profile.

This hash only narrows physical candidates. Every reader, update, delete and
duplicate check MUST compare the full native source/type/ID tuple. It cannot
identify a node or edge, collapse parallel edges, establish uniqueness or
authorize an endpoint. Source, accepted-document, request, publication and
raw-record cryptographic digests retain their existing SHA-256 meanings.
The new profile requires separately UMF-authored DDL, table/protocol identity
and complete publication-vector pinning; old and new snapshots cannot be
silently mixed or reinterpreted. Native storage and pruning evidence is still
pending, so this subsection is a design proposal rather than a support claim.

For a fresh local-development publication, `0.3` remains the default and
`0.4-xxhash64` requires explicit selection. Its original six-role UMF source
and managed DDL MUST remain unchanged. Because that DDL declares a
`databricks-managed-delta/0.1` target, local Spark Delta 4 publication MUST
select a separately versioned UMF-owned realization of the complete authored
layout. The realization MUST bind the source/resource digest and explicitly
account for every clustering, partitioning and table-property choice; unknown
or unrepresented meaning MUST refuse. Ashlar MUST consume checked UMF output,
not reinterpret or edit managed SQL. Keep the exact ordered physical fields,
nullability and typed hash, mapping publication and attempt roles to matching
local coordination handles under a distinct local installation identity.
The managed 64 MiB `targetFileSize` is a performance hint (as above); an
unrealized local hint MUST be recorded and MUST NOT be claimed as equivalent
managed geometry. A selected local ZSTD setting MUST be bound across genesis,
continuation and reopen; nonempty published Parquet files MUST establish their
actual codec before source ACK. An empty genesis does not prove codec. A local
runtime that cannot execute or observe its selected realization and native
schema/protocol/layout MUST refuse before ACK.

Retain the carrier profile, managed source/resource digests, UMF local-realization
profile/digest, writer settings and six-role UUID/schema/protocol/layout
identities with the installation; continuation and resume MUST reopen them
and refuse a missing or crossed identity before effects. Before protected
source ACK, the destination backend MUST re-resolve
the exact four-role publication vector, reopen its pinned Delta snapshots,
compare complete row bags and expected schema/protocol, and recompute stored
64-bit hashes from full typed source/type/ID keys in native Spark SQL. A
durable publication and its source-retained receipt remain separate from
source commit. The local footer/ACK profile MUST refuse a selected snapshot
advertising `deletionVectors` before source ACK: physical footer rows must
equal the independently verified complete Delta logical rows. This local gate
does not limit the managed Unity Catalog profile or confer its production
authority, measured file pruning or scale support.

Nullable `apply_batch_id` in current/journal tables permits imported rows while
keeping coordination distinct from producer history. A selected apply protocol
must issue and validate unique batch IDs and retain durable receipts. The fence
and receipt DDL does not itself enforce race/replay protection or cross-table
atomicity. Catalog-managed transactions require a separate explicit participant
feature profile and compatibility qualification.

Adjacency logical identity is the canonical edge tuple; structural versions are
publisher projection revisions, not replacements for property event versions.
Property-only updates need not rewrite unchanged adjacency. Degree counts retain
parallel edges; self-loops count once per direction. Missing summary rows mean
zero only under declared complete relationship/direction coverage. Every derived
table that a request consumes must appear in its immutable publication vector.

Optional typed tables are examples, not an obligation to duplicate every type or
bag. Reader support and workload evidence decide projection materialization;
revised DDL execution does not establish any external graph-engine support.

### Property-feed qualification boundary

Before claiming a Truss feed adapter, require a versioned source profile specifying: (1) transaction-complete boundary and bootstrap snapshot/offset handshake; (2) origin uniqueness across feeds/epochs and exact replay/conflict rules; (3) the native version scope for each property and lifecycle event; (4) revision ordering and stable property identity; (5) current-state reconstruction or transaction-consistent full carriers, including row-home properties and retained data; (6) endpoint creation/deletion ordering; and (7) retention/checkpoint recovery guarantees. Do not fill these fields from whole-entity synthetic fixtures.

For the existing journal representation, absent means `present=false` and SQL NULL token; explicit JSON null means `present=true` and the exact text `null`. A present value requires a non-NULL JSON token. Invalid flag/token combinations must be refused before publication. Preserve producer tokens as delivered, including decimal/exponent and timezone text. Every accepted origin appears once in the pinned journal; retries with conflicting content at an existing origin are refused. Journal reconstruction requires the qualified source ordering profile and complete retained history. Truss as-of behavior cannot be advertised from mere storage parity. Every profile MUST define retention/checkpoint recovery before purge; no purge is implicitly authorized.

### Truss feed profile reconciliation

A source profile selecting Truss draft layout 0.2 MUST preserve `(xid,seq)`
ordering strictly below its safe watermark. seq or statement time alone is not
a checkpoint. ver is the record version after change; property rows of a change
share entity/version/xid. Draft semantics require actual transport qualification.

The source carries `change`, `revision`, `source` and `reservation` records. A change includes exact old/new JSONB text, revision and origin (including unknown host keys). Create/delete envelopes include props and retained values. Retain/rebind/transform semantics require separate application rules. Revision documents have exact bytes and content hashes; native source/null distinctions require an explicit transport encoding. The 0.2 Ashlar journal alone cannot preserve origin, all source record kinds or complete revision documents. Do not advertise a lossless Truss adapter from current fixture results.

The supplemental source_record carrier
MUST store every complete exact transport envelope and cursor, including unknown
fields/kinds, before interpretation. Encode xid/seq as canonical decimal strings;
never flatten their tuple into source_position or publication sequence. Rebuildable
journal/current projections require qualified source ordering/retention and a
versioned envelope encoding, digest definition and delivery-ID derivation.

A release progress entry for this source must expose the original tuple cursor plus safe watermark and source-profile version. Source acknowledgement follows durable publication and recovery state; lost acknowledgement can replay safely. Never advance the checkpoint into a partially consumed source transaction or silently discard provenance/reservation records. Unknown source operations may be preserved without interpretation, but publication of current state requiring their meaning must stop with an explicit unsupported-operation residual. This separates lossless retention from supported interpretation.

The draft feed requires retained history past every registered consumer position unless that consumer is explicitly removed; bootstrap from a consistent snapshot and cursor remains to be designed and tested. A source ahead of the safe watermark is reported as not yet publishable, separately from publishable backlog. Transport freshness is measured from source evidence; it cannot be inferred from fixture statement timing. Raw revision preservation remains separate from admitted UMF interpretation/bindings.

Ingestion MUST use bound parameters or a verified byte-preserving transport,
never interpolated unverified SQL literals. Exact received-time and apply-batch
metadata must survive replay; they are ingestion metadata, not source payload
identity. Read-only duplicate/conflict classification alone does not prove atomic
idempotent append or multi-writer uniqueness.

A Truss mapping MUST distinguish tuple cursors from scalar fixture positions,
use qualified injective delivery IDs, transaction-complete batching and durable
acknowledgement ordering. Journal rows alone lack all structural/current fields;
side records may lack journal-style cursors. Require direct journal/raw references,
a source-profile revision and transaction-consistent extraction.

### Proposed 0.3 cursor/reference extension

The versioned DDL incorporates source_record and adds source_cursor_json/source_delivery_id to object_current, edge_current, property_journal and tombstone. The reference resolves the exact raw row under the same source_feed/source_epoch namespace. Cursor JSON preserves native components as strings; cursor identity is the qualified profile's tuple, not JSON member ordering. Native-source publication requires non-null valid cursors and resolvable references. Include the source_record table's actual version in every publication consuming these references. Do not flatten a source cursor into scalar source_position.

Scalar source_position becomes nullable for native tuple profiles; it remains required under the explicit legacy whole-entity fixture profile. Native journal origins are keyed by feed/epoch/delivery ID plus stable event ordinal within that envelope. The producer profile declares the ordinal mapping and validates uniqueness. Current/tombstone references identify their last accepted causal record; reconstructing full current carriers still requires a consistent extraction boundary and complete structural data. These fields preserve provenance; they do not prove a reconstructing adapter.

This is an additive draft schema change plus relaxed scalar nullability, not an in-place migration. Existing 0.2 publications retain their original profile/version vectors. Native DDL, semantic references and producer/publisher behavior require separate execution evidence. Exact cursor format and producer encoding remain source-profile qualifications.

A complete-feed worker profile MUST establish complete manifests, trusted
registration/generation and verifier-observed committed application. Carrier,
fence and receipt storage do not manufacture those authorities.

Native singleton builders MUST validate identity text in the signed-int64
profile before casting and bind values through parameters. Complete native tuple
predicates and the published literal version remain required alongside hashes.

Forward/reverse adjacency reads MUST use bounded parameterized keysets at
published structural versions, retaining parallel-edge identity and self-loops.
Continuation order is `(rel_type_id,edge_id)` under fixed source/type/id,
direction and publication. The caller service must establish cursor-context custody.

### Publication recovery requirements for the 0.3 layout

These are proposed protocol requirements; the executed 0.3 DDL remains unchanged.
A publication profile MUST identify its writer authority and the mechanism that
prevents stale owners from committing. A fence row read before a separate write
is insufficient. Until that mechanism has evidence, the implementation profile
is restricted to one externally serialized publisher with no automatic takeover.

A durable application receipt MUST bind the batch ID to exact staged content,
source profile and complete input boundary, previous publication, and validated
output table-version vector. The existing apply_receipt columns do not contain
that complete binding. A future schema revision or qualified supplemental record
is required; sequence and payload_digest alone MUST NOT imply publication success.
Digest encoding and canonical comparison are profile-versioned requirements.

| Durable state observed after interruption | Required recovery outcome |
| --- | --- |
| Raw capture only; no output receipt or manifest | Resume validation from the retained complete input; source progress remains at the prior publication |
| Some output commits; no complete output receipt | Keep the prior manifest visible; inspect actual commits and retained stage before repair; never assume a timeout means rollback |
| Complete validated output receipt; no manifest | Revalidate authority, predecessor and exact versions, then publish the same batch once; do not reapply its producer events |
| Manifest exists; acknowledgement absent | Verify manifest/receipt/input binding, return the same publication and retry acknowledgement only |
| Existing batch ID with different input, predecessor or output vector | Refuse conflict and retain evidence; no replacement manifest |
| Missing pinned version, expired input evidence or uncertain writer authority | Block recovery and source acknowledgement; require reconciliation |

Readers MUST resolve a single immutable manifest and consume only its recorded
versions. Internal latest-state writes are not a consumer publication. Every
publication ID MUST identify one immutable descriptor; duplicate descriptors
must be rejected or verified byte/semantic equivalent under the selected profile.
The ordinary manifest DDL provides no uniqueness enforcement. A source adapter
MUST acknowledge only its qualified complete boundary after durable publication
and required trusted downstream proof; an Ashlar receipt cannot manufacture the
Truss worker profile's host-observed authority.

Retention MUST protect every version referenced by an active publication or
registered reader and the raw input/receipt evidence needed for replay. Expiry MUST follow the qualified finite-retention policy in CONTRACT-004;
no implicit safe purge horizon is admitted. Maintenance creates a new version and may be
published only after preservation validation; it does not silently update an
existing descriptor. These rules require interruption, lost-acknowledgement and
stale-owner tests before runtime support is claimed. Single-table or prepublication reference controls do not prove this recovery protocol.

### Projection invalidation and unchanged version reuse

A publication MUST validate derived rows against its canonical structural state.
A property-only canonical change MAY reuse previously published adjacency and
degree versions when endpoint, independent-edge identity and declared coverage
are unchanged. A structural_version is a projection revision; it MUST NOT be
compared to an unrelated canonical property entity_version as proof of freshness.
The validation report MUST identify which projections changed, which versions
were reused, and their direction/relationship coverage.

| Accepted change | Required invalidation |
| --- | --- |
| Property/retained content only | Canonical carrier and applicable typed property projections; structural projections may remain unchanged |
| Edge create/delete or endpoint/type change | Affected forward/reverse adjacency and degree counts within declared coverage; typed edge release when included |
| Node create/delete | Included typed node projection; incident-edge closure checked in final state; node deletion cannot leave surviving edges |
| Revision changes scalar mapping or type inclusion | Affected typed projection rebuilt or explicitly unavailable until validated; canonical/source meaning remains preserved |

Only the selected source profile can decide whether an operation is interpretable
and which native events it creates. This matrix does not define Truss retain,
rebind, transform or recreation semantics. Unknown structural effects MUST block
publication rather than justify reuse. Missing coverage MUST be reported as
unavailable; it MUST NOT silently become an empty adjacency or zero degree result.

### Read-plan locator validation

Before issuing a multi-table read, the executor MUST require a committed version
for every table that the selected plan consumes, including hydration and structural
validation dependencies. It MUST reject malformed versions and identifiers, retain
one publication identity, and protect admitted versions from later caller mutation.
Unused optional projections need not exist, but their absence cannot become zero
results for a plan that requires them. The plan inventory is an executor input;
complete inventory selection and publication authority require separate validation.

A read-plan locator MUST be a defensive immutable copy. Its decoder must refuse
duplicate descriptor members and independently establish descriptor custody,
semantic projection validity and policy. A builder or decoded-locator helper
alone supplies none of those authorities.

### Proposed durable receipt surface

The separate publication-receipt candidate DDL
proposes ashlar-publication-receipt/0.1. It does not revise the executed 0.3 table
set. Its logical key is `(stream,apply_batch_id,phase)` with phase `intent` or
`complete`; the publisher MUST enforce uniqueness and phase semantics. Records
are immutable. Record both phases as append-only evidence, rather than replacing
an incomplete record and losing the recovery intent.

The exact UTF-8 receipt_json is the binding envelope; receipt_digest is its
lower-case SHA-256. It MUST contain the fields below. profile_version, stream,
apply_batch_id and phase MUST agree with their table columns. recorded_at is
operational metadata outside replay identity. Native source IDs, cursor components
and worker generations retain qualified text representations within their original
boundary/authority envelopes. Do not narrow them to the old BIGINT fence column.

| Envelope field | Intent | Complete | Validation |
| --- | --- | --- | --- |
| profile_version, stream, apply_batch_id, phase | Required | Required | Exact supported profile and table-column agreement |
| predecessor_publication_id | Required, nullable only for explicit bootstrap | Same as intent | Predecessor descriptor must exist unless a separately qualified bootstrap boundary authorizes its absence |
| authority_context | Required | Required | Complete selected authority context, including generation/registration where applicable; stored context is not trusted proof |
| source_boundaries | Required | Same exact boundaries as intent | Versioned complete boundary records for every input feed/epoch; a highest tuple alone is insufficient |
| input_table_versions | Required | Same as intent | Qualified retained stage/raw table names and actual committed versions, with complete input membership and byte-digest definition |
| input_digest | Required | Same as intent | Digest of the qualified retained input representation; profile must define membership, ordering and encoding before use |
| output_table_versions | Absent | Required | Every consumed canonical/history/raw/derived table at actual validated versions, including reused unchanged versions |
| validation_report | Absent | Required | Checks and declared projection coverage, exact input/output binding, source-profile and validator version; no unsupported capability promoted |

A complete record MUST bind to the existing intent and its original input,
predecessor and authority context. The recovery protocol MUST independently verify
whether the authority remains valid; it cannot reuse an expired registration just
because the bytes match. Receipt uniqueness, stale-writer refusal and atomic
manifest installation remain protocol obligations outside this ordinary DDL.

An identical key retry MUST preserve the original record after comparing exact
receipt bytes and their digest. A byte-different envelope at the same key is
RECEIPT_CONFLICT even if its JSON objects appear semantically equivalent; retain
producer input and stop publication. This profile deliberately makes byte encoding
part of replay identity. A caller needing reordered equivalent JSON must reuse
original retained bytes or select a different explicitly qualified profile.

Recovery from intent alone inspects actual output commits and repairs missing
work without guessing a vector. Recovery from a complete receipt revalidates its
input/output binding and installs one immutable manifest. A manifest reference
must identify the complete receipt by stream, batch, digest and actual receipt
version in its validation report; a mutable latest lookup cannot establish custody.
Lost acknowledgement returns the same manifest and never appends new source
history. The source's trusted downstream-application proof remains independently
required where its worker profile demands it.

### Explicit private local operation capacity

Private local Delta transport MUST retain the 4MiB serialized UTF8 operation
intent default. An explicitly selected `ashlar-private-local-operation-capacity/0.1`
profile MAY permit exactly 8MiB for a bounded original fixture whose retained
complete operation genuinely requires it. The closed profile has only `profile`
and integer `max_intent_bytes` equal to 8388608; unknown versions, limits, fields,
Boolean numeric flags and implicit selection MUST refuse before effects.

The nondefault capacity MUST bind the original installation registry,
reservation, journal and every operation intent/digest. Reopening an installation
under missing or changed capacity MUST refuse; it MUST NOT rescue a lost original
journal, authorize replacement mutations or alter unknown-outcome recovery.
Default original registry and operation bytes/identities MUST remain unchanged.
Complete UTF8 operation size MUST be preflighted before journal intent submission
and native effects; exceeding the selected finite capacity MUST refuse without
truncation. The separate core publication phase payload ceiling remains 4MiB.
An outer transport framing allowance MUST NOT enlarge logical source domains,
change original values, substitute incomplete source/effect inventories, claim
remote fencing or turn a provisional applied state into a publication or ACK.

Acceptance coverage MUST exercise exact default/nondefault boundaries, malformed
profile refusal, unchanged default bytes, mismatched reopen without new effects,
complete original payload retention and default refusal before journal/native
mutation. A consumer claiming a completed publication MUST retain closure and
original manifest/ACK evidence separately from interrupted native effects.

### Private local export custody

A private local host MAY export an immutable graph release using a separately
named `ashlar-private-local-graph-custody/0.1` receipt when its original manifest
has no retention-target inventory. A present malformed or mismatched retention
inventory MUST refuse; this profile MUST NOT rescue it. It MUST preserve the original manifest and
release bytes without adding inferred retention metadata. The receipt MUST bind
both exact byte digests, the complete original native table UUID/version vector,
the graph roles, source-admission custody and the exact published source ACK.
The trusted host MUST hold its admitted writer, source and read-pin interval
through resolution, complete independent source-to-carrier comparison, export,
and closing native-vector and source/ACK checks. A failed closing check MUST
withhold both the release and its custody receipt.

An export-only command MUST accept an existing compatible publication and explicit
ordinary source/ACK connection selections without requiring a new publisher
installation handoff. Configuration selects access; the actual retained publication,
native data and current source/ACK owners MUST still independently admit the read.
An export MUST NOT synthesize installation records or authority from those selections.

An offline engine consumer MUST explicitly select this profile and receive
separately trusted release and receipt digests. It MUST reject unknown profiles,
missing or duplicate fields, altered manifest text, incomplete or changed vectors,
and mismatched role, source or ACK bindings. The existing retention-report profile
MUST remain strict; absence of retention metadata MUST NOT trigger fallback.
Digest equality establishes custody only under the independently admitted host
trust boundary; an untrusted caller cannot authorize a release by hashing it.

This profile admits rematerialization of the retained immutable export. It MUST
NOT imply continued canonical snapshot availability, future retention, production
source authority, Unity Catalog access or engine activation. Each engine MUST
separately prove its mapping, exact values, queries and release lifecycle.

The named `ashlar-local-development-private-export-use/0.1` host profile MAY
admit an operator-selected retained release/receipt pair for rematerialization
or the named saved-artifact singleton read in CONTRACT-002.
It MUST require independently selected original digests, exact named private
receipt validation and current ordinary access to the two owned regular files,
renewing file bytes and access before use and at closing. Its source metadata
describes the original captured admission; it MUST NOT represent a live source
session. Its writer port holds a local export-use interval, not a canonical
writer lease. This profile grants no production source, storage credential,
Unity Catalog, Fabric deployment or loaded-graph authority; ordinary engine
storage access remains separately required. It MUST NOT serve as a GQL graph
policy or bypass the strict public retention-backed release profile.

### Configured local release reads

Configured immutable JSONL publications MAY export a selected committed ordinal
under the existing configured-local full-vector read owner. The export MUST bind
the original request, complete five-phase custody, retained consumer progress,
exact source/configuration/model/binding bytes and independent full source-prefix
carrier bags. Historical ordinals MUST use their original vector without latest
fallback. Both release and versioned configured-local custody files MUST remain
unwritten until read, source, native, runtime and installation closing succeeds.
Saved-file custody permits explicit private artifact use only; it MUST NOT claim
protected ACK, current native availability, scalar promotion or engine authority.

### Original finite supply-chain release reads

`read_original_supply_chain_graph_release(opened)` MUST accept only the nominal
`OpenedSupplyChainCommonRead` from CONTRACT-002. It MUST derive its policy and
complete original pin vector internally and read through `read_graph_release`
under actual current source, installation and native custody. Caller policies,
validators, contexts or digests MUST NOT replace these owners.

Opening and independent closing MUST compare complete original twenty-node and
twenty-three-edge carrier bags, every nullable value and canonical text field,
independent edge identity, typed endpoint and multiplicity. Parallel edges,
self-loops and isolated nodes MUST preserve their original meaning. The original
full table UUID/version vector MUST remain bound across each separately acquired
nonnested query or release interval. Body failure or cancellation MUST still
attempt the original full-vector, source and native closing checks.

Compiler-backed one-hop and grouped-count evidence MUST retain the exact
original relationship mapping and actual native edge-identity witness alongside
its complete result bag. Endpoint keys or source-derived expected identities
MUST NOT replace native edge evidence. Retained producer provenance supplies no
current publication grant, and a graph release supplies no compiler or external
engine execution claim.

### Engine release protocol qualification

A release adapter MUST record the actual Delta protocol/features, reader/runtime
version, catalog/storage access route and publication binding. It MUST establish
that the selected reader consumes the exact release before promoting support. A
failed or unsupported feature negotiation blocks that engine's activation while
native canonical reads remain available. If a separate compatible materialization
is required, select and verify its protocol after creation, compare every field
and identity, and bind its own actual versions; no canonical downgrade is implied.
Feature removal, storage export and access provisioning are separate actions.

The [PuppyGraph Delta connection documentation](https://docs.puppygraph.com/connecting/connecting-to-delta-lake/)
requires access to both metastore and storage and describes Unity Catalog/Azure
credential vending configuration. The inspected page does not supply a complete
reader-feature support matrix for these releases; connector version/runtime tests
remain necessary. [Fabric Graph limitations](https://learn.microsoft.com/en-us/fabric/graph/limitations)
identify OneLake/Mirrored Database sources, scalar ingestion types and unsupported
nested map/struct types; this does not qualify these Azure Unity Catalog release
locations as Fabric input. Fabric requires the separately scoped OneLake release.
A Fabric model-definition generator MUST map every canonical release carrier
column without numerical coercion, using string properties for the exact textual
carriers. Nodes MUST use `graph_id` as their primary key; edges MUST retain their
independent `graph_id` and map `src` and `dst` to those node keys. The generator
MUST select distinct explicit OneLake Delta paths for one immutable release.
Generated definitions describe mappings; actual table materialization and loaded
graph correspondence remain part of the engine release protocol above.
GraphFrames qualification likewise requires the selected Spark Delta reader and
actual pinned DataFrames, beyond the syntax-checked adapter. Actual engine sessions must qualify the chosen access route and reader profile.

### Fabric private cooperative release activation

A private deployment MAY qualify publication-bound Fabric reads by controlling
all definition, storage, load, refresh and deletion operations for its selected
GraphModel items. Every participating writer and reader MUST use that same
owner. The operator MUST explicitly admit this cooperative scope and identify
its actual ordinary deployment access. An unmanaged portal, API or storage writer
is outside this qualification; unknown mutation ownership MUST refuse. A local
lock, pointer, release digest or successful readback alone supplies no authority.
This profile MUST NOT imply production access isolation or a native version lease.

Each release MUST use fresh release-specific OneLake paths and a fresh GraphModel
item ID. Active items MUST NOT be updated or refreshed in place. The owner MUST
retain the exact original publication, complete UUID/version vector, release and
mapping bytes, uploaded file identities/bytes, native item identity and original
creation/load handles. Before one creation submission it MUST durably retain the
complete intent. Unknown submission outcomes MUST recover that original handle
or refuse; they MUST NOT create a replacement item implicitly. Synchronous `201`
creation MUST instead retain the bounded original item-response bytes and exact
workspace/item identity, without inventing an asynchronous handle. Typed retained
creation correspondence MUST distinguish an unsubmitted intent, an unknown
submission, an original asynchronous operation and a synchronous item response.
Missing storage capabilities MUST refuse without implicit journal migration.
Complete retained mapping JSON MUST fit a separately bounded 65,536 UTF-8 bytes;
this MUST NOT enlarge unrelated text or publication-vector capacities.

The initial load MUST reach terminal success for that same item before query
admission. Complete independent node/edge identity, value and multiplicity bags
MUST match the admitted release before activation. No query may warm an inactive
item before its initial load succeeds. Different releases MUST never reuse an
item ID or mutable source alias. Cached results remain confined to that one
immutable item and release; cache expiry or elapsed waiting MUST NOT substitute
for release admission or establish freshness.

Where the selected API supports definition readback, the owner MUST read the
actual item definition and compare every mapping part and source location with
its retained intent. A definition response is not a loaded-generation token.
If readback is unsupported, a separately explicit creator-owned assumption MAY
bind the original creation payload, returned item ID, sole initial load and
complete loaded bags under uninterrupted cooperative mutation ownership. The
selection and every receipt MUST expose that assumption; unsupported readback
MUST NOT silently select it. Neither mode may claim native content addressing.

The owner MUST use actual private deployment leases for candidate mutation,
activation, query acquisition and retirement. An acquired active-item lease MUST
exclude every participating mutation of that item and its source locations.
Candidate work MUST remain separate from the active item. Activation MUST atomically and durably compare and
replace the expected predecessor pointer only after candidate admission; its
local revision is not a Fabric generation. The pointer MUST bind the exact item,
release, mapping and original publication vector. Crash recovery MUST inspect the
original intent, native operation and active pointer; cloud listings or latest
source heads MUST NOT reconstruct activation custody.

The existing loaded-policy `hold` and `admit` ports MUST acquire one exact active
binding and retain its mutation exclusion through complete result release.
Independent source/ACK, native publication and HTTP owners MUST still admit and
close under their existing contracts. Reopening a copied release MUST NOT grant
continued source authority. R1 may remain readable after R2 preparation, or
explicitly refuse when its actual source, ACK, retention or native owner can no
longer admit it; it MUST NOT silently switch to R2. Outer failures and cancellation
MUST attempt substantive closing and withhold success. Retirement or deletion
MUST wait for all acquired readers to release and require its own authorization.

A small functional witness MUST interrupt inactive R2 after only its node input
is staged and prove no mixed activation; query R1 with its actual owners or record
its explicit refusal; recover the same R2 intent through complete admission and
atomic activation; and verify exact R1/R2 identities and changed values. A reader
racing activation MUST acquire one whole release or refuse. Missing intent,
changed definition/location, unexpected load/refresh, failed closure and stale
activation predecessor MUST refuse without promoting partial output.

### Held original-commerce deployment preparation

`open_commerce_fabric_deployment` MUST retain the actual original-commerce graph
source/ACK/native interval and one genuine journal mutation lifetime across every
projection, upload, creation and initial-load observation. Its exact configuration
MUST explicitly select the private cooperative sole-creator profile, original
local node/edge projections, separate fresh remote table paths and display name.
This selection declares a scoped assumption, not a production access grant.

The owner MUST independently compare both native version-zero projection UUIDs,
ordered schemas and complete occurrence bags against the actual held release.
It MUST capture and renew the exact original data/commit files and bind their
inventories, complete mapping, held release digest, original manifest digest,
publication ID and complete UUID/version vector to one durable candidate intent.
Recovery MUST re-admit those same originals; it MUST NOT select latest heads or
rewrite existing staged paths. Closing MUST independently attempt both native
projection checks and the source/ACK/native owners before releasing success.

The public interval MAY stage/read back bytes, submit creation once after full
staging readback, recover only its original operation, and retain the sole
observed initial-load handle before explicit status observation. Missing portal
initialization, changed handles, extra/ambiguous jobs or incomplete listings MUST
refuse without refresh fallback. Each HTTP acquisition MUST close before its
step result is returned; the complete enclosing workflow report MUST wait for
source and mutation closing. Portal opening itself MUST remain an actual owned
external operation; a callback or Boolean MUST NOT supply native success.

Preparation and a terminal load observation MUST NOT activate a release or mint
`loaded_graph_policy`. Actual supported definition readback, complete independent
native graph bags and the continued private mutation/source owners remain
mandatory before activation and throughout publication-bound query admission.

### Original-commerce native admission and query policy

`admit_commerce_fabric_deployment` MUST enter the nominal live
`HeldCommerceFabricAdmission` interval of the actual deployment. It MUST observe
the original created item, sole retained initial job in terminal `Completed`
state without failure, and supported public definition readback before sending
any GQL proof query. This profile MUST refuse unsupported definition readback;
it MUST NOT implicitly select the separate creator-owned fallback. Definition
parts and every mapping/source location MUST match without dropping unknown
part content. Definition LROs MUST remain bound to their original returned IDs,
finite polling/delays and actual response bytes.

The owner MUST execute the qualified complete node-carrier, edge-carrier and
actual relationship-endpoint projections through the existing strict GQL
protocol. Independent expected identities, exact STRING/null values and full
occurrence multiplicities MUST come from the actual held original release,
never compiled/native query output. Native creation/job/definition checks MUST
close independently after the bags. Only then MAY one durable transaction
retain bounded raw admission evidence and compare-and-replace the expected local
predecessor. Receipt, exact candidate/item/publication-vector binding and CAS
MUST commit together; stale predecessors MUST leave no partial admission. Missing
storage capability MUST refuse without migration. Evidence MUST retain the
original release bytes, source vector correspondence, original creation/load,
definition and complete GQL responses within an eight-MiB total receipt bound.

`CommerceFabricLoadedGraphPolicy` MUST require a nominal fresh original source
interval supplied by `execute_commerce_fabric_gql`; it MUST NOT reacquire a nested
source interval or admit use with only retained receipts. Its `hold` MUST retain
one real journal reader lease throughout native proof, user query decoding and
closing, excluding all cooperative mutations. It MUST compare the complete fresh
source release with the original active release, re-observe current native
creation/job/definition and complete bags at opening and closing, and refuse
changed values, multiplicity, refresh or predecessor correspondence. Its `admit`
MUST require that same live source/reader/HTTP interval and original query text.
The HTTP owner MUST expose only its public selected configuration, never private
credentials. Outer HTTP, source/ACK/native and reader closing MUST precede final
workflow-report release.

This bounded original-commerce profile MUST NOT qualify modified Truss R1/R2
sources, production access isolation, a Fabric generation lease or billion-node
proof performance. Other actual source profiles require their own genuine held
source/release owner; archived R1/R2 exports MUST NOT substitute for one.

### OneLake fresh release-byte upload

`OneLakeUploadConfig` MUST select the workspace/account through the ordinary
finite `FabricDeploymentHttpConfig` value selection, an exact lakehouse UUID and
bounded file/table bytes. This reuses passive settings, never a Fabric API token.
The owning acquisition MUST obtain a separately scoped Storage token through the
selected delegated account, check that account at acquisition and closing, erase
its token, and use verified HTTPS with no redirects or proxy fallback. Every
request MUST obey the selected request-byte capacity as well as the file/table
bounds; their minimum applies. This initial subset supports flat Parquet data and
one original `_delta_log/00000000000000000000.json`, not arbitrary Delta history.

`open_onelake_release_upload` MUST require a genuine live `FabricMutation` for the
original candidate. Each table's exact GUID-form OneLake location and inventory
SHA256 MUST match that candidate's retained source selection. The inventory hash
is SHA256 of canonical compact JSON, with sorted rows containing relative path,
byte count and SHA256 for every selected immutable byte payload. These bytes and
a journal match supply no source, publication or native Delta authority; the
caller MUST retain and close those actual independent owners.

Upload MUST occur only before creation submission, reserve one attempt before
its first remote effect, create fresh directories/files using `If-None-Match: *`,
append once at offset zero, flush at the exact length and compare full readback.
Every data file MUST complete readback before the original Delta commit is
uploaded. Failure or cancellation MUST preserve partial output, renew and close
all owned lifetimes, and MUST NOT overwrite, delete, retry or recreate it.
Explicit recovery readback MAY observe existing bytes without writing. Complete
credential-checked native responses, including refused HTTP statuses, MUST remain
bounded and available as correspondence. ETags, byte receipts and local leases
MUST NOT assert native immutability or loaded-graph admission. The separately
named loopback acquisition is a local transport test only.

See [OneLake DFS access](https://learn.microsoft.com/en-us/fabric/onelake/onelake-access-api),
[fresh path creation](https://learn.microsoft.com/en-us/rest/api/storageservices/datalakestoragegen2/path/create)
and [append/flush](https://learn.microsoft.com/en-us/rest/api/storageservices/datalakestoragegen2/path/update).

### Fabric ordinary deployment HTTP profile

`FabricDeploymentHttpConfig` MUST select one workspace and the same explicit
ordinary delegated account, executable/configuration directory and finite
capacities as the ordinary query profile. `open_fabric_deployment_http` MUST own
acquisition and closing account checks, private token handling, normal HTTPS
verification and redirect refusal. It MUST expose only explicit GraphModel
creation, canonical original-operation state/result reads, exact-item job
list/read calls, and public definition readback with explicit operation results. Each acquisition MUST allow at most one creation submission,
including an uncertain outcome; it MUST NOT poll, retry, refresh or replace items
implicitly. A separately named IPv4-loopback test acquisition establishes no
cloud or deployment qualification.

Creation MUST preserve distinct native outcomes: a synchronous `201` GraphModel
response supplies an item identity without an invented operation ID; an empty
`202` supplies the original operation ID, location and retry delay for durable
retention before polling. Returned locations MUST NOT redirect credentials;
operation requests MUST use the canonical Fabric API origin. Responses MUST
retain bounded original bytes and selected operation headers, refuse duplicate
JSON/operation headers and credential echoes, and bind returned items/jobs to the
selected workspace/item. Continuations MUST remain explicit and bounded.

This transport MUST NOT admit journal activation, original source/ACK custody,
loaded graphs or production mutation exclusion. REST creation alone MUST NOT
establish initial ingestion: the documented first portal-editor initialization
and the actual original load require independent ownership and observation.
Missing or ambiguous original jobs MUST refuse rather than trigger another load.
See [creation](https://learn.microsoft.com/en-us/rest/api/fabric/graphmodel/items/create-graph-model),
[job observation](https://learn.microsoft.com/en-us/rest/api/fabric/core/job-scheduler/get-item-job-instance)
and [initialization behavior](https://learn.microsoft.com/en-us/fabric/graph/manage-data).

### Fabric ordinary delegated-authentication profile

A separately named ordinary-authentication HTTP profile MAY use the operator's
already authenticated Azure CLI without admitting a complete SDK/runtime file
inventory. Its immutable configuration MUST explicitly select the executable,
operator-owned CLI configuration directory without group/other write access,
subscription, tenant, delegated account,
workspace and graph model, with finite authentication, request, response and
total-use limits. Tokens MUST remain private. Acquisition and closing MUST check
the selected account; child processes MUST be bounded, terminated and reaped.
HTTPS MUST use normal certificate verification, refuse redirects, and restrict
requests to the selected Fabric query endpoint and its bounded continuation.

This profile establishes ordinary authenticated transport only. It MUST NOT
claim runtime-file custody, original source availability, publication identity,
loaded graph correspondence or absence of intermediate refresh. Publication-bound
GQL execution MUST still hold and renew its actual release policy independently;
the transport MUST NOT supply a no-op policy or infer a grant from a release hash.
Credential-cache storage protections remain the selected Azure CLI provider's
responsibility; this profile does not inventory or qualify cache-file permissions.
The inventory-qualified profile below remains separately selectable.

### Fabric authenticated HTTP owner

The first `FabricHttpConfig` profile MUST select subscription-bound delegated
user access through an already authenticated Azure CLI. This subset does not
assert that Fabric requires an Azure subscription. Tenant-only, service-principal
and managed-identity profiles require separate qualification.

The exact immutable configuration MUST select canonical workspace, graph model,
account/subscription and tenant UUIDs; exact account user name and literal `user`
type; canonical absolute CLI executable and existing private CLI configuration
directory; and an independently admitted complete CLI/runtime profile. That
profile MUST bind the actual supported version, executable and interpreter/package
closure, configuration identity, startup environment and TLS trust selection.
An executable path, declared version or digest alone MUST NOT establish runtime
custody.
The selected genuine operator-admitted credential-tool installation MUST have
separately trusted provenance; a caller executable and self-authored content
manifest cannot confer that identity. Supported platform assumptions MUST name
OS/process loader, system frameworks/libraries and host isolation. The Python
HTTP client and its TLS implementation/trust closure MUST be independently
selected and qualified; CLI custody does not qualify that different runtime.
Opening/closing equality does not exclude transient mutation and reversion.
Any stronger immutable-deployment/exclusion claim MUST identify actual enforcement;
otherwise that limitation remains explicit without weakening current publication,
source/ACK or no-mixed-refresh obligations. The qualified CLI version/runtime subset remains unspecified until
actual evidence establishes it; no version support may be inferred from this
contract.

Configuration MUST explicitly select exact integer limits: request bytes
(1–65,536), response bytes
(1 byte through 16 MiB), cumulative bytes (1 byte through 64 MiB), requests (1–128), whole HTTP-owner
elapsed seconds (1–60), credential capture bytes across both streams (1 byte through 1 MiB)
and credential subprocess seconds (1–30). The elapsed deadline starts before
credential acquisition and includes all subprocesses, reads and polling delays.
Every operation MUST also respect the remaining cumulative capacity and deadline.
No ambient proxy, credential, profile, endpoint or capacity fallback is permitted.

The exact fields are `workspace_id`, `graph_model_id`, `account_id` and
`tenant_id` (canonical UUID strings); `account_user` (nonempty string, at most
256 UTF-8 bytes, with no control characters);
`account_user_type` (literal `user`); `azure_cli` and `azure_config_dir`
(canonical absolute `Path` values); `azure_cli_version` (explicit supported
version string, at most 64 ASCII bytes, canonical for the selected supported
version profile); and `maximum_request_bytes`, `maximum_response_bytes`, `maximum_total_bytes`,
`maximum_requests`, `deadline_seconds`, `maximum_auth_output_bytes` and
`auth_timeout_seconds` (exact integers in the limits above, excluding Boolean).
The selected admitted runtime profile MUST correspond to these fields; a
configured version string alone MUST NOT qualify a supported runtime.

Configuration MUST additionally require exact nominal `cli_runtime` and
`http_runtime` selections. `FabricCliRuntimeSelection` MUST contain `profile`,
`maximum_files`, `maximum_bytes`, `closure_deadline_seconds`,
`temporary_directory` and `extensions_directory`. The latter two MUST be
canonical existing private directories; the extension directory MUST be empty.
`FabricHttpRuntimeSelection` MUST contain `profile`, `maximum_files`,
`maximum_bytes`, `closure_deadline_seconds` and `ca_bundle`. The CA bundle MUST
be a canonical explicit path matching the independently selected trust bytes.
Both selections MUST require exact integer bounds of 1–50,000 files, 1 byte
through 2 GiB and 1–60 elapsed seconds, excluding Boolean values. Closure work
MUST also fit the remaining whole-owner deadline.

The initial named installation selections are
`homebrew-azure-cli-2.90.0-python-3.14.8` and
`stdlib-python-3.14.8-fabric-http`. Each MUST derive its reviewed installation,
provenance, interpreter, package or standard-library, native dependency and trust
inventory internally. Caller-selected roots or content manifests MUST NOT grant
credential-tool identity. These names select separately qualified implementation
subsets; they do not establish global architecture defaults or support evidence.
Undeclared files, changed links or bytes, exceeded closure bounds and unavailable
selected dependencies MUST refuse admission before credential execution.

Complete file hashing MAY use four owned standard-library worker processes.
The parent MUST retain namespace, link, provenance and native-dependency checks;
worker hash results MUST NOT grant runtime admission. This limited pre-admission
bootstrap assumes an operator-admitted Ashlar scanner resource, the named
standard-library interpreter and its operating-system loader. Original scanner
bytes and selected interpreter and native startup fingerprints MUST be checked
before execution and independently renewed with the complete closure. Workers
MUST share the original absolute deadline and file and byte limits. Private IPC
MUST additionally refuse frames exceeding 64 KiB or aggregate output exceeding
16 MiB. Every outcome MUST close pipes, terminate owned process groups and reap
retained leaders before releasing results, preserving any primary failure.

HTTP requests MUST use an owned worker with a private credential pipe; credentials
MUST NOT enter arguments, environment or logs. A parent elapsed deadline and
bounded output capture MUST govern the complete worker operation, including DNS
and response reads. Every outcome MUST terminate and reap the owned process group
with its retained leader. Socket timeouts alone MUST NOT establish that bound.

`open_fabric_http(config)` MUST yield one nominal `FabricAuthenticatedHttp` with
its own context and finite lifetime. It MUST acquire credentials only through
the selected actual runtime and explicit configuration directory. The owner MUST
run `az account show --subscription <account> --output json --only-show-errors`
before and after token acquisition, requiring the selected `id`, `tenantId`,
`user.name`, `user.type`, enabled account state and public Azure cloud. It MUST
acquire the resource token through `az account get-access-token --subscription
<account> --resource https://api.fabric.microsoft.com --output json
--only-show-errors`, requiring matching subscription/tenant, `Bearer` token type,
header-safe bounded token bytes and sufficient canonical POSIX `expires_on`.
Full selected CLI/runtime content, inventory, link and configuration correspondence
MUST bracket actual credential-tool execution, including the opening account,
token and account commands and an independent closing account check. A stat-only
check MUST NOT replace original content correspondence. Token acquisition may
use the selected tool's ordinary credential-provider/cache behavior; Ashlar MUST
NOT introduce an implicit login, account switch, token refresh or grant.

Token-held HTTP use MUST renew the exact nominal owner's lifetime, original
immutable configuration/context/account/token identities, token expiry, remaining
deadline/capacities, selected HTTP method/route/body and client TLS trust. It does
not invoke CLI code. CLI package hashes or cached `account show` metadata MUST NOT
be represented as remote authorization/revocation checks. Actual Fabric success
or denial applies to that operation only; earlier permission MUST NOT be cached
as authority for a later request. Independent closing MUST attempt the original
local CLI/runtime/configuration/account checks and withhold combined qualification
on drift. Closing does not roll back submitted requests.

These checks establish actual tool-reported selection correspondence under the
admitted credential runtime. They MUST NOT be described as cryptographic token
identity verification. Decoded JWT fields MUST NOT grant authority. Credentials
remain private in memory and MUST NOT enter representations, retained credential
command output or exported observations/reports. A caller token, authentication callback or
caller-provided context MUST NOT substitute for this owner. Clearing references
at release MUST NOT be claimed as secure memory erasure.

`post(url, body, context, timeout_seconds)` MUST admit only the owner's context
and POST `https://api.fabric.microsoft.com/v1/workspaces/<workspace_id>/graphModels/<graph_model_id>/executeQuery?beta=true`.
Before any HTTP submission it MUST require exact original `bytes` for `body`
within `maximum_request_bytes`; it MUST NOT rewrite or normalize those bytes.
It MUST return exactly `(status: int, raw: bytes)` after bounded capture. An opaque
continuation token may be encoded exactly once into the sole additional
`continuationToken` query parameter; the original request body remains unchanged.
`get_definition()` MUST POST
`https://api.fabric.microsoft.com/v1/workspaces/<workspace_id>/graphModels/<graph_model_id>/getDefinition`
without a caller URL, operation identifier or format override, returning complete
bounded original definition response `bytes` only after successful completion. The owner MUST reject redirects, foreign origins,
userinfo, unexpected ports, fragments and unselected routes before forwarding
credentials. It MUST close success/error responses and owned process handles on
all outcomes. Bounded raw HTTP capture MUST remain in private owner custody,
including errors that may echo credentials. `observations()` MUST provide only
detached bounded secret-safe diagnostics suitable for export, preserving status,
route, completeness and failure classification without credential material.
Before any raw result/definition bytes or observations cross their public return
boundary, the owner MUST refuse and withhold them if they expose its credential
material. It MUST NOT silently rewrite an exact query result to remove secrets.
Raw failures requiring secret retention MUST NOT be exported. Overflow
observations MUST be marked incomplete prefixes rather than complete bodies.

A definition `202` MUST bind its actual matching canonical operation identifier
and `Location` to `/v1/operations/<id>`. Only derived GET state and
`/v1/operations/<id>/result` routes may follow. A result location MUST match that
same operation; conflicting location/header identities MUST refuse. Polling
MUST count every response and request against the original capacities, honor
only bounded integer `Retry-After` delays that fit the remaining deadline, and
refuse failed, cancelled, unknown or incomplete outcomes. HTTP redirects are
never operation polling. No automatic semantic retry or refresh is permitted.

A separately typed loopback test profile MAY use a literal loopback address,
owned ephemeral server and inert credentials to qualify actual socket bounds,
redirect refusal, method/body correspondence, polling and cleanup. Production
MUST refuse that profile; an arbitrary base URL MUST NOT be configurable in the
live profile. Loopback controls do not qualify live TLS, Azure authentication or
Fabric deployment. The HTTP owner creates no source/publication, deployment,
refresh, export, engine activation or capacity authority. Actual loaded graph
correspondence, required positive engine queries and no-mixed-publication proof
remain independently required; before/after equality alone is insufficient to
exclude intermediate refresh and reversion.

An installed GraphFrames workflow MUST explicitly select either a live publication
read or the private immutable export profile above; neither mode may fall back to
the other. The live mode MUST hold the complete original publication vector,
source and effective policy through engine execution and closing checks. The
offline mode MUST independently admit the original release and custody receipt,
including every source and protected-ACK binding required by its selected
profile, under the trusted host's current use policy. It MUST NOT claim continued
canonical snapshot availability. Original source semantics and host policy MUST
be renewed before results are released in either mode.

Incompatible Spark runtimes MUST run in separate processes. A compatible derived
materialization MUST preserve and independently compare every original graph
carrier, identity and endpoint, record its own native UUID/version and protocol,
and keep those identities distinct from the original publication vector. Complete
raw engine results MUST be retained before decoding or oracle comparison. Final
success requires engine shutdown, closing materialization checks and all owning
source, pin and policy contexts to close successfully; partial evidence cannot
authorize a result or replace those checks.

The installed original-commerce GraphFrames profile MUST preserve the declared
UMF0.8 model, exact original graph and transaction, development identity bindings,
and independently admitted current ordinary source and protected-ACK custody.
Its live mode MUST retain the complete original publication reader
interval through isolated engine execution and closing renewal. It MUST prove
all four unchanged authored commerce scenarios and seven common graph operations,
including complete node/edge carriers, relationship occurrence bags, one/two-hop
walks, grouped counts, singleton and a nonvacuous filtered limit. Original scalar
lexical tokens, presence states and unused fields MUST survive independently of
selected finite native arithmetic; no general unbounded Integer promotion follows.
Raw arithmetic guards and results MUST be retained before comparison. An opened
reader carrier establishes correspondence only: current driver, source, pins and
ordinary protected-ACK admission remain mandatory on every use. Existing installed
archaeology/ecology and retained-export profiles MUST retain their boundaries.

The original publication vector MUST cover exactly its four declared data roles:
object_current, edge_current, tombstone and whole_source_history. The complete
installation registry, journal and reservations independently cover those four
roles plus attempts and manifest coordination tables. Coordination roles MUST NOT
be synthesized into the publication vector. Exact published UUIDs and versions
MUST come from the retained original manifest and immutable admitted registry;
a supplied vector or report MUST NOT grant source or installation authority.

Within one acquired original-commerce graph-release read interval, complete opening
native admission MAY establish an immutable raw carrier for reuse. Every use MUST
renew the actual original reader reservation, complete six-table UUID/location
and retained vector, exact whole native file bytes, original ordinary source
roles/privileges/schema/signature and batch bytes, and current protected ACK.
This closed owning composition MUST NOT replace the existing query source owner
or accept caller policies, skip flags or cross-interval authority caches. Full
independent native snapshot admission and complete raw original carrier bags MUST
run at opening and closing; all post-acquisition errors and cancellation MUST
still attempt substantive closing under active pins and the reader lease before
release. A retained result cannot extend that interval or grant source authority.

`hold_original_commerce_graph_release(opened)` MUST accept only the exact current
`OpenedCommerceReader` and yield a nominal `HeldOriginalCommerceGraphRelease`
inside its acquired provider interval. Its immutable `release` and `renew()`
MUST derive all original source, descriptor, registry, bounds, full vector and
expected bags from that reader. No caller policy, context, vector, expected rows,
validator or engine-runtime selection may replace those owning inputs. Renewal
outside the acquired interval MUST refuse. The neutral owner creates no engine,
export or deployment authority. GraphFrames installation/runtime admission stays
in its engine wrapper; Fabric HTTP and deployment custody require their own owners.

A source adapter claiming Truss layout 0.2 MUST preserve shared object/edge ID
allocation and unique relationship/source/target edge rules. Generic parallel-edge
fixtures qualify carrier capacity only; incompatible producer duplicates must be
refused, never collapsed.

A separately selected Truss layout 1.0 parallel topology MUST bind the actual
public catalog status and layout pin before creating graph records or edges.
Package availability alone MUST NOT establish native layout or source authority.
Two self-edges with identical endpoints MUST retain distinct original edge IDs;
an isolated record MUST remain present. Authored multiplicity bounds stay unchanged,
and forward and inverse related-key results MUST preserve equal key occurrences.
An older source layout MUST refuse this selection rather than collapse the edges.

Wire timestamp validation MUST compare independently encoded native instants,
including sub-millisecond and pre-epoch controls. Comparison against the same
encoder cannot prove preservation. UTC-microsecond encoding and compact token
checks require separate escaped/pretty-token qualification; historical normalized
payloads MUST NOT be silently relabeled exact.

### PuppyGraph runtime identity and activation requirements

A PuppyGraph adapter MUST retain independently queryable graph identity carriers
such as carrier_id/carrier_key and compare them with the release source. Carrier
parity MUST NOT replace graph endpoint/identity checks. JSON-number parsing or
floating-point identity conversion is forbidden. Aliases belong to serving
adapters, not canonical tables.

Cypher and Gremlin qualifications MUST identify their selected language and
compare complete native rows, graph identities and endpoints at both read
boundaries. Traversal occurrences MUST preserve parallel edges and edge reuse;
deduplication belongs only to an explicitly distinct result. Gremlin adapters MUST
retain original incoming GraphSON bytes before decoding, reject duplicate map
keys and unsupported scalar families, and bound submission, transport and cleanup.
Exact SDK count conversion MUST NOT authorize numeric identity conversion.

Private immutable-export carrier preparation MUST require the actual paired
release/custody owner and its held read interval, renewing original bytes and the
complete canonical inventory before and after preparation. It MUST remain an
explicit entrypoint separate from retention-report preparation. Neither path may
invent retention metadata, repair the original manifest or fall back to the other
profile when admission fails. Shared carrier writing MUST preserve full-row parity.
The local query commands that mount a carrier into the pinned PuppyGraph 1.13.0
image (`puppygraph/puppygraph@sha256:0e0b1796ddc69744864db8709a5a908efeaaeeb4a3b37abb949e287842f72310`)
MUST seal a storage-version-64 file. Host DuckDB 2.0.0 writes storage version
999, which that image's DuckDB 1.0.0 refuses, and `storage_compatibility_version`
does not rewrite the header. Those commands MUST export the host file as Parquet
and import it with `/home/ubuntu/duckdb` from that repository@digest reference,
into the original filename, before the receipt hash. The filename stem is the
catalog name and MUST NOT be `carrier`. A receipt for that rewrite records
storage version 64 and the same image reference. `prepare-puppy-release`,
commerce, and finite-pack writers stay on the host DuckDB 2.0.0 file. The
`prepare-puppy-release` file cannot be read by PuppyGraph 1.13.0.

A production adapter MUST qualify activation and rollback rather than infer
atomic switching from schema upload. Readers remain bound to one validated
release while its successor is built and checked. Retained releases and dual
engine overlap enter capacity accounting; expiry requires proof of no reader pins.

External UC runtime access requires separately authorized access configuration
and reader authentication. Native Databricks singleton reads remain independent
of external graph-runtime access.

### Adjacency ordering qualification boundary

Adjacency ordering is relationship-first `(rel_type_id,edge_id)`; clustering
and file pruning qualification MUST use that exact order. A reduced fixture
without structural_version cannot qualify complete adjacency coverage.

Derived adjacency qualification MUST verify the complete schema, explicit
structural revision, full-row parity, contractual page results and source/publication
authority. Low-entropy range writes, CTAS constraints or cached timings cannot
establish universal batching, automatic maintenance or reverse access support.

### Write and adjacency scheduling requirements

Adjacency continuation remains `(rel_type_id,edge_id)` within a fixed endpoint,
direction and publication. Physical clustering and writer ranges must be assessed
against this contractual ordering rather than an edge-ID-only proxy. Keep
canonical identity clustering independent of derived adjacency tuning. Optional
bucket/Z-order copies require full-field preservation and measured write/maintenance
cost; no layout promotion follows from sampled parity or reduced file count alone.
Explicit changed-key ranges, thresholds and isolation/scheduling policy require
qualified evidence. Same-identity physical write conflicts do not establish
source-generation authority or a production writer fence. Serialized current
writes and ordinary pinned reads must preserve exact vectors; scheduling changes
cannot silently change consistency or imply freshness/latency support.

## JSONL streaming adapter development profile

Proposed ashlar-jsonl-transactions/0.1 admits exact-byte raw source batches,
separately from event interpretation, current/history apply and publication.
The binary stream contains begin, zero or more event lines and commit, each
with exactly one LF-terminated UTF8 JSON object. Reject duplicate JSON members,
nonfinite numbers, incomplete lines and unknown/nested control. Unknown event
payload members are retained verbatim and are not executable graph semantics.

Begin is exactly kind=begin and nonempty opaque batch_id. Event requires
kind=event and a nonempty delivery_id unique within that transaction; arbitrary
additional payload is retained. Commit is exactly kind=commit, matching batch_id,
integer record_count and records_sha256. The digest is SHA256 over the ordered
event lines, each preceded by its exact uint64 big-endian byte length; original
LF bytes are included. Matching count/digest proves membership for this explicit
source profile, not producer authority, source retention or safe Truss watermark.
No per-event checkpoint is admitted. Empty transactions have the SHA256 empty
input digest and a zero count; they still require explicit begin/commit custody.

SourceBatch contains profile, feed, epoch, batch_id, cursor_before, cursor_after,
ordered SourceRecords, exact begin/commit bytes and records_sha256. Each record
contains delivery_id, exact line bytes/digest and its ending byte offset as
canonical nonnegative decimal text. Feed/epoch and positioned cursor are trusted
host inputs. Different files must not be assigned the same immutable feed/epoch
without original producer/replay correspondence. Resume requires positioning at
the previously published complete boundary and retaining the original source;
a claimed cursor alone is not custody proof. Never infer XID or graph version
from a byte offset.

The reader defaults to 1000 records and 1MiB total transaction bytes, including
control lines. It refuses before yielding an over-limit/partial batch. Hosts
bound line reads before allocation; the supplied stdin CLI reads at most 1MiB+1
bytes at a time. Prior completed batches may be yielded before a later malformed
transaction; that later failure never admits progress into its partial contents.
Exact replay has the same namespace/batch/delivery/cursor/raw/digest values. The
durable consumer must reject same-key changed bytes and preserve original raw
custody, not merely parsed payloads.

No acknowledgement API is supplied in this reader. Durable staging, source
fencing, schema/operation interpretation, apply validation and immutable complete
publication must precede checkpoint/acknowledgement. Unknown operations retain
raw custody but block dependent current-state publication. This development
profile is distinct from Truss's native transactional feed and PostgreSQL outbox;
their bootstrap, authority, transaction/version and recovery contracts remain
required. The full end-to-end goal includes all three source paths.

## Durable raw batch staging boundary

Proposed source-batch-stage/0.1 is a supplemental raw transaction custody table,
not a replacement for source_record/current/history or a completed publication.
Its nine nonnull STRING columns are source_profile, feed, epoch, batch_id,
cursor_before, cursor_after, records_digest, batch_json and batch_digest. The
logical key is (feed, epoch, batch_id). batch_json is the deterministic stage
encoding of the full SourceBatch, including original begin/commit/event bytes
in base64; batch_digest is SHA256 over its UTF8 text, checked natively. Unknown
source payloads remain byte-exact. Ordered event membership digest remains
separate from this stage encoding digest.

DeltaBatchStage consumes the exact complete JSONL batch, verifies bounded raw
source reconstruction and all supplied metadata, then requires an injected
authorized exclusive-writer context through native UUID verification, parameter-
bound MERGE and exact full readback. No permissive writer policy is supplied.
An identical original row is a replay; any changed field under the same batch
key raises SOURCE_BATCH_CONFLICT without replacing original custody. Missing,
ambiguous, mismatched readback or replacement UUID refuses a staging receipt.
A submission/observation exception is unresolved or failed native work requiring
original statement-handle/custody recovery; never blindly submit a replacement.

StagePolicy.writer must hold authorization and exclusion/fencing for every
admitted writer path until verification and retain recovery custody on unknown
outcome. Its context manager yields None; a returned false/success token is
not policy completion. This port does not itself install native authority,
grant restrictions or concurrency uniqueness. A development profile using administrative writes and local cooperating-process
locks MUST declare its remote/adversarial fencing limitation.

The immutable StagedBatch result records table/UUID, source namespace/batch ID,
batch digest and candidate cursor_after. It is only raw-stage custody, with no
accepted schema, current/history apply, source acknowledgement or checkpoint.
Per-delivery identity/version conflicts across different raw batches still
require the downstream source_record/apply admission; raw batch membership
does not establish those invariants. Publication must validate complete source
and effect membership, schemas, durable replay and pins before progress.

## Whole-entity apply planning boundary

The proposed pure planner consumes an explicitly admitted whole-entity source
profile, not Truss's per-property change feed. EntityKey is the complete
(source, object-or-edge kind, type_id, id); IDs use the selected signed64 range.
EntityState contains exact entity version, schema revision, property/retained
JSON object text and, for an edge, two same-source typed object endpoint keys.
Change adds feed, epoch, original delivery ID/digest and create/replace/delete.
Native source normalization must verify original raw custody and the exact
version/carrier semantics before supplying these values; taking a maximum
property position or guessing a whole-entity version is forbidden.

ApplyState retains current, immutable original history keyed by entity/version,
tombstones and original delivery claims keyed by feed/epoch/delivery. A trusted
complete prior state and explicit schema_policy are mandatory. That policy must
authorize and validate the exact revision, carrier/operation, identity and
relationship constraints for every change, including replay; success returns
None. The pure planner installs no schema/constraint/authority and supplies no
permissive policy. Synthetic planner inputs MUST NOT be represented as accepted catalog authority.

Identical original delivery replay changes no state. Changed original delivery,
entity/version assigned to a different original delivery or non-increasing
version refuses. Create cannot overwrite or resurrect an existing identity;
replace/delete require a live entity. Delete must carry exact prior property,
retained and endpoint meaning with its new version/revision; it removes current
but preserves the original delete in history/tombstones. Every accepted distinct
change remains in original history. A later source lifecycle allowing identity
resurrection needs an explicitly different admitted profile.

Complete boundary validation requires every remaining edge endpoint to resolve
to the exact live typed object. Endpoint creation later in the same transaction
is permitted; a node deletion leaving an incident edge refuses. Parallel edge
IDs and isolated nodes remain distinct. The planner copies prior containers and
returns immutable defensive mappings only after the entire transaction passes;
a refusal leaves prior state unchanged.

This is current/history/tombstone planning, not native table apply, property_journal
derivation, immutable manifest publication or checkpoint advancement. Persisting
its effects requires serialized native state revalidation, retained delivery and
version claims, per-property/native source obligations where applicable, complete
all-table parity and the publication contract. Source acknowledgement still
follows a completed durable publication. Truss-native reconstruction, other
value/key/relationship profiles and full end-to-end native execution remain
required rather than being replaced by these synthetic whole-entity checks.

## Explicit whole-entity JSONL and native apply

changes_from_batch composes complete raw transaction validation with an explicit
ashlar-whole-entity/0.1 event profile. Required fields are kind=event, delivery_id,
source_profile, source_system, entity_kind, type_id, id, entity_version,
schema_revision, operation, props_json and retained_json. Edge events additionally
require exactly two endpoints, each with type_id and id. Identity/version values
are canonical signed64 decimal strings; nontext values, aliases, leading zeroes
and narrowing refuse. Versions are source-authored whole-entity versions. No
property-feed maximum, display-name mapping or hidden source default is used.
Unknown or missing executable members block this profile while original raw
source custody remains available separately. Exact JSON property/retained text
is passed unchanged to the mandatory admitted apply planner.

Whole-entity examples MUST distinguish fixture schema/property IDs from accepted
catalog authority, preserve explicit null and exact retained large-integer tokens,
and avoid inferring semantic support merely from stored text.

Native whole-entity application writes touched canonical identities and original
source history; intermediate multi-table effects are not a publication. History
must retain original full event bytes and digests. Source schema admission, native
writer/recovery authority and complete immutable publication remain separate.
Current-row publication-clock metadata alone does not establish publication.

## PostgreSQL transactional outbox source profile

Proposed ashlar-postgresql-outbox/0.1 is a separate additional source, not a Truss
native mutation/journal/feed substitute. Fresh private source DDL is
sql/ashlar-outbox/01-postgresql.sql. One selected namespace has a singleton
signed64 nonnegative head and immutable-by-admitted-writer batch rows keyed by
positive position with exact unique opaque batch_id, UTF8 payload text and
SHA256 byte digest. Payload is a 1-byte to1MiB opaque complete JSONL group. Native
append preserves bytes; the consumer independently verifies the contained
begin/event/commit count/digest and identity before admitting a source batch.
Opaque storage alone is not graph or schema interpretation.

The SECURITY DEFINER append function fixes its search path and locks the head
through the actual caller transaction. Exact existing batch bytes return the
original position without allocation; different bytes raise OUTBOX_BATCH_CONFLICT.
Fresh allocation inserts payload/digest and advances head in that same outer
transaction. The returned scalar is pending until actual commit; rollback
restores both payload/head. Position exhaustion refuses. The selected namespace
serializes admission/commit order on that head; cross-host blocking, fairness,
resource and lost-commit qualification remain separate. No scale/SLO follows
from the small sequential test.

PUBLIC has no schema/table/function access. The NOLOGIN writer role has only
namespace usage and append execution; direct batch/head DML is denied. The
NOLOGIN reader has only namespace usage and source-table SELECT, no append.
Native owner/admin authority remains separate; this development installation
does not provision application login/credential or remote service authority.
It changes no Truss table, catalog revision, mutation or feed registration.

PostgresOutbox reads a committed head then its bounded ordered original prefix.
Default page is10 groups, maximum32; each original payload is at most1MiB.
Head/cursors are canonical decimal strings in signed64 range, never host floats.
Missing, duplicate, unordered or corrupt original groups and an ahead-of-head
checkpoint refuse. Hashes and full original JSONL group membership/identity are
verified before the complete page is returned. Exact original byte payloads
and contained unknown content survive read/parse; unbound executable meaning
remains the downstream admission boundary.

OutboxTransaction carries profile, registered feed/epoch, previous, native
position, payload_digest and the original contained SourceBatch. Native
PostgreSQL sequence positions are distinct from that contained JSONL's local
byte offsets. Publish/acknowledge only the outer source cursor under an explicit
registered adapter; passing its inner SourceBatch to a JSONL publisher does not
admit PostgreSQL progress. Source connection/schema identity and immutable
feed/epoch registration are trusted host obligations; arbitrary caller strings
do not establish producer authority. Retain committed rows beyond every
registered consumer boundary. No cleanup, acknowledgement or new epoch reset
is supplied by this reader.

Application producers must couple source append to their own actual write
transaction and implement original lost-commit recovery; this profile is not
automatic capture of arbitrary SQL changes. Require committed/rolled-back groups, replay/conflict, role restrictions and
original-byte pagination tests. External write/effect correspondence, source/epoch
registration and publication/checkpoint wiring require separate qualification.

### Native clock custody

New native fixture applications retain one original server microsecond clock
through DurableSQL before graph effects. The request binds the exact source
batches, outer checkpoints and namespace digest, authenticated authority and
warehouse. Completed responses replay without a replacement request; pending
handles recover through GET; submission uncertainty without a handle refuses.
Clock values must be canonical nonnegative signed64 microseconds and fit the
Python datetime carrier without floating-point rounding.

Reconstructed effect plans MUST match original retained clock/request/effect
custody exactly. A server clock is neither Delta commit time nor publication,
retention, accepted catalog ID or remote writer-fence evidence. Independent
full-column parity must derive expectations from original source events.

## Native setup admission renewal

The setup_native.py host installer consumes only checked UMF-generated carrier
proposals and retains original SQL submissions/UUIDs in its same-host journal.
Before creating a schema or carrier it MUST renew current actor and complete
catalog/schema owner-lane effective-permission admission. Raw API pages are
retained before interpretation; inherited, unknown and partial content follows
the bounded effective-permission reader's refusal rules. Native table admission
MUST verify a current Unity Catalog MANAGED table. It MUST compare every installed
carrier's exact ordered columns with the generated model and renew owners,
permissions and original UUIDs before reporting readiness. Generated source/model
custody MUST still match at completion. No CREATE IF NOT EXISTS or replacement
submission may hide an existing target or uncertain native outcome.

The raw-registry and carrier-setup tools share NativeOwnerLane for these native
observations. This is qualified development owner admission, not remote fencing,
immutable administrator restrictions, publication readability or accepted schema.
It changes no grants, predictive optimization or table retention settings beyond
explicit original UMF-generated CREATE intent.

## Original-pack relational vertex projection

The named experimental profile
`ashlar-original-pack-relational-vertex-profile/0.1` MAY expose additional
source-qualified Field columns over an immutable publication-derived graph
release for the original archaeology and ecology relational scenarios. Public
UMF admission at the original declared version MUST precede representation.
The profile MUST retain every canonical carrier cell, original model/graph byte,
Field identity and lexical token, and independent edge identity/incidence.

Each projected Field MUST have an injective explicit column binding and a
separate presence carrier. A nonmember Field, present null and present value
MUST remain distinct. This finite profile requires complete original Record
member presence; absent members MUST refuse before engine acquisition rather
than becoming null. Unsupported native scalar mappings MUST report capability
loss without changing the original UMF declaration.

Only archaeology interpretation `earliest`/`latest` and ecology occurrence
`count` MAY additionally use signed64 analytic columns. Their exact canonical
Integer tokens MUST fit signed64 without rounding, floating-point conversion or
coercion. These columns qualify a finite engine representation; the original
unbounded Integer declarations and source tokens MUST remain authoritative.
Out-of-capacity values MUST refuse this projection, not narrow the UMF schema.

Engine translations MUST reproduce each original authored query's complete
relational result bag using native property equality, exact comparisons,
distinct/group/optional-join semantics and observable bounds as applicable.
An unmatched right row MUST be distinguished from a source null. Edge traversal
MUST NOT replace a relational join without a separately proved correspondence
of identities and multiplicities. Host postprocessing MUST NOT repair native
query semantics or conceal unsupported constructs. Qualification requires the
unchanged original query and independent original-graph expected bag, native
rows/schema, engine version and complete opening/closing release custody.
Each engine and each named original scenario requires its own actual evidence;
common traversal cases do not qualify these relational scenarios.

### Fresh owned original17 PuppyGraph invocation

The separate `ashlar-original17-puppygraph-invocation/0.1` profile MUST run
exactly the eight original archaeology and nine original ecology relational
scenarios against their unchanged admitted source profiles and independently
selected saved release/private-custody pairs. The source populations are 39/46
archaeology objects/edges and 40/54 ecology objects/edges. Configuration MUST
select one protocol (`Cypher` or `Gremlin`) per invocation, not silently switch
on a native refusal. Original SQL, independent graph expectations and native
translation MUST remain distinct retained views.

Configuration MUST be closed and immutable. It MUST explicitly select both
pack/model/graph files and four-field export selections, the public UMF producer
source/Bun/Git, an existing cached image digest, Docker executable/socket, local
credentials, distinct selected loopback HTTP/Bolt ports (and Gremlin port only
for Gremlin), fresh private output and finite capture/runtime limits. No ambient
credentials, runtime discovery, default endpoint or six-database historical
installation MAY substitute for these selections. A typed secret representation
MUST prevent credentials from entering diagnostics or public results.

One fresh owned analytic database MUST contain exactly the two profiles' node
and edge tables. Complete canonical cells, Field identities, original lexical
and presence columns, and the seven original signed64 observations MUST match
independent original input projections before acquisition. STRING/null and LONG
native mappings MUST remain explicit; no floating conversion or UMF width
inference is permitted. Original materialization and mapping receipts MUST bind
all four tables, the exact database bytes, native model and readonly mount.

The owner MUST use one local cached PuppyGraph runtime with at most 2 CPUs/3 GiB
and a selected deadline no greater than 180 seconds. HTTP schema readiness MUST
be followed by successful native Bolt `RETURN 1 AS ready` before exactly one
model POST. Only readiness MAY retry within the same deadline; model submission
and authored queries MUST NOT retry. A model POST timeout is an unknown
submission outcome, not proof of refusal. The operation MUST retain bounded
safe stage/terminal diagnostics and attempted original native requests privately.
An external owned process supervisor MUST bound the complete invocation and
reap its process group; its explicitly selected overall ceiling and stream caps
MUST be recorded separately from the native runtime deadline.

Native schema/model/database mount and concrete runtime identity, complete
STRING/null/LONG carrier bags, source/file custody and the independent seventeen
result bags MUST be admitted before result availability. Gremlin MUST explicitly
select `ashlar-puppygraph-1.13-flat-valuemap/0.1` for the evidenced runtime; no
accept-either map decoder is allowed. Optional-join presence witnesses and ordered
cases MUST retain their existing original expectations. All source, file-use,
query client and runtime cleanup/closing checks MUST finish before a successful
report is released. Cancellation identity and uncertain submission remain visible.

This fresh namespace claims no preservation of six historical databases, prior
engine labels, durable latest alias, canonical source permissions, protected ACK,
Unity Catalog or Fabric authority. Saved private-file admission and fresh public
UMF source semantics are separate owners; neither constructs a new publication.
Common graph corpus evidence MUST NOT close an authored scenario requirement.

## Execution evidence

Current results and remaining work belong in the execution plan.
The original contract text
preserves prior execution diaries verbatim; those results do not amend this contract.

## Installed original-commerce evolution materialization profile

The finite `ashlar-commerce-evolution-transactions/0.1` profile MUST preserve the
original candidate, public preservation input and original UMF 0.8 model bytes.
Fresh public UMF inspection and preservation verification MUST establish the
selected exact producer revision and supported semantics; archived receipt flags
alone MUST NOT admit a transition. Unknown original content remains preserved.
Changing the source inputs or producer version requires separate qualification.

Each of two independently registered sources contributes exactly four complete
transactions: `R1`, `R2-update`, `R3-delete`, `R4-additive-candidate`. The required
combined workflow applies A1, B1, A2, B2, A3, B3, A4, B4 and publishes a complete
vector after each transaction. A/B are workflow labels, never native authority
identifiers. Overlapping local keys MUST remain distinct through full source
identity. Source epochs, positions and schema inventories MUST remain separate.
The selected `source-epoch-qualified/0.1` envelope MUST give all eight batches
globally distinct IDs from the exact tuple `[source_system, epoch, original revision]`.
It MUST preserve original event bytes, delivery IDs and record digests unchanged,
while recomputing exact envelope and record byte cursors. Plain shared revision
IDs or inferred ordinal cursors MUST refuse. Outer PostgreSQL outbox positions
0→4 remain separately source-bound; each inner JSONL envelope starts at byte
cursor 0 and retains exact byte offsets. Neither cursor substitutes for the other. R2 retains the exact product price
update to 12.75; R3 deletes the selected fulfillment and incident edge. R4 retains
the separately authored absent-allowed String Field35 augmentation: existing
surviving values remain absent, while the separate new product has a present
String value and an independent supplier edge. The `breaking-candidate` transition
MUST refuse before effects or source ACK.

After every prefix, independent original-input interpretation MUST match complete
current objects and edges, logical history, tombstones, schema revisions and both
source progress entries. The oracle MUST NOT derive expected values from emitted
SQL, native query results or the materialized candidate. Required and absent
properties, exact integer/decimal tokens, endpoint identity, changed values and
deleted entities MUST retain their original meaning. Physical carrier restrictions
are explicit after public semantic admission; they MUST NOT redefine UMF types.

Exact replay MUST produce no additional native graph or manifest commit. The
original first publication MUST remain readable with the same complete UUID/version
vector and values while later prefixes are published, or refuse under an explicit
retention boundary. A latest-table read cannot stand in for historical publication
verification. CONTRACT-001 owns fresh/resume, original journal and source ACK
custody; installed packaging and local engine evidence do not qualify production
Unity Catalog storage, arbitrary migration or real Truss source acceptance.

### Current-core two-source materialization amendment

The separate proposed `ashlar-current-core-two-source/0.2` materialization
MUST use public UMF core `0.10.0` interpretation, validation and generated DDL
for its admitted current model. It MUST retain declared schema versions,
unknown extensions, original Truss `0.0.45` accepted source bytes and exact
scalar/presence meaning. Ashlar MAY define graph-specific meaning only in an
explicit versioned extension. Physical carrier limits MUST be applied after
public UMF admission, never treated as a second schema interpretation.

The fresh eight-slot A/B semantic schedule is an exact immutable input to this
profile. After actual catalog acceptance, its exact canonical bytes and digest,
source assignments, model pins and independent expected values MUST be frozen
before the first native graph publication attempt. Each slot's exact original
mutation-request bytes and digest MUST be resolved from verified predecessor
results and durably bound to that schedule digest before that slot's source
mutation. Each slot's actual complete Truss feed page, writer position, event
bytes and prior/next cursor MUST then be bound to its frozen request before the
slot's graph effects or source ACK, as governed by CONTRACT-001. No ordinal
payload or expected value is specified here until actual source acceptance.
Each source MUST retain its independent installation, feed, epoch, namespace
and ACK scope, so overlapping local node or edge IDs remain distinct. The owner
approved staged feed-page binding on 2026-10-21; its approval is preserved
separately from the R04 request-freeze timing decision below.
Every prefix MUST materialize complete current nodes and
independent edges, history, tombstones, schema revision and both source progress
entries under one immutable complete publication vector. An independent oracle
MUST compare all original values, presence and multiplicity, not derive expected
results from SQL or current native rows.

**Owner decision, 2026-10-23:** the R04 request-freeze timing amendment in
[CONTRACT-001](CONTRACT-001-publication-boundary.md#approved-r04-slot-by-slot-request-freeze)
is approved and normative for this profile's request-freeze timing only. Other
requirements for the proposed profile retain their existing status. The decision
does not authorize R04 execution or establish execution evidence.
Before the first publication, freeze the complete eight-slot semantic schedule
and independent prefix oracle, including the same-entity lineage in which each
source's R1 creates the entity targeted by its R2 update and R3 delete. Do not
substitute unrelated pre-R04 seed identities for those targets. Retain the exact
canonical schedule bytes and digest before the first publication. Resolve
provider-assigned identities only from the predecessor slot's committed public
result and readback, then freeze the dependent slot's exact original
mutation-request bytes and digest before that slot's source effect. Durably bind
each slot's exact request bytes and digest, source and slot identities, and
resolved predecessor identities to the frozen schedule digest before the
corresponding source mutation. Source mutations MUST follow
`A1, B1, A2, B2, A3, B3, A4, B4`; no slot may mutate its source until the
immediately preceding slot's graph publication, independent complete-vector
and source-progress verification, and protected ACK have durably completed. A
failed or uncertain predecessor stops all later source mutations. Keep each
actual feed page bound to its frozen request before its graph effects, and
retain independent publication verification before source-specific ACK. This
timing rule does not authorize committing later source slots early,
reading future pages, inferring IDs, or changing the already approved staged
feed-binding rule. It does not authorize R04 execution or establish execution
evidence.

Every older retained publication MUST read its original complete vector or
refuse under an explicit retention boundary. Replay/restart MUST preserve the
same logical and native state without another commit; an unadmitted breaking
evolution candidate MUST refuse before table effects or either source ACK.
CONTRACT-001 owns the accepted source custody, original journal and ACK gates.
The historical UMF 0.8 eight-slot schedule and its `native-r2` 3/8 prefix remain
separately versioned incomplete evidence, not this profile's acceptance.

### Proposed current-core Unity Catalog installation

The proposed `ashlar-managed-current-core/0.1` physical installation MUST be a
fresh, explicitly selected Unity Catalog MANAGED Delta schema for current UMF
core `0.10.0`, with its own intake proof and native UUID/protocol/column
inventory for every graph, attempt and manifest role. Public UMF validation
and DDL remain the schema authority. Local Delta paths, synthetic source IDs
and the older managed STRING/core 0.7 installation are not this installation.
Each committed manifest MUST retain the complete graph table version vector,
accepted schema revision, exact source progress and effect/attempt custody;
zero graph effects do not omit a source transaction or its manifest. Native
singleton and Weft scans MUST pin these same versions and recheck identity,
retention and source correspondence at closing. Actual target protocol,
retention and constraints are open until observed on the selected UC tables.

### Exact Truss scalar afterimages

The typed Truss intake profile MUST preserve public STRING, integer, decimal,
boolean carriers in complete native afterimages. Integer and decimal
text MUST become exact JSON numeric tokens without floating conversion or lexical
normalization. Presence and nullability MUST agree with the accepted field
allocation and known availability declaration; a value-family mismatch or unknown
nullability label MUST refuse. Extracting a null carrier MUST NOT imply its schema
admission. Original event
and transaction bytes MUST remain retained.

Admitted DECIMAL(18,2) and DECIMAL(18,4) source fields MUST retain their declared
facets and exact tokens. Bounds MUST use the declared scale: sixteen whole digits
for scale two and fourteen for scale four. Excess precision or nonzero excess
fractional digits MUST refuse without rounding. This correspondence check MUST
NOT substitute for native Truss acceptance or extend a query profile implicitly.

Typed Truss intake MUST preserve original declared UMF 0.7.0 or 0.8.0 model
bytes and select the public SDK preparation path for that exact version. Accepted
reports, catalog views and source metadata MUST retain the original version and
unknown extensions. Unsupported versions MUST refuse before source effects; a
version switch MUST NOT relabel an original document or bypass SDK acceptance.
The admitted subset remains scalar, single-valued fields and required STRING
key components. Other key families, nested values and opaque executable
carriers MUST refuse explicitly. The existing strict STRING extraction APIs MUST
retain their behavior. Typed intake MUST use a distinct semantic admission profile
while preserving original publication, native identity and source ACK checks.
Intake support MUST NOT imply corresponding Weft query support.


### Bounded original Truss page carriers

The local Truss source reader MUST retain its 1 MiB default and explicit raw-page
selection from 1 byte through 2 MiB. Native page parsing and staging MUST admit
that same finite 2 MiB raw ceiling without truncating original transactions.
The retained original-page archive MUST allow at most 3 MiB of canonical UTF8
framing, with a content base64 ceiling of 2,796,204 bytes derived from the raw
ceiling. Each original cursor remains at most 16,384 decoded bytes (21,848 base64
bytes). Recovery, saved-publication and continuation archive readers MUST use
that same archive ceiling and verify exact original digest/cursor/page custody.

This framing allowance MUST NOT enlarge the 4 MiB staging artifact, operation
intent or core publication payload limits, select nondefault operation capacity,
bypass source/publication guards, or authorize source acknowledgement. Complete
serialized effects MUST still pass their independent finite preflight bounds.


The original supply-chain GraphFrames common profile MUST use the same nominal
common-read owner and retain its actual publication/source interval through
worker shutdown and independent full-bag closing. Its seven operations are full
objects, full independent edges, one-hop, two-hop, grouped occurrence/distinct
destination counts, full-row singleton and original-type filtered limit, with
complete filtered membership and isolated-node controls. The profile MUST retain
all canonical STRING columns and exact opaque property/retained JSON, original
keys, edge identity and endpoints; it MUST NOT claim scalar promotion or the five
authored supply-chain scenarios. Its result MUST distinguish seven common passes
from authored-scenario passes. The outer common owner MUST close before exposing
a command report. Retained exports MUST NOT substitute for this live profile.

### Proposed Spark verification inventory amendment (TD-009)

Draft proposal only: the separately selected
`ashlar-managed-current-spark-receipt-read/0.1` MUST observe exactly six UC MANAGED
roles: object_current, edge_current, tombstone, whole_source_history,
publication_attempt_phase and publication_manifest. Opening, renewal and independent
closing MUST bind each explicit three-part name, distinct native Delta UUID,
actual head, owner, complete ordered schema/types/nullability and admitted protocol
features to the retained installation inventory. The immutable manifest separately
pins exactly the four data roles; attempt/manifest heads MUST NOT enter or replace
that vector. All complete data comparisons MUST read explicit native literal
versions in the selected namespace, including retained older publications.

Spark-native versions/ordinals MUST normalize losslessly to non-Boolean signed64
integers; complete arrays/maps and column types MUST normalize under the selected
physical profile. Timestamp observations MUST use exact canonical microsecond
carriers, without floating or timezone-dependent narrowing. Opaque request,
manifest, source and payload text MUST retain exact bytes. Unknown representations,
precision loss or capacity overflow MUST refuse. This proposal creates no new
carrier schema, changes no UMF interpretation and qualifies no native runtime.

### Draft frozen source-prefix oracle carrier (TD-009)

Proposed `ashlar-managed-current-source-prefix/0.1` is a closed offline carrier
with exactly `profile`, `carrierProfile`, `destination`, `scheduleSha256`,
`scheduleStep`, `entries` and `progress`. `destination` has exactly `catalog` and
`schema`; `progress` is source-fold progress for encountered feeds only. Each ordered
entry has exactly `bundleJson`, `requestJson` and `materializationClockUs`, all
original nonempty text. Bundles MUST use current-core restore admission; historical
nonempty authored fixtures MUST NOT be admitted under this carrier. The separately
supplied SHA-256 binds exact UTF-8 carrier bytes. Duplicate/unknown members,
noncanonical integer clock tokens, unsupported profile, changed bytes/digest,
request/checkpoint/progress mismatch and bounded-capacity overflow MUST refuse.
`entries` contains one through eight pages, at most 1,000 events cumulatively,
and at most 4 MiB original carrier bytes. Source-derived expected bags are bounded
to 1,024 total rows; actual capture and typed-hash limits follow TD-009. Frozen
clock text is canonical signed64 epoch microseconds; timestamp admission also
requires supported exact UTC range. This proposed carrier conveys correspondence,
not live source acceptance, source/ACK permission, native effects or retention.

This carrier is a complete global prefix from genesis: `scheduleStep` MUST be a
non-Boolean integer from 1 through 8 and MUST equal `len(entries)`. Entry ordinal
one through n is its global schedule step; each entry's source bundle/request
MUST bind that ordinal under the same schedule digest. No omitted, repeated or
reordered global slot is permitted. The final entry MUST bind `scheduleStep` and
the publication's original request. A partial prefix or an extra prerequisite
page outside the frozen schedule needs a different reviewed carrier; this profile
MUST NOT guess missing step identities or reuse the final step for earlier pages.

This reduced carrier cannot establish the complete R04 A/B vector at A1. That
requires a future reviewed initialProgress/registry-bound profile or amendment
retaining both independently established genesis/checkpoint entries, including
unchanged B before B1. No missing feed may be fabricated or treated as a complete
campaign vector by this carrier.

### Proposed complete-prefix custody carrier (TD-009)

Draft only; this is a new `ashlar-managed-current-source-prefix/0.2` profile and
does not change `/0.1`. Its closed package contains exactly `profile`,
`carrierProfile`, `destination`, `scheduleJson`, `initialSources`,
`initialProgressJson`, `initialPublicationJson`, `scheduleStep`, `entries` and
`progress`. `scheduleJson`
is the exact canonical original R04 schedule. `initialSources` contains exactly A
and B; each retains its original public registration bytes and exact original
genesis cursor bytes. `initialProgressJson` retains the complete original A/B
Ashlar progress map selected from independent custody; a cursor alone MUST NOT be
coerced into an invented Ashlar checkpoint. `initialPublicationJson` retains the
exact original genesis publication manifest. Each ordered entry retains the
`/0.1` bundle/request/clock fields and adds the exact publication manifest bytes
produced for that page.

The package hash binds packaging bytes only. Admission MUST receive separately
selected external custody inputs: the expected original schedule digest; selected
A/B registration and genesis-cursor digests and typed source/consumer/ACK
identities; the separately selected complete initial-progress digest; and the
selected initial publication digest and ID; and the selected carrier profile and
destination. Those expected values MUST NOT be derived from the package being
checked. The owner MUST compare
the exact package members to those independently selected values before using
them. The registration and cursor parsers/authorities remain external owner
obligations; a pure correspondence helper cannot authenticate a caller-supplied
selection or prove Truss acceptance.

The selected A/B identities MUST retain nonempty feed, epoch, consumer,
registration, installation, ACK scope and ACK registration fields; corresponding
identities MUST be distinct across A and B. Preserve unknown identity extensions.
The pure helper may compare these fields with the selected schedule and check
that the initial progress map has both selected feed keys and matching feed/epoch
labels and nonempty positions. It MUST NOT claim that hash agreement proves a
cursor belongs to a registration or that the progress positions are accepted by
Truss; that semantic admission remains with the external source owner.

For `scheduleStep` n, require exactly the original global schedule prefix 1..n,
including the A1, B1, A2, B2, A3, B3, A4, B4 assignment. Bind every entry ordinal,
source and accepted-model pin to that separately selected schedule. Initialize
progress from the separately selected complete initial-progress map, preserving
both A and B and validating each cursor against its registration. Then require
each request and original manifest to continue exactly one selected feed and
preserve the other feed. Entry 1's request predecessor MUST equal the separately
selected initial publication ID; each later request predecessor MUST equal the
preceding exact manifest's publication ID. Every manifest's complete progress and
four-role vector MUST match its original request and predecessor chain; publication
IDs MUST be unique across the initial manifest and every entry. The final map MUST
equal the retained package progress and reopened manifest. Clock tokens remain
canonical signed64 epoch microseconds. The pure helper's initial offline slice
checks global IDs and two-feed progress transition structure only; full vector and
request/manifest semantic correspondence remain explicit gates.

These checks establish correspondence only. Schedule slot/source assignment does
not prove that a source-mutation request implements the slot's semantic mutation,
that Truss accepted the page, or that a source ACK is valid. A plan's package hash
alone is not semantic admission. Original R04 journal-slot evidence and its
independent owner admission remain required to make those claims. The profile
adds no native effect, live source, retention, ACK, or campaign authority.

For the proposed A1 verifier, an oracle carrier is admissible only when its
initial state preserves both independently admitted A and B progress entries,
even though A1 advances only A. The source holder MUST separately admit each
original registration and genesis cursor before using the carrier; a digest,
cursor syntax check, or `/0.1` prefix fold MUST NOT supply that authority. The
reopened request, manifest, source-derived bags and complete progress vector
MUST agree with the selected schedule and original publication chain before the
receipt can enter the CONTRACT-001 source-holder ACK interval. This paragraph is
a proposal for review and does not approve or implement the `/0.2` carrier.

### Blocking open question: original A/B genesis progress custody

The real initial A/B Ashlar progress representation is unknown. A genesis cursor
MUST NOT be converted into `truss_checkpoint`: the cursor has no feed member and
does not carry the page payload digest or batch identity needed for complete
Ashlar progress. The retained Truss 0.0.48 evidence is a digest-only feed
registration receipt, not the original registration object or cursor bytes. Its
feed-consumer registration ID is distinct from the catalog source-registration
ID. Therefore `/0.2` is unavailable for real inputs until the source owner
independently admits the original A/B registration objects, exact genesis cursor
bytes, complete initial Ashlar progress, and their separately selected identities
and digests.

A bounded cursor helper may verify exact cursor bytes, their selected digest,
public cursor-profile syntax and correspondence to selected typed identity fields.
It preserves unknown cursor extensions and the original bytes. It does not
construct progress, establish genesis position, authenticate a registration,
prove Truss acceptance, or confer source/ACK authority. Registration semantics
and the complete initial progress remain open external-owner obligations.

### Proposed explicit Truss source-genesis progress state (TD-009)

Draft design only; this state is distinct from every source-page checkpoint and
does not amend the current manifest writer or A1 run path. A future
`ashlar-truss-source-genesis-progress/0.1` entry MAY represent one independently
admitted source before its first page. Its closed value is:

```json
{"profile":"ashlar-truss-source-genesis-progress/0.1","feed":"selected-feed","epoch":"selected-epoch","position":"<canonical-base64-of-exact-genesis-cursor-bytes>","position_sha256":"<sha256-of-cursor-bytes>","catalog_registration_id":"selected-catalog-registration","catalog_registration_sha256":"<sha256-of-exact-catalog-registration-bytes>","consumer_id":"selected-consumer","consumer_registration_id":"selected-consumer-registration","installation_id":"selected-installation","page":{"profile":"ashlar-source-page-absent/0.1"}}
```

The feed, epoch, installation, consumer, catalog-registration and
consumer-registration identities MUST come from separate public source-owner
admission and MUST be compared to the retained registration and cursor
observations. The catalog-registration and consumer-registration identifiers
are distinct fields and MUST NOT be conflated. The cursor bytes MUST be
preserved exactly and their digest MUST match. The `page` sentinel explicitly
states that no source page has been accepted or published for this feed. This
entry MUST NOT contain `previous`, `payload_digest` or `batch_id`, and MUST NOT
be passed to `truss_checkpoint` or interpreted as a `truss-native-feed/0.1`
page. In particular, the feed is selected from the registration/schedule, not
inferred from cursor JSON.

`ashlar-managed-current-genesis-manifest/0.1` is a proposed Ashlar-owned
initialization operation, not a Truss checkpoint and not a graph publication
of source-page data. After independently admitting both R04 source
registrations and exact genesis cursors, accepted model evidence and a fresh
empty six-role managed target, its owner would append one immutable manifest
row over the exact initialized four-role vector. The row retains the physical
`.4` carrier profile, but its complete validation report explicitly identifies
this genesis-manifest profile and binds the R04 schedule digest, both source
identity/registration/cursor digests, the exact two-entry genesis progress map,
the complete six-role inventory, empty four-role row witnesses and recorded
clock. Its deterministic publication ID and exact bytes are retained before
the first page request. This setup row MUST NOT claim source-page acceptance,
page payload, batch identity, or a source ACK.

The first A1 page request MUST name that exact genesis-manifest ID as its
predecessor. The first page's progress transition replaces A's explicit
genesis entry with its actual page checkpoint and preserves B's exact genesis
entry. A later B1 transition replaces B's entry only after its public prior
cursor equals the retained genesis cursor. Progress transition code MUST
recognize and validate this versioned marker before using its `epoch` and
`position` continuity anchors; generic maps or matching cursor strings do not
establish source admission. Once a feed has an actual page checkpoint, existing
page-checkpoint semantics apply.

This design requires coordinated versioned changes before implementation:
the manifest owner needs a create-once/reopenable initialization API; the
incremental publisher needs a narrowly admitted genesis-manifest predecessor
case; and the managed source-prefix oracle needs a new profile seeded from the
two selected genesis entries rather than empty progress. The existing
`managed-current-incremental-genesis/0.1` sentinel and source-prefix `/0.1`
remain unchanged. The `/0.2` draft can retain the exact initial genesis
manifest and two-entry progress map, but its validator MUST validate the new
profile against both independently selected registration/cursor pairs.

The proposed public source-owner boundary must return or durably expose the
original registration bytes, consumer registration identity, installation and
epoch, and exact genesis cursor bytes for both feeds, with a reread that proves
each is still at genesis. Ashlar's publication owner must separately select
the empty-target six-role inventory and model/schema evidence before creating
the initial row. Neither implementation is presently selected or qualified.
The proposal establishes no production source authority, managed-UC behavior,
retention, or ACK permission.

## `ashlar-managed-operational-retention/0.1` observation carrier

This profile adds a receipt-side observation carrier only. It does not change
the `ashlar-delta/0.4-xxhash64` physical schema, table properties, identity,
publication vector or the stronger retention-backed contracts. A profile receipt
MUST bind the exact four original data-role table names, native Delta UUIDs and
literal versions; original request, source-prefix and manifest digests; source
oracle comparison digest; verifier run/task and runtime identity; and source
registration, cursor, destination-registration and ACK-scope selection digests.
Digests establish byte correspondence only; the source owner independently
selects and retains the originals.

The closed receipt extension is `operationalRetention` with exactly these
members: `profile` (the version string); `intervalId` (opaque nonempty ID);
`requestSha256`, `sourcePrefixSha256`, `manifestSha256`, `destinationReceiptSha256`,
`sourceOracleSha256` (lowercase SHA-256 text); `vector` (exactly the four data
roles, each carrying three-part `name`, native `uuid`, and nonnegative signed64
`version`); `sourceCustodyDigests` (selected source-registration,
consumer-registration, cursor, destination-registration, ACK-scope and checkpoint
SHA-256 values); `runtimeSelection` (the original run/task, cluster/build,
principal, catalog/schema and protocol identities); `startedAtUtc`;
`maximumElapsedSeconds` (exactly 900); and `observations` (exactly three ordered
entries with stages `open`, `pre_ack`, `close`). Unknown members, duplicate JSON
members, malformed hashes and Boolean/float/string versions MUST refuse.

Each observation has exactly `stage`, `observedAtUtc`, `elapsedSeconds`, `vector`,
`roles`, `runtimeIdentity`, `sessionTimezone`, `retentionSettings`,
`predictiveOptimization`, `maintenanceInventorySha256`, `sourceCustodyDigests`,
`rowCount`, `normalizedBytes`, `comparisonSha256`, and `outcome`. `roles` has
exactly the four data roles; each entry records pre/post UUID and version,
ordered `(fieldName, nativeType)` pairs, exact pinned read version, complete row
count and role comparison digest. `outcome` is exactly
`observed_available_at_checks`. `elapsedSeconds` is checked against a live
monotonic clock by the owner; the serialized UTC time is audit context and cannot
replace that monotonic check. Each witness and the aggregate receipt are bounded
to 4 MiB. The source owner compares every immutable identity and digest against
its separately selected custody before accepting the extension.

Each open, pre-ACK and close witness MUST record a UTC observation time, exact
four-role vector, native UUID/version bookends, complete ordered carrier field
names/types, explicit `VERSION AS OF` read versions, complete row count and
bounded complete-row comparison digest, plus observed runtime, principal,
namespace and `UTC`/`Etc/UTC` session timezone. A comparison MUST preserve exact
strings and JSON text, signed64 decimal tokens, timestamp microseconds, null
versus absence, duplicate rows and parallel-edge multiplicity. It MUST refuse
on overflow, truncation, incomplete projection, unexpected field/type, more than
1,024 cumulative actual rows or more than 4 MiB normalized actual bytes across
the four roles. Read a 1,025-row sentinel per exercised role to detect overflow;
the sentinel is rejected before comparison and never counts as an admitted row.
The packet may set tighter actual-row bounds but MUST preserve that sentinel
check.

The witness MUST include the effective per-role `delta.deletedFileRetentionDuration`
and `delta.logRetentionDuration` observations, effective PO state, and bounded
maintenance principal/privilege inventory. Each retention duration MUST be at
least seven days; PO MUST be `ENABLE` at open, pre-ACK and close. These values and
successful reads are point-in-time observations and MUST NOT be serialized or
interpreted as a hold, lease or future availability guarantee. No profile action
may disable PO. Missing, malformed or unsupported configuration refuses the
profile; no retention setting is changed by this carrier.

The complete interval is at most 900 monotonic seconds. Its three required
observation stages are `open`, `pre_ack` and `close`. Each stage rebuilds or
reopens a fresh native reader and repeats complete comparison against the same
independently retained source oracle. The witness records comparison result
`observed_available_at_checks` only after all checks pass. It contains no
acknowledgement capability and cannot be reused to admit another publication,
source slot or interval. The profile excludes privileged administrator,
storage-level and out-of-band deletion between checks, as recorded in
CONTRACT-001.
