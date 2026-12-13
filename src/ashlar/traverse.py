# SPDX-License-Identifier: MIT OR Apache-2.0
"""Resolver-bound 1- and 2-hop native graph traversal under complete pin custody.

Current scope and open contract questions (undecided here):
- Hidden-row exclusion (PRD Q6 / Q11): row/property hiding is not implemented;
  policy.authorize_row allows (returning None) or refuses (raising or returning
  non-None) rather than suppressing hidden rows or hidden-endpoint edges.
- WORK_LIMIT accounting (PRD Q11): work_limit currently counts joined traversal
  output rows (LIMIT work_limit + 1), not intermediate pre-join candidates.
- Ordering (CONTRACT-002 vs native signed64 IDs): type_id, rel_type_id and id
  currently order numerically as signed64 integers, whereas CONTRACT-002's
  synthetic profile specifies lexicographic ASCII ordering on string keys.
- RESULT_LIMIT continuation (PRD Q11): hitting limit returns status='incomplete'
  with code='RESULT_LIMIT' and no continuation cursor.
"""
from dataclasses import dataclass
import hashlib
import json
import re
from types import MappingProxyType
from typing import Any, Mapping, Optional, Sequence, Tuple

from .native import quote_table_identifier
from .publication import ResolutionError, resolve_publication

_SIGNED64_MIN = -(2**63)
_SIGNED64_MAX = 2**63 - 1
_CANONICAL_INT = re.compile(r'0|-?[1-9][0-9]*')
_LOOKUP_HASH_PROFILES = {
    'ashlar-delta/0.3': 'sha256-json-v1',
    'ashlar-delta/0.4-xxhash64': 'spark-xxhash64-typed-key/0.1',
}
_DIRECTION_COLUMNS = {
    'out': ('source_type', 'source_id', 'target_type', 'target_id'),
    'in': ('target_type', 'target_id', 'source_type', 'source_id'),
}
_MAX_LIMIT = 100
_MAX_WORK_LIMIT = 1_000_000


@dataclass(frozen=True)
class TraverseStep:
    """One directed relationship hop in a bounded native traversal."""
    rel_type_id: int
    direction: str


@dataclass(frozen=True)
class TraverseResult:
    """Immutable bounded traversal response aligned with CONTRACT-002."""
    status: str
    code: Optional[str]
    rows: Tuple[Mapping[str, Any], ...]
    complete: bool
    publication_id: str
    source_progress: Mapping[str, Any]


def _check_signed64(value: Any, message: str) -> int:
    if type(value) is not int or not _SIGNED64_MIN <= value <= _SIGNED64_MAX:
        raise ResolutionError(message)
    return value


def _parse_signed64_text(value: Any, message: str) -> int:
    if (type(value) is not str or len(value) > 20
            or not _CANONICAL_INT.fullmatch(value)):
        raise ResolutionError(message)
    parsed = int(value)
    if not _SIGNED64_MIN <= parsed <= _SIGNED64_MAX:
        raise ResolutionError(message)
    return parsed


def _parse_steps(steps: Sequence[Any]) -> Tuple[TraverseStep, ...]:
    if isinstance(steps, (str, bytes, Mapping)):
        raise ResolutionError('Traversal steps must be a 1- or 2-item sequence')
    try:
        items = tuple(steps)
    except TypeError as exc:
        raise ResolutionError('Traversal steps must be a 1- or 2-item sequence') from exc
    if len(items) not in (1, 2):
        raise ResolutionError('Bounded traversal requires 1 or 2 steps')
    parsed = []
    for item in items:
        if isinstance(item, TraverseStep):
            rel_type_id, direction = item.rel_type_id, item.direction
        elif isinstance(item, Mapping) and set(item) == {'rel_type_id', 'direction'}:
            rel_type_id, direction = item['rel_type_id'], item['direction']
        else:
            raise ResolutionError('Traversal step requires exact rel_type_id and direction')
        _check_signed64(rel_type_id, 'Traversal relationship type outside signed64 profile')
        if type(direction) is not str or direction not in _DIRECTION_COLUMNS:
            raise ResolutionError('Traversal direction must be out or in')
        parsed.append(TraverseStep(rel_type_id, direction))
    return tuple(parsed)


def _identity_record(source: str, kind: str, type_id: int, entity_id: int) -> Mapping[str, Any]:
    return MappingProxyType({
        'source_system': source,
        'entity_kind': kind,
        'type_id': type_id,
        'id': entity_id,
    })


def _start_lookup(executor, *, quoted_object: str, version: int, profile: str,
                  source: str, start_type_id: int, start_id: int):
    if profile == 'ashlar-delta/0.3':
        identity = {'source_system': source, 'type_id': start_type_id, 'id': start_id}
        expected_hash = hashlib.sha256(
            json.dumps(identity, ensure_ascii=False, separators=(',', ':')).encode()
        ).hexdigest()
        sql = (
            'SELECT source_system,cast(type_id AS STRING) AS type_id,'
            'cast(id AS STRING) AS id,lookup_hash FROM '
            + quoted_object + ' VERSION AS OF ' + str(version)
            + ' WHERE lookup_hash=:hash AND source_system=:source'
            + ' AND type_id=cast(:type AS BIGINT) AND id=cast(:id AS BIGINT) LIMIT 2'
        )
        params = {
            'hash': expected_hash,
            'source': source,
            'type': str(start_type_id),
            'id': str(start_id),
        }
    else:
        hash_expr = 'xxhash64(CAST(:source AS STRING),CAST(:type AS BIGINT),CAST(:id AS BIGINT))'
        expected_hash = None
        sql = (
            'SELECT source_system,cast(type_id AS STRING) AS type_id,'
            'cast(id AS STRING) AS id,cast(lookup_hash AS STRING) AS lookup_hash,'
            'cast(' + hash_expr + ' AS STRING) AS requested_lookup_hash FROM '
            + quoted_object + ' VERSION AS OF ' + str(version)
            + ' WHERE lookup_hash=' + hash_expr + ' AND source_system=:source'
            + ' AND type_id=cast(:type AS BIGINT) AND id=cast(:id AS BIGINT) LIMIT 2'
        )
        params = {'source': source, 'type': str(start_type_id), 'id': str(start_id)}

    rows = executor.query(sql, params).rows
    if len(rows) > 1:
        raise ResolutionError('Ambiguous native object identity')
    if not rows:
        return None
    row = dict(rows[0])
    if (row.get('source_system') != source
            or row.get('type_id') != str(start_type_id)
            or row.get('id') != str(start_id)):
        raise ResolutionError('Native start identity carrier mismatch')
    if profile == 'ashlar-delta/0.3':
        if row.get('lookup_hash') != expected_hash:
            raise ResolutionError('Native start identity carrier mismatch')
    else:
        requested = row.pop('requested_lookup_hash', None)
        native_hash = row.get('lookup_hash')
        _parse_signed64_text(native_hash, 'Native signed64 xxhash64 identity mismatch')
        if native_hash != requested:
            raise ResolutionError('Native signed64 xxhash64 identity mismatch')
    return row


def _traversal_query(quoted_object: str, object_version: int,
                     quoted_edge: str, edge_version: int,
                     *, source: str, start_type_id: int, start_id: int,
                     parsed_steps: Tuple[TraverseStep, ...],
                     work_limit: int) -> Tuple[str, Mapping[str, str]]:
    s1 = parsed_steps[0]
    src1_type, src1_id, dst1_type, dst1_id = _DIRECTION_COLUMNS[s1.direction]
    if len(parsed_steps) == 1:
        sql = (
            'SELECT e1.source_system AS e1_source_system,'
            'cast(e1.rel_type_id AS STRING) AS e1_rel_type_id,'
            'cast(e1.id AS STRING) AS e1_id,'
            'cast(e1.' + dst1_type + ' AS STRING) AS e1_dst_type,'
            'cast(e1.' + dst1_id + ' AS STRING) AS e1_dst_id,'
            'cast(n1.type_id AS STRING) AS n1_type_id,'
            'cast(n1.id AS STRING) AS n1_id '
            'FROM ' + quoted_edge + ' VERSION AS OF ' + str(edge_version) + ' e1 '
            'LEFT JOIN ' + quoted_object + ' VERSION AS OF ' + str(object_version) + ' n1 '
            'ON n1.source_system=e1.source_system '
            'AND n1.type_id=e1.' + dst1_type + ' AND n1.id=e1.' + dst1_id + ' '
            'WHERE e1.source_system=:source '
            'AND e1.rel_type_id=cast(:rel1 AS BIGINT) '
            'AND e1.' + src1_type + '=cast(:start_type AS BIGINT) '
            'AND e1.' + src1_id + '=cast(:start_id AS BIGINT) '
            'ORDER BY e1.rel_type_id ASC, e1.id ASC '
            'LIMIT ' + str(work_limit + 1)
        )
        params = {
            'source': source,
            'rel1': str(s1.rel_type_id),
            'start_type': str(start_type_id),
            'start_id': str(start_id),
        }
        return sql, params

    s2 = parsed_steps[1]
    src2_type, src2_id, dst2_type, dst2_id = _DIRECTION_COLUMNS[s2.direction]
    sql = (
        'SELECT e1.source_system AS e1_source_system,'
        'cast(e1.rel_type_id AS STRING) AS e1_rel_type_id,'
        'cast(e1.id AS STRING) AS e1_id,'
        'cast(e1.' + dst1_type + ' AS STRING) AS e1_dst_type,'
        'cast(e1.' + dst1_id + ' AS STRING) AS e1_dst_id,'
        'cast(n1.type_id AS STRING) AS n1_type_id,'
        'cast(n1.id AS STRING) AS n1_id,'
        'e2.source_system AS e2_source_system,'
        'cast(e2.rel_type_id AS STRING) AS e2_rel_type_id,'
        'cast(e2.id AS STRING) AS e2_id,'
        'cast(e2.' + dst2_type + ' AS STRING) AS e2_dst_type,'
        'cast(e2.' + dst2_id + ' AS STRING) AS e2_dst_id,'
        'cast(n2.type_id AS STRING) AS n2_type_id,'
        'cast(n2.id AS STRING) AS n2_id '
        'FROM ' + quoted_edge + ' VERSION AS OF ' + str(edge_version) + ' e1 '
        'LEFT JOIN ' + quoted_object + ' VERSION AS OF ' + str(object_version) + ' n1 '
        'ON n1.source_system=e1.source_system '
        'AND n1.type_id=e1.' + dst1_type + ' AND n1.id=e1.' + dst1_id + ' '
        'INNER JOIN ' + quoted_edge + ' VERSION AS OF ' + str(edge_version) + ' e2 '
        'ON e2.source_system=e1.source_system '
        'AND e2.rel_type_id=cast(:rel2 AS BIGINT) '
        'AND e2.' + src2_type + '=e1.' + dst1_type + ' '
        'AND e2.' + src2_id + '=e1.' + dst1_id + ' '
        'LEFT JOIN ' + quoted_object + ' VERSION AS OF ' + str(object_version) + ' n2 '
        'ON n2.source_system=e2.source_system '
        'AND n2.type_id=e2.' + dst2_type + ' AND n2.id=e2.' + dst2_id + ' '
        'WHERE e1.source_system=:source '
        'AND e1.rel_type_id=cast(:rel1 AS BIGINT) '
        'AND e1.' + src1_type + '=cast(:start_type AS BIGINT) '
        'AND e1.' + src1_id + '=cast(:start_id AS BIGINT) '
        'ORDER BY e1.rel_type_id ASC, e1.id ASC, e2.rel_type_id ASC, e2.id ASC '
        'LIMIT ' + str(work_limit + 1)
    )
    params = {
        'source': source,
        'rel1': str(s1.rel_type_id),
        'rel2': str(s2.rel_type_id),
        'start_type': str(start_type_id),
        'start_id': str(start_id),
    }
    return sql, params


def read_traverse(executor, backend, pins, vector, policy, *, publication_id,
                  object_table, edge_table, source, start_type_id, start_id,
                  steps, mode, context, supported_profiles, supported_revisions,
                  limit=100, work_limit=1000) -> TraverseResult:
    """Resolve and execute a bounded 1- or 2-hop native traversal before releasing custody.

    policy.bind_descriptor must independently bind original manifest custody to
    the trusted pin vector. policy.authorize_row must admit the start object,
    every traversed edge, and every reached object using the uniform immutable
    identity shape {'source_system', 'entity_kind', 'type_id', 'id'} (or None
    when the start object is absent) before any result is released. Hidden-row
    exclusion is not implemented: policy.authorize_row allows or refuses rather
    than suppressing hidden rows or hidden-endpoint edges. Neither callback has
    a permissive default.

    Open contract questions left undecided by this implementation:
    - WORK_LIMIT counts joined traversal output rows rather than intermediate
      per-hop candidates scanned before the join.
    - Entity and path ordering compares signed64 integer type_id/rel_type_id/id
      numerically rather than as lexicographic ASCII strings (CONTRACT-002).
    - RESULT_LIMIT truncates to limit rows with no continuation cursor.
    """
    if type(source) is not str or not source or '\x00' in source:
        raise ResolutionError('Explicit traversal source identity required')
    _check_signed64(start_type_id, 'Traversal start identity outside signed64 profile')
    _check_signed64(start_id, 'Traversal start identity outside signed64 profile')
    parsed_steps = _parse_steps(steps)
    if type(mode) is not str or mode not in ('nodes', 'paths'):
        raise ResolutionError('Traversal mode must be nodes or paths')
    if type(limit) is not int or not 1 <= limit <= _MAX_LIMIT:
        raise ResolutionError('Traversal limit must be an integer between 1 and 100')
    if type(work_limit) is not int or not 1 <= work_limit <= _MAX_WORK_LIMIT:
        raise ResolutionError('Traversal work_limit must be a bounded positive integer')
    if (object_table == edge_table
            or object_table not in vector.targets
            or edge_table not in vector.targets):
        raise ResolutionError('Distinct object and edge targets in complete pin vector required')
    profiles = tuple(supported_profiles)
    if (not profiles or len(set(profiles)) != len(profiles)
            or any(profile not in _LOOKUP_HASH_PROFILES for profile in profiles)):
        raise ResolutionError('Explicit qualified traversal carrier profiles required')

    quoted_object = quote_table_identifier(object_table)
    quoted_edge = quote_table_identifier(edge_table)

    with pins.hold(vector, context=context):
        resolved = resolve_publication(
            backend,
            publication_id,
            {t: pair[0] for t, pair in vector.targets.items()},
            context=context,
            supported_profiles=profiles,
            supported_revisions=supported_revisions,
        )
        profile = resolved.descriptor.profile
        if profile not in _LOOKUP_HASH_PROFILES:
            raise ResolutionError('Unsupported exact traversal carrier profile')
        if any(resolved.snapshots[t].version != pair[1] for t, pair in vector.targets.items()):
            raise ResolutionError('Publication does not match held original version vector')

        def bind():
            if policy.bind_descriptor(resolved.descriptor, vector, context) is not None:
                raise ResolutionError('Original descriptor/pin custody incomplete')

        def identity_check(table: str):
            rows = executor.query('DESCRIBE DETAIL ' + quote_table_identifier(table), {}).rows
            if len(rows) != 1 or rows[0].get('id') != resolved.snapshots[table].uuid:
                raise ResolutionError('Traversal target replaced')

        def close_checks():
            identity_check(object_table)
            identity_check(edge_table)
            if backend.validate_descriptor(resolved.descriptor, context) is not None:
                raise ResolutionError('Current publication admission expired')
            if backend.authorize(context, publication_id, tuple(vector.targets)) is not None:
                raise ResolutionError('Current read authority incomplete')
            bind()

        bind()
        identity_check(object_table)
        identity_check(edge_table)

        obj_version = resolved.snapshots[object_table].version
        edge_version = resolved.snapshots[edge_table].version
        start_row = _start_lookup(
            executor,
            quoted_object=quoted_object,
            version=obj_version,
            profile=profile,
            source=source,
            start_type_id=start_type_id,
            start_id=start_id,
        )
        if start_row is None:
            close_checks()
            if policy.authorize_row(resolved.descriptor, object_table, None, context) is not None:
                raise ResolutionError('Current traversal policy incomplete')
            result = TraverseResult(
                status='ok',
                code=None,
                rows=(),
                complete=True,
                publication_id=publication_id,
                source_progress=resolved.descriptor.source_progress,
            )
        else:
            start_identity = _identity_record(source, 'object', start_type_id, start_id)
            if policy.authorize_row(resolved.descriptor, object_table, start_identity, context) is not None:
                raise ResolutionError('Current traversal policy incomplete')
            sql, params = _traversal_query(
                quoted_object, obj_version, quoted_edge, edge_version,
                source=source, start_type_id=start_type_id, start_id=start_id,
                parsed_steps=parsed_steps, work_limit=work_limit,
            )
            raw_rows = executor.query(sql, params).rows
            if len(raw_rows) > work_limit:
                close_checks()
                result = TraverseResult(
                    status='incomplete',
                    code='WORK_LIMIT',
                    rows=(),
                    complete=False,
                    publication_id=publication_id,
                    source_progress=resolved.descriptor.source_progress,
                )
            else:
                seen_edge_sequences = set()
                seen_edges = {}
                seen_nodes = {}
                decoded_paths = []

                for item in raw_rows:
                    row = dict(item)
                    if row.get('e1_source_system') != source:
                        raise ResolutionError('Native traversal source mismatch')
                    e1_rel = _parse_signed64_text(row.get('e1_rel_type_id'), 'Invalid traversal edge type')
                    e1_id = _parse_signed64_text(row.get('e1_id'), 'Invalid traversal edge identity')
                    if e1_rel != parsed_steps[0].rel_type_id:
                        raise ResolutionError('Traversal edge relationship mismatch')
                    e1_dst_type = _parse_signed64_text(row.get('e1_dst_type'), 'Invalid traversal endpoint type')
                    e1_dst_id = _parse_signed64_text(row.get('e1_dst_id'), 'Invalid traversal endpoint identity')
                    if row.get('n1_type_id') is None or row.get('n1_id') is None:
                        raise ResolutionError('Typed graph endpoint absent from pinned publication')
                    n1_type = _parse_signed64_text(row.get('n1_type_id'), 'Invalid traversal node type')
                    n1_id = _parse_signed64_text(row.get('n1_id'), 'Invalid traversal node identity')
                    if (n1_type, n1_id) != (e1_dst_type, e1_dst_id):
                        raise ResolutionError('Traversal endpoint carrier mismatch')

                    e1_key = (source, 'edge', e1_rel, e1_id)
                    n1_key = (source, 'object', n1_type, n1_id)
                    e1_rec = _identity_record(*e1_key)
                    n1_rec = _identity_record(*n1_key)
                    seen_edges.setdefault(e1_key, e1_rec)
                    seen_nodes.setdefault(n1_key, n1_rec)

                    if len(parsed_steps) == 1:
                        edge_seq = (e1_key,)
                        if edge_seq in seen_edge_sequences:
                            raise ResolutionError('Ambiguous native traversal identity')
                        seen_edge_sequences.add(edge_seq)
                        decoded_paths.append((edge_seq, n1_key, (start_identity, n1_rec), (e1_rec,)))
                    else:
                        if row.get('e2_source_system') != source:
                            raise ResolutionError('Native traversal source mismatch')
                        e2_rel = _parse_signed64_text(row.get('e2_rel_type_id'), 'Invalid traversal edge type')
                        e2_id = _parse_signed64_text(row.get('e2_id'), 'Invalid traversal edge identity')
                        if e2_rel != parsed_steps[1].rel_type_id:
                            raise ResolutionError('Traversal edge relationship mismatch')
                        e2_dst_type = _parse_signed64_text(row.get('e2_dst_type'), 'Invalid traversal endpoint type')
                        e2_dst_id = _parse_signed64_text(row.get('e2_dst_id'), 'Invalid traversal endpoint identity')
                        if row.get('n2_type_id') is None or row.get('n2_id') is None:
                            raise ResolutionError('Typed graph endpoint absent from pinned publication')
                        n2_type = _parse_signed64_text(row.get('n2_type_id'), 'Invalid traversal node type')
                        n2_id = _parse_signed64_text(row.get('n2_id'), 'Invalid traversal node identity')
                        if (n2_type, n2_id) != (e2_dst_type, e2_dst_id):
                            raise ResolutionError('Traversal endpoint carrier mismatch')

                        e2_key = (source, 'edge', e2_rel, e2_id)
                        n2_key = (source, 'object', n2_type, n2_id)
                        e2_rec = _identity_record(*e2_key)
                        n2_rec = _identity_record(*n2_key)
                        seen_edges.setdefault(e2_key, e2_rec)
                        seen_nodes.setdefault(n2_key, n2_rec)

                        edge_seq = (e1_key, e2_key)
                        if edge_seq in seen_edge_sequences:
                            raise ResolutionError('Ambiguous native traversal identity')
                        seen_edge_sequences.add(edge_seq)
                        decoded_paths.append(
                            (edge_seq, n2_key, (start_identity, n1_rec, n2_rec), (e1_rec, e2_rec))
                        )

                for edge_key in sorted(seen_edges):
                    if policy.authorize_row(resolved.descriptor, edge_table, seen_edges[edge_key], context) is not None:
                        raise ResolutionError('Current traversal policy incomplete')
                for node_key in sorted(seen_nodes):
                    if policy.authorize_row(resolved.descriptor, object_table, seen_nodes[node_key], context) is not None:
                        raise ResolutionError('Current traversal policy incomplete')

                close_checks()

                if mode == 'nodes':
                    terminals = {}
                    for _edge_seq, terminal_key, nodes_tuple, _edges_tuple in decoded_paths:
                        terminals.setdefault(terminal_key, nodes_tuple[-1])
                    ordered = tuple(terminals[key] for key in sorted(terminals))
                else:
                    ordered = tuple(
                        MappingProxyType({'nodes': nodes_tuple, 'edges': edges_tuple})
                        for _edge_seq, _terminal_key, nodes_tuple, edges_tuple
                        in sorted(decoded_paths, key=lambda entry: entry[0])
                    )

                if len(ordered) > limit:
                    result = TraverseResult(
                        status='incomplete',
                        code='RESULT_LIMIT',
                        rows=ordered[:limit],
                        complete=False,
                        publication_id=publication_id,
                        source_progress=resolved.descriptor.source_progress,
                    )
                else:
                    result = TraverseResult(
                        status='ok',
                        code=None,
                        rows=ordered,
                        complete=True,
                        publication_id=publication_id,
                        source_progress=resolved.descriptor.source_progress,
                    )
    # Return only after the pin context's final custody/authorization checks.
    return result
