# SPDX-License-Identifier: MIT OR Apache-2.0
"""Pure bulk snapshot bootstrap planning under 2026-12-12 owner retention/tombstone rules.

Owner decisions recorded 2026-12-12 (PRD Q3 / Q10):
- Delete markers (tombstones) are kept without expiry.
- A deleted ID stays banned from reuse in this version.
- Each feed records its earliest readable point (`earliest_after`).
- A bulk reload older than what the feed still holds is refused (`RECOVERY_REQUIRED`)
  unless a new epoch is declared.
- Actual retention durations remain undecided (PRD Q10 / Q6).

Implementation choices (not owner decisions):
- Within the same epoch, a bulk reload older than published feed progress is also
  refused (`RECOVERY_REQUIRED`); a same-position reload preserves `earliest_after`
  without raising the floor, while a forward-jumping reload advances `earliest_after`
  to the skipped boundary.
- Existing tombstones are retained across declared new epochs and cannot be
  resurrected by snapshot rows.
"""
from dataclasses import dataclass
import hashlib
import json
import re
from types import MappingProxyType
from typing import Any, Mapping, Optional, Sequence, Tuple

from .apply import ApplyState, Change, EntityKey, EntityState

_SIGNED64_MIN = -(2**63)
_SIGNED64_MAX = 2**63 - 1
_CANONICAL_NONNEG_INT = re.compile(r'0|[1-9][0-9]*')

_OBJECT_REQUIRED = frozenset({
    'source_system', 'type_id', 'id', 'entity_version', 'schema_revision',
    'props_json', 'retained_json', 'source_feed', 'source_epoch', 'source_delivery_id',
})
_OBJECT_OPTIONAL = frozenset({'logical_key_json'})
_EDGE_REQUIRED = frozenset({
    'source_system', 'rel_type_id', 'id', 'source_type', 'source_id',
    'target_type', 'target_id', 'entity_version', 'schema_revision',
    'props_json', 'retained_json', 'source_feed', 'source_epoch', 'source_delivery_id',
})
_TOMBSTONE_REQUIRED = frozenset({
    'source_system', 'entity_kind', 'type_id', 'id', 'entity_version',
    'source_feed', 'source_epoch', 'source_delivery_id',
})


class BootstrapError(ValueError):
    """Refusal of a stale, expired, conflicting or malformed bulk bootstrap."""

    def __init__(self, message: str, *, code: str = 'RECOVERY_REQUIRED'):
        super().__init__(message)
        self.code = code


@dataclass(frozen=True)
class BootstrapResult:
    """Immutable planned state, feed progress, retention bounds and Delta rows."""
    state: ApplyState
    source_progress: Mapping[str, Mapping[str, str]]
    feed_retention: Mapping[str, Mapping[str, str]]
    object_rows: Tuple[Mapping[str, Any], ...]
    edge_rows: Tuple[Mapping[str, Any], ...]
    tombstone_rows: Tuple[Mapping[str, Any], ...]
    removed_keys: Tuple[EntityKey, ...]


def _check_nonempty_str(value: Any, message: str, *, code: str = 'INVALID_INPUT') -> str:
    if type(value) is not str or not value or '\x00' in value:
        raise BootstrapError(message, code=code)
    return value


def _check_signed64(value: Any, message: str) -> int:
    if type(value) is not int or not _SIGNED64_MIN <= value <= _SIGNED64_MAX:
        raise BootstrapError(message, code='INVALID_INPUT')
    return value


def _check_nonnegative_signed64(value: Any, message: str) -> int:
    if type(value) is not int or not 0 <= value <= _SIGNED64_MAX:
        raise BootstrapError(message, code='INVALID_INPUT')
    return value


def _parse_nonnegative_signed64_text(value: Any, message: str) -> int:
    if (type(value) is not str or len(value) > 19
            or not _CANONICAL_NONNEG_INT.fullmatch(value)):
        raise BootstrapError(message, code='INVALID_INPUT')
    parsed = int(value)
    if not 0 <= parsed <= _SIGNED64_MAX:
        raise BootstrapError(message, code='INVALID_INPUT')
    return parsed


def _strict_json_object(text: Any, message: str) -> dict:
    if type(text) is not str:
        raise BootstrapError(message, code='INVALID_INPUT')

    def pairs(items):
        out = {}
        for key, val in items:
            if key in out:
                raise BootstrapError('Duplicate JSON member in bootstrap carrier', code='INVALID_INPUT')
            out[key] = val
        return out

    def reject_constant(_token):
        raise BootstrapError('Non-finite JSON token in bootstrap carrier', code='INVALID_INPUT')

    try:
        parsed = json.loads(text, object_pairs_hook=pairs, parse_constant=reject_constant)
    except BootstrapError:
        raise
    except (ValueError, TypeError, RecursionError) as exc:
        raise BootstrapError(message, code='INVALID_INPUT') from exc
    if not isinstance(parsed, dict):
        raise BootstrapError(message, code='INVALID_INPUT')
    return parsed


def _parse_progress_entry(entry: Any, label: str) -> Tuple[str, str, str, int]:
    if not isinstance(entry, Mapping):
        raise BootstrapError(label + ' must be a mapping', code='INVALID_INPUT')
    keys = set(entry)
    if keys == {'epoch', 'position'}:
        pos_field = 'position'
    elif keys == {'epoch', 'cursor'}:
        pos_field = 'cursor'
    else:
        raise BootstrapError(label + ' requires exact epoch and position/cursor', code='INVALID_INPUT')
    epoch = _check_nonempty_str(entry['epoch'], label + ' epoch required')
    pos_text = entry[pos_field]
    pos_int = _parse_nonnegative_signed64_text(pos_text, label + ' position must be canonical nonnegative signed64')
    return epoch, pos_field, pos_text, pos_int


def _parse_retention_map(prior_retention: Optional[Mapping[str, Mapping[str, Any]]],
                         prior_progress: Mapping[str, Tuple[str, str, str, int]]) -> Mapping[str, Tuple[str, int]]:
    if prior_retention is None:
        return {}
    if not isinstance(prior_retention, Mapping):
        raise BootstrapError('prior_retention must be a mapping', code='INVALID_INPUT')
    parsed = {}
    for feed, entry in prior_retention.items():
        _check_nonempty_str(feed, 'Invalid prior_retention feed')
        if not isinstance(entry, Mapping) or set(entry) != {'epoch', 'earliest_after'}:
            raise BootstrapError('Invalid prior_retention entry shape', code='INVALID_INPUT')
        epoch = _check_nonempty_str(entry['epoch'], 'Invalid prior_retention epoch')
        floor = _parse_nonnegative_signed64_text(
            entry['earliest_after'], 'Invalid prior_retention earliest_after'
        )
        if feed in prior_progress and prior_progress[feed][0] != epoch:
            raise BootstrapError('prior_retention epoch mismatches prior_progress', code='RECOVERY_REQUIRED')
        parsed[feed] = (epoch, floor)
    return parsed


def _row_digest(row: Mapping[str, Any]) -> str:
    return hashlib.sha256(
        json.dumps(row, sort_keys=True, separators=(',', ':'), ensure_ascii=False).encode('utf-8')
    ).hexdigest()


def plan_bootstrap(
    prior: ApplyState,
    snapshot: Mapping[str, Any],
    *,
    prior_progress: Mapping[str, Mapping[str, Any]],
    prior_retention: Optional[Mapping[str, Mapping[str, Any]]] = None,
    schema_policy,
    declared_new_epochs: Optional[Mapping[str, Tuple[str, str]]] = None,
) -> BootstrapResult:
    """Validate and plan a bulk snapshot bootstrap against current state and retention.

    Refuses with `BootstrapError(..., code='RECOVERY_REQUIRED')` when:
    - a feed in the snapshot stays in the same epoch and its position is older than
      that feed's recorded readable lower bound (`earliest_after`) or published progress;
    - a feed changes epoch without an explicit `declared_new_epochs` entry matching
      `(prior_epoch, new_epoch)`;
    - any live entity in the snapshot attempts to reuse/resurrect a tombstoned ID;
    - any entity or tombstone version regresses or conflicts with prior state.

    Existing delete markers (`prior.tombstones`) are always kept without expiry.
    """
    if not isinstance(prior, ApplyState):
        raise BootstrapError('Trusted prior ApplyState required', code='INVALID_INPUT')
    if not isinstance(prior_progress, Mapping):
        raise BootstrapError('prior_progress mapping required', code='INVALID_INPUT')
    if not isinstance(snapshot, Mapping) or set(snapshot) != {
        'source_progress', 'object_current', 'edge_current', 'tombstone'
    }:
        raise BootstrapError('Complete closed bootstrap snapshot required', code='INVALID_INPUT')

    parsed_prior_progress = {}
    for feed, entry in prior_progress.items():
        _check_nonempty_str(feed, 'Invalid prior_progress feed')
        parsed_prior_progress[feed] = _parse_progress_entry(entry, 'prior_progress[' + feed + ']')

    parsed_prior_retention = _parse_retention_map(prior_retention, parsed_prior_progress)

    snap_progress_raw = snapshot['source_progress']
    if not isinstance(snap_progress_raw, Mapping) or not snap_progress_raw:
        raise BootstrapError('Bootstrap snapshot requires non-empty source_progress', code='INVALID_INPUT')
    parsed_snap_progress = {}
    for feed, entry in snap_progress_raw.items():
        _check_nonempty_str(feed, 'Invalid snapshot feed')
        parsed_snap_progress[feed] = _parse_progress_entry(entry, 'snapshot.source_progress[' + feed + ']')

    declared = {}
    if declared_new_epochs is not None:
        if not isinstance(declared_new_epochs, Mapping):
            raise BootstrapError('declared_new_epochs must be a mapping', code='INVALID_INPUT')
        for feed, transition in declared_new_epochs.items():
            _check_nonempty_str(feed, 'Invalid declared_new_epochs feed')
            if (not isinstance(transition, (tuple, list)) or len(transition) != 2):
                raise BootstrapError('declared_new_epochs entry must be (prior_epoch, new_epoch)', code='INVALID_INPUT')
            old_ep = _check_nonempty_str(transition[0], 'Invalid declared prior epoch')
            new_ep = _check_nonempty_str(transition[1], 'Invalid declared new epoch')
            if old_ep == new_ep:
                raise BootstrapError('Declared new epoch must differ from prior epoch', code='RECOVERY_REQUIRED')
            if feed not in parsed_snap_progress or feed not in parsed_prior_progress:
                raise BootstrapError('Declared new epoch requires an existing feed in snapshot', code='RECOVERY_REQUIRED')
            if parsed_prior_progress[feed][0] != old_ep or parsed_snap_progress[feed][0] != new_ep:
                raise BootstrapError('Declared new epoch transition does not match feed epochs', code='RECOVERY_REQUIRED')
            declared[feed] = (old_ep, new_ep)

    next_progress = {
        feed: MappingProxyType({'epoch': ep, field: text})
        for feed, (ep, field, text, _num) in parsed_prior_progress.items()
    }
    next_retention = {
        feed: MappingProxyType({'epoch': ep, 'earliest_after': str(floor)})
        for feed, (ep, floor) in parsed_prior_retention.items()
    }
    for feed, (ep, _field, _text, _num) in parsed_prior_progress.items():
        next_retention.setdefault(feed, MappingProxyType({'epoch': ep, 'earliest_after': '0'}))

    for feed, (snap_epoch, pos_field, snap_pos_text, snap_pos_int) in parsed_snap_progress.items():
        if feed in parsed_prior_progress:
            prev_epoch, _prev_field, _prev_text, prev_pos_int = parsed_prior_progress[feed]
            prev_floor = parsed_prior_retention[feed][1] if feed in parsed_prior_retention else 0
            if snap_epoch == prev_epoch:
                if feed in declared:
                    raise BootstrapError('Declared new epoch must differ from prior epoch', code='RECOVERY_REQUIRED')
                if snap_pos_int < prev_floor:
                    raise BootstrapError(
                        'Bulk bootstrap snapshot predates feed readable lower bound',
                        code='RECOVERY_REQUIRED',
                    )
                if snap_pos_int < prev_pos_int:
                    raise BootstrapError(
                        'Stale bulk bootstrap snapshot predates published feed progress',
                        code='RECOVERY_REQUIRED',
                    )
                next_floor = prev_floor if snap_pos_int == prev_pos_int else max(prev_floor, snap_pos_int)
                next_progress[feed] = MappingProxyType({'epoch': snap_epoch, pos_field: snap_pos_text})
                next_retention[feed] = MappingProxyType({
                    'epoch': snap_epoch,
                    'earliest_after': str(next_floor),
                })
            else:
                if feed not in declared:
                    raise BootstrapError(
                        'Bulk bootstrap epoch differs without declared new epoch',
                        code='RECOVERY_REQUIRED',
                    )
                next_progress[feed] = MappingProxyType({'epoch': snap_epoch, pos_field: snap_pos_text})
                next_retention[feed] = MappingProxyType({
                    'epoch': snap_epoch,
                    'earliest_after': snap_pos_text,
                })
        else:
            next_progress[feed] = MappingProxyType({'epoch': snap_epoch, pos_field: snap_pos_text})
            next_retention[feed] = MappingProxyType({
                'epoch': snap_epoch,
                'earliest_after': snap_pos_text,
            })

    for section in ('object_current', 'edge_current', 'tombstone'):
        if not isinstance(snapshot[section], Sequence) or isinstance(snapshot[section], (str, bytes)):
            raise BootstrapError('Bootstrap ' + section + ' must be a sequence', code='INVALID_INPUT')

    snap_objects = {}
    snap_object_rows = []
    for raw in snapshot['object_current']:
        if not isinstance(raw, Mapping):
            raise BootstrapError('Bootstrap object row must be a mapping', code='INVALID_INPUT')
        keys = set(raw)
        if not _OBJECT_REQUIRED.issubset(keys) or not keys.issubset(_OBJECT_REQUIRED | _OBJECT_OPTIONAL):
            raise BootstrapError('Bootstrap object row has missing or unknown fields', code='INVALID_INPUT')
        source = _check_nonempty_str(raw['source_system'], 'Invalid bootstrap object source_system')
        type_id = _check_signed64(raw['type_id'], 'Invalid bootstrap object type_id')
        entity_id = _check_signed64(raw['id'], 'Invalid bootstrap object id')
        version = _check_nonnegative_signed64(raw['entity_version'], 'Invalid bootstrap object entity_version')
        schema_rev = _check_nonempty_str(raw['schema_revision'], 'Invalid bootstrap object schema_revision')
        props_json = raw['props_json']
        retained_json = raw['retained_json']
        _strict_json_object(props_json, 'Invalid bootstrap object props_json')
        _strict_json_object(retained_json, 'Invalid bootstrap object retained_json')
        feed = _check_nonempty_str(raw['source_feed'], 'Invalid bootstrap object source_feed')
        epoch = _check_nonempty_str(raw['source_epoch'], 'Invalid bootstrap object source_epoch')
        delivery_id = _check_nonempty_str(raw['source_delivery_id'], 'Invalid bootstrap object source_delivery_id')
        if feed not in parsed_snap_progress or parsed_snap_progress[feed][0] != epoch:
            raise BootstrapError('Bootstrap object feed/epoch absent from snapshot source_progress', code='RECOVERY_REQUIRED')
        logical_key_json = raw.get('logical_key_json', '[]')
        if type(logical_key_json) is not str:
            raise BootstrapError('Invalid bootstrap object logical_key_json', code='INVALID_INPUT')

        key = EntityKey(source, 'object', type_id, entity_id)
        if key in snap_objects:
            raise BootstrapError('Duplicate object identity in bootstrap snapshot', code='INVALID_INPUT')
        entity = EntityState(key, version, schema_rev, props_json, retained_json, None)
        normalized = {
            'source_system': source,
            'type_id': type_id,
            'id': entity_id,
            'entity_version': version,
            'schema_revision': schema_rev,
            'props_json': props_json,
            'retained_json': retained_json,
            'logical_key_json': logical_key_json,
            'source_feed': feed,
            'source_epoch': epoch,
            'source_delivery_id': delivery_id,
        }
        change = Change(feed, epoch, delivery_id, _row_digest(normalized), 'create', entity)
        if schema_policy(change) is not None:
            raise BootstrapError('Schema admission policy did not complete', code='INVALID_INPUT')
        snap_objects[key] = (entity, normalized)
        snap_object_rows.append(MappingProxyType(normalized))

    snap_edges = {}
    snap_edge_rows = []
    for raw in snapshot['edge_current']:
        if not isinstance(raw, Mapping) or set(raw) != _EDGE_REQUIRED:
            raise BootstrapError('Bootstrap edge row requires exact fields', code='INVALID_INPUT')
        source = _check_nonempty_str(raw['source_system'], 'Invalid bootstrap edge source_system')
        rel_type_id = _check_signed64(raw['rel_type_id'], 'Invalid bootstrap edge rel_type_id')
        entity_id = _check_signed64(raw['id'], 'Invalid bootstrap edge id')
        source_type = _check_signed64(raw['source_type'], 'Invalid bootstrap edge source_type')
        source_id = _check_signed64(raw['source_id'], 'Invalid bootstrap edge source_id')
        target_type = _check_signed64(raw['target_type'], 'Invalid bootstrap edge target_type')
        target_id = _check_signed64(raw['target_id'], 'Invalid bootstrap edge target_id')
        version = _check_nonnegative_signed64(raw['entity_version'], 'Invalid bootstrap edge entity_version')
        schema_rev = _check_nonempty_str(raw['schema_revision'], 'Invalid bootstrap edge schema_revision')
        props_json = raw['props_json']
        retained_json = raw['retained_json']
        _strict_json_object(props_json, 'Invalid bootstrap edge props_json')
        _strict_json_object(retained_json, 'Invalid bootstrap edge retained_json')
        feed = _check_nonempty_str(raw['source_feed'], 'Invalid bootstrap edge source_feed')
        epoch = _check_nonempty_str(raw['source_epoch'], 'Invalid bootstrap edge source_epoch')
        delivery_id = _check_nonempty_str(raw['source_delivery_id'], 'Invalid bootstrap edge source_delivery_id')
        if feed not in parsed_snap_progress or parsed_snap_progress[feed][0] != epoch:
            raise BootstrapError('Bootstrap edge feed/epoch absent from snapshot source_progress', code='RECOVERY_REQUIRED')

        key = EntityKey(source, 'edge', rel_type_id, entity_id)
        if key in snap_edges:
            raise BootstrapError('Duplicate edge identity in bootstrap snapshot', code='INVALID_INPUT')
        endpoints = (
            EntityKey(source, 'object', source_type, source_id),
            EntityKey(source, 'object', target_type, target_id),
        )
        entity = EntityState(key, version, schema_rev, props_json, retained_json, endpoints)
        normalized = {
            'source_system': source,
            'rel_type_id': rel_type_id,
            'id': entity_id,
            'source_type': source_type,
            'source_id': source_id,
            'target_type': target_type,
            'target_id': target_id,
            'entity_version': version,
            'schema_revision': schema_rev,
            'props_json': props_json,
            'retained_json': retained_json,
            'source_feed': feed,
            'source_epoch': epoch,
            'source_delivery_id': delivery_id,
        }
        change = Change(feed, epoch, delivery_id, _row_digest(normalized), 'create', entity)
        if schema_policy(change) is not None:
            raise BootstrapError('Schema admission policy did not complete', code='INVALID_INPUT')
        snap_edges[key] = (entity, normalized)
        snap_edge_rows.append(MappingProxyType(normalized))

    snap_tombstones = {}
    for raw in snapshot['tombstone']:
        if not isinstance(raw, Mapping) or set(raw) != _TOMBSTONE_REQUIRED:
            raise BootstrapError('Bootstrap tombstone row requires exact fields', code='INVALID_INPUT')
        source = _check_nonempty_str(raw['source_system'], 'Invalid bootstrap tombstone source_system')
        kind = raw['entity_kind']
        if type(kind) is not str or kind not in ('object', 'edge'):
            raise BootstrapError('Invalid bootstrap tombstone entity_kind', code='INVALID_INPUT')
        type_id = _check_signed64(raw['type_id'], 'Invalid bootstrap tombstone type_id')
        entity_id = _check_signed64(raw['id'], 'Invalid bootstrap tombstone id')
        version = _check_nonnegative_signed64(raw['entity_version'], 'Invalid bootstrap tombstone entity_version')
        feed = _check_nonempty_str(raw['source_feed'], 'Invalid bootstrap tombstone source_feed')
        epoch = _check_nonempty_str(raw['source_epoch'], 'Invalid bootstrap tombstone source_epoch')
        delivery_id = _check_nonempty_str(raw['source_delivery_id'], 'Invalid bootstrap tombstone source_delivery_id')
        if feed not in parsed_snap_progress or parsed_snap_progress[feed][0] != epoch:
            raise BootstrapError('Bootstrap tombstone feed/epoch absent from snapshot source_progress', code='RECOVERY_REQUIRED')

        key = EntityKey(source, kind, type_id, entity_id)
        if key in snap_tombstones:
            raise BootstrapError('Duplicate tombstone identity in bootstrap snapshot', code='INVALID_INPUT')
        if key in snap_objects or key in snap_edges:
            raise BootstrapError('Bootstrap entity cannot be both live and tombstoned', code='RECOVERY_REQUIRED')
        normalized = {
            'source_system': source,
            'entity_kind': kind,
            'type_id': type_id,
            'id': entity_id,
            'entity_version': version,
            'source_feed': feed,
            'source_epoch': epoch,
            'source_delivery_id': delivery_id,
        }
        endpoints = (
            (EntityKey(source, 'object', 0, 0), EntityKey(source, 'object', 0, 0))
            if kind == 'edge' else None
        )
        tomb_entity = EntityState(key, version, 'bootstrap-tombstone', '{}', '{}', endpoints)
        tomb_change = Change(feed, epoch, delivery_id, _row_digest(normalized), 'delete', tomb_entity)
        snap_tombstones[key] = (tomb_change, normalized)

    # Delete markers are kept without expiry and deleted IDs stay banned from reuse.
    tombstones = dict(prior.tombstones)
    current = dict(prior.current)
    new_tombstone_rows = []
    removed_keys = []

    for key in tuple(snap_objects) + tuple(snap_edges):
        if key in tombstones:
            raise BootstrapError(
                'Bulk bootstrap cannot resurrect tombstoned entity identity',
                code='RECOVERY_REQUIRED',
            )

    for key, (tomb_change, normalized) in snap_tombstones.items():
        if key in tombstones:
            existing_version = tombstones[key].state.version
            if tomb_change.state.version < existing_version:
                raise BootstrapError(
                    'Bulk bootstrap cannot regress tombstone version',
                    code='RECOVERY_REQUIRED',
                )
            if tomb_change.state.version > existing_version:
                tombstones[key] = tomb_change
                new_tombstone_rows.append(MappingProxyType(normalized))
        else:
            if key in current:
                if tomb_change.state.version <= current[key].version:
                    raise BootstrapError(
                        'Bulk bootstrap tombstone version must exceed live entity version',
                        code='RECOVERY_REQUIRED',
                    )
                del current[key]
                removed_keys.append(key)
            tombstones[key] = tomb_change
            new_tombstone_rows.append(MappingProxyType(normalized))

    for key, (entity, _normalized) in snap_objects.items():
        if key in current:
            prev = current[key]
            if entity.version < prev.version:
                raise BootstrapError('Bulk bootstrap cannot regress entity version', code='RECOVERY_REQUIRED')
            if entity.version == prev.version and entity != prev:
                raise BootstrapError('Bulk bootstrap conflicts with existing entity version', code='RECOVERY_REQUIRED')
        current[key] = entity

    for key, (entity, _normalized) in snap_edges.items():
        if key in current:
            prev = current[key]
            if entity.version < prev.version:
                raise BootstrapError('Bulk bootstrap cannot regress entity version', code='RECOVERY_REQUIRED')
            if entity.version == prev.version and entity != prev:
                raise BootstrapError('Bulk bootstrap conflicts with existing entity version', code='RECOVERY_REQUIRED')
        current[key] = entity

    for entity in current.values():
        if entity.key.kind == 'edge' and any(endpoint not in current for endpoint in entity.endpoints):
            raise BootstrapError('Dangling typed endpoint at completed bootstrap', code='ENDPOINT_INVALID')

    next_state = ApplyState(
        MappingProxyType(current),
        prior.history,
        MappingProxyType(tombstones),
        prior.deliveries,
    )
    return BootstrapResult(
        state=next_state,
        source_progress=MappingProxyType(next_progress),
        feed_retention=MappingProxyType(next_retention),
        object_rows=tuple(snap_object_rows),
        edge_rows=tuple(snap_edge_rows),
        tombstone_rows=tuple(new_tombstone_rows),
        removed_keys=tuple(sorted(removed_keys)),
    )
