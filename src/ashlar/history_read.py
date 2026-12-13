# SPDX-License-Identifier: MIT OR Apache-2.0
"""Resolver-bound historical entity reads and feed changes-since reads under pin custody.

Owner decisions recorded 2026-12-12 (PRD Q3 / Q10):
- History and changes reads use the reader's current permissions at read time
  (no historical access rules).
- Each feed records its earliest readable point; actual retention periods remain
  undecided (PRD Q10 / Q6).

Implementation choices (not owner decisions):
- Per-feed readable lower bounds are stored as `earliest_after` per feed/epoch in
  `validation_report.feed_retention`.
- Current read policy may monotonically tighten (raise) `earliest_after` without
  mutating the immutable publication, and never lowers it below the manifest bound.
- For `read_history`, a position-less history row, a row at or below `earliest_after`,
  or an absent row when any feed has `earliest_after > 0` returns
  `recovery_required`/`HISTORY_EXPIRED`.

Open contract questions left undecided here (PRD Q3 / Q9 / Q11):
- Late events, snapshot visibility, lists, counts, work-limit accounting, waiting,
  hidden-row suppression, and continuation cursors remain open.
- `policy.authorize_row` allows (returning None) or refuses (raising or returning
  non-None) using current permissions rather than silently suppressing hidden rows.
- WORK_LIMIT accounting (CONTRACT-002 vs this implementation): `read_changes`
  currently compares `work_limit` against matched rows with `position > after`
  after scanning rows for `(feed, epoch)` rather than capping total candidate items
  examined before filtering as specified in CONTRACT-002; `read_history` validates
  `work_limit` as a bounded parameter while executing a `LIMIT 2` point lookup.
"""
import base64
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
_CANONICAL_NONNEG_INT = re.compile(r'0|[1-9][0-9]*')
_HEX64 = re.compile(r'[0-9a-f]{64}')
_SUPPORTED_PROFILES = frozenset({
    'ashlar-delta/0.3',
    'ashlar-delta/0.4-xxhash64',
})
_MAX_LIMIT = 100
_MAX_WORK_LIMIT = 1_000_000


@dataclass(frozen=True)
class HistoryResult:
    """Immutable history or changes-since read response aligned with CONTRACT-002."""
    status: str
    code: Optional[str]
    rows: Tuple[Mapping[str, Any], ...]
    complete: bool
    publication_id: str
    source_progress: Mapping[str, Any]


def _check_nonempty_str(value: Any, message: str) -> str:
    if type(value) is not str or not value or '\x00' in value:
        raise ResolutionError(message)
    return value


def _check_signed64(value: Any, message: str) -> int:
    if type(value) is not int or not _SIGNED64_MIN <= value <= _SIGNED64_MAX:
        raise ResolutionError(message)
    return value


def _check_nonnegative_signed64(value: Any, message: str) -> int:
    if type(value) is not int or not 0 <= value <= _SIGNED64_MAX:
        raise ResolutionError(message)
    return value


def _parse_nonnegative_signed64_text(value: Any, message: str) -> int:
    if (type(value) is not str or len(value) > 19
            or not _CANONICAL_NONNEG_INT.fullmatch(value)):
        raise ResolutionError(message)
    parsed = int(value)
    if not 0 <= parsed <= _SIGNED64_MAX:
        raise ResolutionError(message)
    return parsed


def _strict_json_object(text: Any, message: str) -> dict:
    if type(text) is not str:
        raise ResolutionError(message)

    def pairs(items):
        out = {}
        for key, val in items:
            if key in out:
                raise ResolutionError('Duplicate JSON member in history carrier')
            out[key] = val
        return out

    def reject_constant(_token):
        raise ResolutionError('Non-finite JSON token in history carrier')

    try:
        parsed = json.loads(text, object_pairs_hook=pairs, parse_constant=reject_constant)
    except ResolutionError:
        raise
    except (ValueError, TypeError, RecursionError) as exc:
        raise ResolutionError(message) from exc
    if not isinstance(parsed, dict):
        raise ResolutionError(message)
    return parsed


def _identity_record(source: str, kind: str, type_id: int, entity_id: int) -> Mapping[str, Any]:
    return MappingProxyType({
        'source_system': source,
        'entity_kind': kind,
        'type_id': type_id,
        'id': entity_id,
    })


def parse_history_identity(
    raw_row: Mapping[str, Any]
) -> Tuple[dict, Mapping[str, Any], Optional[Tuple[Mapping[str, Any], ...]]]:
    """Parse change_json identity and edge endpoints for visibility checks before payload checks."""
    change = _strict_json_object(raw_row.get('change_json'), 'Invalid history change_json')
    state = change.get('state')
    if not isinstance(state, dict):
        raise ResolutionError('Invalid history state object')
    key = state.get('key')
    if not isinstance(key, dict) or set(key) != {'source', 'kind', 'type_id', 'id'}:
        raise ResolutionError('Invalid history entity identity')
    source = _check_nonempty_str(key['source'], 'Invalid history entity source')
    kind = key['kind']
    if type(kind) is not str or kind not in ('object', 'edge'):
        raise ResolutionError('Invalid history entity kind')
    type_id = _check_signed64(key['type_id'], 'Invalid history entity type_id')
    entity_id = _check_signed64(key['id'], 'Invalid history entity id')
    ident = _identity_record(source, kind, type_id, entity_id)

    raw_endpoints = state.get('endpoints')
    if kind == 'object':
        if raw_endpoints is not None:
            raise ResolutionError('Object history entry cannot carry endpoints')
        endpoints = None
    else:
        if not isinstance(raw_endpoints, list) or len(raw_endpoints) != 2:
            raise ResolutionError('Edge history entry requires two endpoints')
        parsed_endpoints = []
        for ep in raw_endpoints:
            if not isinstance(ep, dict) or set(ep) != {'source', 'kind', 'type_id', 'id'}:
                raise ResolutionError('Invalid edge history endpoint')
            if ep['source'] != source or ep['kind'] != 'object':
                raise ResolutionError('Invalid edge history endpoint authority')
            ep_type = _check_signed64(ep['type_id'], 'Invalid edge history endpoint type_id')
            ep_id = _check_signed64(ep['id'], 'Invalid edge history endpoint id')
            parsed_endpoints.append(_identity_record(source, 'object', ep_type, ep_id))
        endpoints = tuple(parsed_endpoints)
    return change, ident, endpoints


def decode_history_row(
    raw_row: Mapping[str, Any],
    *,
    require_position: bool,
    change: Optional[dict] = None,
    ident: Optional[Mapping[str, Any]] = None,
    endpoints: Optional[Tuple[Mapping[str, Any], ...]] = None,
    redact_json_fn=None,
) -> Mapping[str, Any]:
    """Validate and decode one whole_source_history row, with optional JSON redaction."""
    row = dict(raw_row)
    feed = _check_nonempty_str(row.get('feed'), 'Invalid history row feed')
    epoch = _check_nonempty_str(row.get('epoch'), 'Invalid history row epoch')
    delivery_id = _check_nonempty_str(row.get('delivery_id'), 'Invalid history row delivery_id')
    digest = row.get('digest')
    if type(digest) is not str or not _HEX64.fullmatch(digest):
        raise ResolutionError('Invalid history row digest')
    raw_base64 = row.get('raw_base64')
    if type(raw_base64) is not str or not raw_base64:
        raise ResolutionError('Invalid history row raw_base64')
    try:
        raw_bytes = base64.b64decode(raw_base64, validate=True)
    except Exception as exc:
        raise ResolutionError('Invalid history row base64 payload') from exc
    if hashlib.sha256(raw_bytes).hexdigest() != digest:
        raise ResolutionError('History raw payload digest mismatch')

    if change is None or ident is None:
        change, ident, endpoints = parse_history_identity(row)
    if (change.get('feed') != feed
            or change.get('epoch') != epoch
            or change.get('delivery_id') != delivery_id
            or change.get('raw_digest') != digest):
        raise ResolutionError('History change_json custody mismatch')
    operation = change.get('operation')
    if type(operation) is not str or operation not in ('create', 'replace', 'delete'):
        raise ResolutionError('Invalid history operation')

    position = change.get('position')
    if position is None:
        if require_position:
            raise ResolutionError('History entry missing canonical feed position')
    else:
        _parse_nonnegative_signed64_text(position, 'Invalid history feed position')

    state = change['state']
    version = _check_nonnegative_signed64(state.get('version'), 'Invalid history entity version')
    schema_revision = _check_nonempty_str(state.get('schema_revision'), 'Invalid history schema_revision')
    props_json = state.get('props_json')
    retained_json = state.get('retained_json')
    props_dict = _strict_json_object(props_json, 'Invalid history props_json')
    retained_dict = _strict_json_object(retained_json, 'Invalid history retained_json')
    if redact_json_fn is not None:
        props_json = redact_json_fn(props_json, props_dict)
        retained_json = redact_json_fn(retained_json, retained_dict)

    return MappingProxyType({
        'feed': feed,
        'epoch': epoch,
        'position': position,
        'delivery_id': delivery_id,
        'operation': operation,
        'identity': ident,
        'entity_version': version,
        'schema_revision': schema_revision,
        'props_json': props_json,
        'retained_json': retained_json,
        'endpoints': endpoints,
    })


def _decode_history_row(raw_row: Mapping[str, Any], *, require_position: bool) -> Mapping[str, Any]:
    return decode_history_row(raw_row, require_position=require_position)


def validate_manifest_feed_retention(descriptor) -> Mapping[str, Tuple[str, int]]:
    report = descriptor.validation_report
    raw = report.get('feed_retention')
    if raw is None:
        return {}
    if not isinstance(raw, Mapping):
        raise ResolutionError('Invalid manifest feed_retention structure')
    progress = descriptor.source_progress
    parsed = {}
    for feed, entry in raw.items():
        _check_nonempty_str(feed, 'Invalid feed_retention feed name')
        if not isinstance(entry, Mapping) or set(entry) != {'epoch', 'earliest_after'}:
            raise ResolutionError('Invalid feed_retention entry shape')
        epoch = _check_nonempty_str(entry['epoch'], 'Invalid feed_retention epoch')
        floor = _parse_nonnegative_signed64_text(
            entry['earliest_after'], 'Invalid feed_retention earliest_after position'
        )
        if isinstance(progress, Mapping) and feed in progress:
            prog_entry = progress[feed]
            if not isinstance(prog_entry, Mapping) or prog_entry.get('epoch') != epoch:
                raise ResolutionError('Manifest feed_retention epoch mismatches source_progress')
        parsed[feed] = (epoch, floor)
    return parsed


def _validate_manifest_feed_retention(descriptor) -> Mapping[str, Tuple[str, int]]:
    return validate_manifest_feed_retention(descriptor)


def effective_earliest_after(descriptor, retention_map: Mapping[str, Tuple[str, int]],
                             policy, feed: str, epoch: str, context: Any) -> int:
    manifest_floor = 0
    if feed in retention_map:
        recorded_epoch, recorded_floor = retention_map[feed]
        if recorded_epoch != epoch:
            raise ResolutionError('Manifest feed_retention epoch mismatch')
        manifest_floor = recorded_floor
    policy_floor = 0
    hook = getattr(policy, 'feed_earliest_after', None)
    if hook is not None:
        if not callable(hook):
            raise ResolutionError('Invalid policy feed_earliest_after hook')
        override = hook(descriptor, feed, epoch, context)
        if override is not None:
            policy_floor = _parse_nonnegative_signed64_text(
                override, 'Invalid policy earliest_after position'
            )
    # Current policy may tighten (raise) the lower bound, never loosen below manifest.
    return max(manifest_floor, policy_floor)


def _effective_earliest_after(descriptor, retention_map: Mapping[str, Tuple[str, int]],
                              policy, feed: str, epoch: str, context: Any) -> int:
    return effective_earliest_after(descriptor, retention_map, policy, feed, epoch, context)


def _validate_common_args(*, history_table: str, vector, supported_profiles: Sequence[str],
                          limit: int, work_limit: int) -> Tuple[str, ...]:
    if type(limit) is not int or not 1 <= limit <= _MAX_LIMIT:
        raise ResolutionError('History read limit must be an integer between 1 and 100')
    if type(work_limit) is not int or not 1 <= work_limit <= _MAX_WORK_LIMIT:
        raise ResolutionError('History read work_limit must be a bounded positive integer')
    if history_table not in vector.targets:
        raise ResolutionError('History target absent from complete pin vector')
    profiles = tuple(supported_profiles)
    if (not profiles or len(set(profiles)) != len(profiles)
            or any(profile not in _SUPPORTED_PROFILES for profile in profiles)):
        raise ResolutionError('Explicit qualified history carrier profiles required')
    return profiles


def read_history(executor, backend, pins, vector, policy, *, publication_id,
                 history_table, source, kind, type_id, entity_id, entity_version,
                 context, supported_profiles, supported_revisions,
                 limit=100, work_limit=1000) -> HistoryResult:
    """Resolve and point-read one historical entity version from whole_source_history.

    Uses the reader's current permissions (`backend.authorize`, `policy.bind_descriptor`,
    `policy.authorize_row`); no historical access rules are applied (2026-12-12 owner
    decision, PRD Q3). As an implementation choice, position-less history rows, rows at
    or below the feed's effective `earliest_after`, and unprovably absent rows when
    `earliest_after > 0` return `recovery_required`/`HISTORY_EXPIRED`. `work_limit` is
    validated as a bounded parameter while the point lookup executes with `LIMIT 2`.
    """
    _check_nonempty_str(source, 'Explicit history source identity required')
    if type(kind) is not str or kind not in ('object', 'edge'):
        raise ResolutionError('Explicit history entity kind required')
    _check_signed64(type_id, 'History entity type_id outside signed64 profile')
    _check_signed64(entity_id, 'History entity id outside signed64 profile')
    _check_nonnegative_signed64(entity_version, 'History entity_version outside nonnegative signed64 profile')
    profiles = _validate_common_args(
        history_table=history_table,
        vector=vector,
        supported_profiles=supported_profiles,
        limit=limit,
        work_limit=work_limit,
    )
    quoted_history = quote_table_identifier(history_table)

    with pins.hold(vector, context=context):
        resolved = resolve_publication(
            backend,
            publication_id,
            {t: pair[0] for t, pair in vector.targets.items()},
            context=context,
            supported_profiles=profiles,
            supported_revisions=supported_revisions,
        )
        if resolved.descriptor.profile not in _SUPPORTED_PROFILES:
            raise ResolutionError('Unsupported exact history carrier profile')
        if any(resolved.snapshots[t].version != pair[1] for t, pair in vector.targets.items()):
            raise ResolutionError('Publication does not match held original version vector')

        def bind():
            if policy.bind_descriptor(resolved.descriptor, vector, context) is not None:
                raise ResolutionError('Original descriptor/pin custody incomplete')

        def identity_check():
            rows = executor.query('DESCRIBE DETAIL ' + quoted_history, {}).rows
            if len(rows) != 1 or rows[0].get('id') != resolved.snapshots[history_table].uuid:
                raise ResolutionError('History target replaced')

        def close_checks():
            identity_check()
            if backend.validate_descriptor(resolved.descriptor, context) is not None:
                raise ResolutionError('Current publication admission expired')
            if backend.authorize(context, publication_id, tuple(vector.targets)) is not None:
                raise ResolutionError('Current read authority incomplete')
            bind()

        bind()
        retention_map = _validate_manifest_feed_retention(resolved.descriptor)
        identity_check()

        history_version = resolved.snapshots[history_table].version
        sql = (
            'SELECT feed,epoch,delivery_id,digest,change_json,raw_base64 '
            'FROM ' + quoted_history + ' VERSION AS OF ' + str(history_version) + ' '
            "WHERE get_json_object(change_json,'$.state.key.source')=:source "
            "AND get_json_object(change_json,'$.state.key.kind')=:kind "
            "AND get_json_object(change_json,'$.state.key.type_id')=:type_id "
            "AND get_json_object(change_json,'$.state.key.id')=:entity_id "
            "AND get_json_object(change_json,'$.state.version')=:entity_version "
            'LIMIT 2'
        )
        params = {
            'source': source,
            'kind': kind,
            'type_id': str(type_id),
            'entity_id': str(entity_id),
            'entity_version': str(entity_version),
        }
        raw_rows = executor.query(sql, params).rows
        if len(raw_rows) > 1:
            raise ResolutionError('Ambiguous native history entry')

        if not raw_rows:
            progress = resolved.descriptor.source_progress
            expired = False
            if isinstance(progress, Mapping):
                for feed_name, entry in progress.items():
                    if isinstance(entry, Mapping) and type(entry.get('epoch')) is str and entry['epoch']:
                        floor = _effective_earliest_after(
                            resolved.descriptor, retention_map, policy,
                            feed_name, entry['epoch'], context,
                        )
                        if floor > 0:
                            expired = True
                            break
            if expired:
                close_checks()
                result = HistoryResult(
                    status='recovery_required',
                    code='HISTORY_EXPIRED',
                    rows=(),
                    complete=False,
                    publication_id=publication_id,
                    source_progress=resolved.descriptor.source_progress,
                )
            else:
                if policy.authorize_row(resolved.descriptor, history_table, None, context) is not None:
                    raise ResolutionError('Current history policy incomplete')
                close_checks()
                result = HistoryResult(
                    status='ok',
                    code=None,
                    rows=(),
                    complete=True,
                    publication_id=publication_id,
                    source_progress=resolved.descriptor.source_progress,
                )
        else:
            decoded = _decode_history_row(raw_rows[0], require_position=False)
            ident = decoded['identity']
            if (ident['source_system'] != source
                    or ident['entity_kind'] != kind
                    or ident['type_id'] != type_id
                    or ident['id'] != entity_id
                    or decoded['entity_version'] != entity_version):
                raise ResolutionError('Native history identity carrier mismatch')

            floor = _effective_earliest_after(
                resolved.descriptor, retention_map, policy,
                decoded['feed'], decoded['epoch'], context,
            )
            if decoded['position'] is None or int(decoded['position']) <= floor:
                close_checks()
                result = HistoryResult(
                    status='recovery_required',
                    code='HISTORY_EXPIRED',
                    rows=(),
                    complete=False,
                    publication_id=publication_id,
                    source_progress=resolved.descriptor.source_progress,
                )
            else:
                if policy.authorize_row(resolved.descriptor, history_table, decoded, context) is not None:
                    raise ResolutionError('Current history policy incomplete')
                close_checks()
                result = HistoryResult(
                    status='ok',
                    code=None,
                    rows=(decoded,),
                    complete=True,
                    publication_id=publication_id,
                    source_progress=resolved.descriptor.source_progress,
                )
    # Return only after the pin context's final custody/authorization checks.
    return result


def read_changes(executor, backend, pins, vector, policy, *, publication_id,
                 history_table, feed, epoch, after, context,
                 supported_profiles, supported_revisions,
                 limit=100, work_limit=1000) -> HistoryResult:
    """Resolve and read bounded logical history strictly after a feed position.

    Uses the reader's current permissions (`backend.authorize`, `policy.bind_descriptor`,
    `policy.authorize_row`); no historical access rules are applied (2026-12-12 owner
    decision, PRD Q3). Compares `after` against the feed's effective `earliest_after`
    lower bound (inclusive) and returns `recovery_required`/`HISTORY_EXPIRED` when
    `after < earliest_after`.

    Note on `work_limit` (PRD Q11): unlike CONTRACT-002's candidate-item scan budget,
    this implementation currently compares `work_limit` against matched entries with
    `position > after` after scanning rows for `(feed, epoch)`.
    """
    _check_nonempty_str(feed, 'Explicit changes feed identity required')
    _check_nonempty_str(epoch, 'Explicit changes epoch identity required')
    after_int = _parse_nonnegative_signed64_text(after, 'Explicit canonical nonnegative changes after position required')
    profiles = _validate_common_args(
        history_table=history_table,
        vector=vector,
        supported_profiles=supported_profiles,
        limit=limit,
        work_limit=work_limit,
    )
    quoted_history = quote_table_identifier(history_table)

    with pins.hold(vector, context=context):
        resolved = resolve_publication(
            backend,
            publication_id,
            {t: pair[0] for t, pair in vector.targets.items()},
            context=context,
            supported_profiles=profiles,
            supported_revisions=supported_revisions,
        )
        if resolved.descriptor.profile not in _SUPPORTED_PROFILES:
            raise ResolutionError('Unsupported exact changes carrier profile')
        if any(resolved.snapshots[t].version != pair[1] for t, pair in vector.targets.items()):
            raise ResolutionError('Publication does not match held original version vector')

        def bind():
            if policy.bind_descriptor(resolved.descriptor, vector, context) is not None:
                raise ResolutionError('Original descriptor/pin custody incomplete')

        def identity_check():
            rows = executor.query('DESCRIBE DETAIL ' + quoted_history, {}).rows
            if len(rows) != 1 or rows[0].get('id') != resolved.snapshots[history_table].uuid:
                raise ResolutionError('History target replaced')

        def close_checks():
            identity_check()
            if backend.validate_descriptor(resolved.descriptor, context) is not None:
                raise ResolutionError('Current publication admission expired')
            if backend.authorize(context, publication_id, tuple(vector.targets)) is not None:
                raise ResolutionError('Current read authority incomplete')
            bind()

        bind()
        retention_map = _validate_manifest_feed_retention(resolved.descriptor)
        identity_check()

        progress = resolved.descriptor.source_progress
        feed_progress = progress.get(feed) if isinstance(progress, Mapping) else None
        if not isinstance(feed_progress, Mapping) or feed_progress.get('epoch') != epoch:
            close_checks()
            result = HistoryResult(
                status='recovery_required',
                code='PROGRESS_INCOMPARABLE',
                rows=(),
                complete=False,
                publication_id=publication_id,
                source_progress=resolved.descriptor.source_progress,
            )
        else:
            pub_pos_raw = feed_progress.get('position')
            pub_pos_int = None
            if pub_pos_raw is not None:
                pub_pos_int = _parse_nonnegative_signed64_text(
                    pub_pos_raw, 'Invalid publication feed position'
                )
            floor = _effective_earliest_after(
                resolved.descriptor, retention_map, policy, feed, epoch, context,
            )
            if after_int < floor:
                close_checks()
                result = HistoryResult(
                    status='recovery_required',
                    code='HISTORY_EXPIRED',
                    rows=(),
                    complete=False,
                    publication_id=publication_id,
                    source_progress=resolved.descriptor.source_progress,
                )
            else:
                history_version = resolved.snapshots[history_table].version
                sql = (
                    'SELECT feed,epoch,delivery_id,digest,change_json,raw_base64 '
                    'FROM ' + quoted_history + ' VERSION AS OF ' + str(history_version) + ' '
                    'WHERE feed=:feed AND epoch=:epoch'
                )
                raw_rows = executor.query(sql, {'feed': feed, 'epoch': epoch}).rows
                seen_deliveries = set()
                seen_versions = set()
                matched = []
                for item in raw_rows:
                    decoded = _decode_history_row(item, require_position=True)
                    if decoded['feed'] != feed or decoded['epoch'] != epoch:
                        raise ResolutionError('Native changes feed/epoch mismatch')
                    dkey = (decoded['feed'], decoded['epoch'], decoded['delivery_id'])
                    if dkey in seen_deliveries:
                        raise ResolutionError('Duplicate delivery in native history')
                    seen_deliveries.add(dkey)
                    ident = decoded['identity']
                    vkey = (
                        ident['source_system'],
                        ident['entity_kind'],
                        ident['type_id'],
                        ident['id'],
                        decoded['entity_version'],
                    )
                    if vkey in seen_versions:
                        raise ResolutionError('Duplicate entity version in native history')
                    seen_versions.add(vkey)
                    pos_int = int(decoded['position'])
                    if pub_pos_int is not None and pos_int > pub_pos_int:
                        raise ResolutionError('History position exceeds published feed progress')
                    if pos_int > after_int:
                        matched.append((pos_int, decoded))

                if len(matched) > work_limit:
                    close_checks()
                    result = HistoryResult(
                        status='incomplete',
                        code='WORK_LIMIT',
                        rows=(),
                        complete=False,
                        publication_id=publication_id,
                        source_progress=resolved.descriptor.source_progress,
                    )
                else:
                    matched.sort(key=lambda pair: (
                        pair[0],
                        pair[1]['identity']['entity_kind'],
                        pair[1]['identity']['source_system'],
                        pair[1]['identity']['type_id'],
                        pair[1]['identity']['id'],
                        pair[1]['entity_version'],
                        pair[1]['delivery_id'],
                    ))
                    ordered = tuple(pair[1] for pair in matched)
                    if not ordered:
                        if policy.authorize_row(resolved.descriptor, history_table, None, context) is not None:
                            raise ResolutionError('Current changes policy incomplete')
                    else:
                        for entry in ordered:
                            if policy.authorize_row(resolved.descriptor, history_table, entry, context) is not None:
                                raise ResolutionError('Current changes policy incomplete')
                    close_checks()
                    if len(ordered) > limit:
                        result = HistoryResult(
                            status='incomplete',
                            code='RESULT_LIMIT',
                            rows=ordered[:limit],
                            complete=False,
                            publication_id=publication_id,
                            source_progress=resolved.descriptor.source_progress,
                        )
                    else:
                        result = HistoryResult(
                            status='ok',
                            code=None,
                            rows=ordered,
                            complete=True,
                            publication_id=publication_id,
                            source_progress=resolved.descriptor.source_progress,
                        )
    # Return only after the pin context's final custody/authorization checks.
    return result
