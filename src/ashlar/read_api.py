# SPDX-License-Identifier: MIT OR Apache-2.0
"""Resolver-bound native consumer read API (CONTRACT-002) under pin custody.

Implements the 2026-12-12 owner-accepted native read boundary (PRD Q11):
- Bounded `lookup`, `list`, `traverse`, `count` (including related-property
  distinct-start count), `history`, and `changes` under one immutable complete
  publication and active pin custody.
- Explicit `RESULT_LIMIT` and `WORK_LIMIT` caps: oversized results are cut off
  and marked `status='incomplete'`, `complete=False`, never complete.
- No waiting on `minimumProgress`: a behind feed returns immediate
  `status='not_ready'`, `code='PROGRESS_BEHIND'` so the caller retries.
- Disclosure and policy rules evaluated via an injected `ReadPolicy` port:
  hidden rows read as `ok`/empty, edges with hidden endpoints are excluded,
  hidden properties are denied (`denied`/`NOT_PERMITTED`) uniformly before
  query execution or progress disclosure, store failures after authorization
  classify as `unavailable`/`STORE_UNAVAILABLE`, unsupported delegation refuses
  with `unsupported`/`DELEGATION_UNSUPPORTED` without service-principal
  fallback, and changed policy/principal/publication/request invalidates
  continuation cursors (`recovery_required`/`CURSOR_INVALID`).

Local policy execution uses an injected `ReadPolicy` port and does NOT claim
Databricks Unity Catalog security or end-user delegation.
"""
import base64
from dataclasses import dataclass
import hashlib
import hmac
import json
import re
from types import MappingProxyType
from typing import Any, Callable, Collection, Iterable, Mapping, Optional, Protocol, Sequence, Tuple

from .history_read import read_changes, read_history
from .native import quote_table_identifier
from .publication import ResolutionError, resolve_publication

_SIGNED64_MIN = -(2**63)
_SIGNED64_MAX = 2**63 - 1
_CANONICAL_INT = re.compile(r'0|-?[1-9][0-9]*')
_CANONICAL_NONNEG_INT = re.compile(r'0|[1-9][0-9]*')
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
_MAX_WAIT_MS = 30_000
_CURSOR_VERSION = 'ashlar-read-cursor/0.1'
_EMPTY_PROGRESS: Mapping[str, Any] = MappingProxyType({})


class StoreUnavailableError(RuntimeError):
    """Backing store or query executor is unavailable after authorization."""


class DelegationUnsupportedError(RuntimeError):
    """Authenticated end-user delegation is unsupported; never fall back."""


@dataclass(frozen=True)
class ReadContext:
    """Authenticated caller principal and effective policy revision."""
    principal: str
    policy_revision: str
    custody_context: Any = None

    def __post_init__(self) -> None:
        _check_nonempty_str(self.principal, 'Explicit read principal required')
        _check_nonempty_str(self.policy_revision, 'Explicit policy revision required')

    @property
    def backend_context(self) -> Any:
        return self.custody_context if self.custody_context is not None else self


@dataclass(frozen=True)
class RelatedCountSpec:
    """One-hop relationship specification for distinct-start related counts."""
    rel_type_id: int
    direction: str
    group_property: str

    def __post_init__(self) -> None:
        _check_signed64(self.rel_type_id, 'Related count relationship type outside signed64 profile')
        if type(self.direction) is not str or self.direction not in _DIRECTION_COLUMNS:
            raise ResolutionError('Related count direction must be out or in')
        _check_nonempty_str(self.group_property, 'Explicit related count groupProperty required')


@dataclass(frozen=True)
class ReadResult:
    """Immutable native read response aligned with CONTRACT-002."""
    status: str
    code: Optional[str]
    rows: Tuple[Mapping[str, Any], ...]
    complete: bool
    publication_id: Optional[str]
    source_progress: Mapping[str, Any]
    cursor: Optional[str] = None


class ReadPolicy(Protocol):
    """Injected policy port for native CONTRACT-002 reads.

    Implementations own custody binding, delegation verification, operation and
    property admission, row visibility, and optional opaque cursor encoding.
    """
    def bind_descriptor(self, descriptor: Any, vector: Any, context: Any) -> None: ...
    def check_delegation(self, context: ReadContext, operation: str) -> None: ...
    def authorize_operation(self, context: ReadContext, operation: str) -> None: ...
    def is_property_visible(self, context: ReadContext, property_name: str) -> bool: ...
    def is_row_visible(
        self, descriptor: Any, table: str, identity: Mapping[str, Any], context: ReadContext
    ) -> bool: ...


class InjectedReadPolicy:
    """Local/adapter injected policy port implementing CONTRACT-002 rules.

    This port enforces explicit caller-supplied rules for local and unit tests.
    It does NOT implement or claim Databricks Unity Catalog security or
    end-user delegation.
    """

    def __init__(
        self,
        *,
        bind_descriptor_fn: Callable[[Any, Any, Any], None],
        authorize_row_fn: Optional[Callable[[Any, str, Any, Any], None]] = None,
        delegation_supported: bool = True,
        operation_allowed: Any = True,
        hidden_identities: Iterable[Mapping[str, Any]] = (),
        hidden_properties: Iterable[str] = (),
        continuation_supported: bool = False,
        cursor_bindings: Optional[Mapping[str, Mapping[str, Any]]] = None,
        cursor_secret: Optional[bytes] = None,
        earliest_after_by_feed: Optional[Mapping[Tuple[str, str], str]] = None,
    ) -> None:
        if not callable(bind_descriptor_fn):
            raise ResolutionError('Explicit bind_descriptor_fn required')
        if authorize_row_fn is not None and not callable(authorize_row_fn):
            raise ResolutionError('authorize_row_fn must be callable when provided')
        if type(delegation_supported) is not bool:
            raise ResolutionError('delegation_supported must be a bool')
        if type(continuation_supported) is not bool:
            raise ResolutionError('continuation_supported must be a bool')
        if cursor_secret is not None and (type(cursor_secret) is not bytes or not cursor_secret):
            raise ResolutionError('cursor_secret must be non-empty bytes when provided')

        self._bind_descriptor_fn = bind_descriptor_fn
        self._authorize_row_fn = authorize_row_fn
        self.delegation_supported = delegation_supported
        if type(operation_allowed) is bool:
            self._operation_allowed: Any = operation_allowed
        elif isinstance(operation_allowed, Collection) and not isinstance(operation_allowed, (str, bytes)):
            self._operation_allowed = frozenset(operation_allowed)
        else:
            raise ResolutionError('operation_allowed must be bool or collection of operation names')

        hidden_ids = set()
        for ident in hidden_identities:
            hidden_ids.add(_identity_tuple_from_mapping(ident))
        self._hidden_identities = frozenset(hidden_ids)

        hidden_props = set()
        for prop in hidden_properties:
            hidden_props.add(_check_nonempty_str(prop, 'Hidden property name must be non-empty string'))
        self._hidden_properties = frozenset(hidden_props)

        self.continuation_supported = continuation_supported
        self._cursor_secret = cursor_secret
        self._cursor_bindings: dict[str, dict[str, Any]] = {}
        if cursor_bindings is not None:
            for token, bound in cursor_bindings.items():
                _check_nonempty_str(token, 'Cursor binding token must be non-empty string')
                if not isinstance(bound, Mapping):
                    raise ResolutionError('Cursor binding context must be a mapping')
                normalized = dict(bound)
                if 'policyRevision' in normalized and 'policy_revision' not in normalized:
                    normalized['policy_revision'] = normalized.pop('policyRevision')
                self._cursor_bindings[token] = normalized

        self._earliest_after: dict[Tuple[str, str], str] = {}
        if earliest_after_by_feed is not None:
            for key, value in earliest_after_by_feed.items():
                feed, epoch = key
                _check_nonempty_str(feed, 'Invalid feed name in earliest_after_by_feed')
                _check_nonempty_str(epoch, 'Invalid epoch in earliest_after_by_feed')
                _parse_nonnegative_signed64_text(value, 'Invalid earliest_after value')
                self._earliest_after[(feed, epoch)] = value

    def bind_descriptor(self, descriptor: Any, vector: Any, context: Any) -> None:
        ctx = context.backend_context if isinstance(context, ReadContext) else context
        return self._bind_descriptor_fn(descriptor, vector, ctx)

    def check_delegation(self, context: ReadContext, operation: str) -> None:
        if not self.delegation_supported:
            raise DelegationUnsupportedError('End-user delegation is unsupported by this adapter')

    def authorize_operation(self, context: ReadContext, operation: str) -> None:
        if self._operation_allowed is False:
            raise PermissionError('Operation not permitted')
        if isinstance(self._operation_allowed, frozenset) and operation not in self._operation_allowed:
            raise PermissionError('Operation not permitted')

    def is_property_visible(self, context: ReadContext, property_name: str) -> bool:
        return property_name not in self._hidden_properties

    def is_row_visible(
        self, descriptor: Any, table: str, identity: Mapping[str, Any], context: ReadContext
    ) -> bool:
        return _identity_tuple_from_mapping(identity) not in self._hidden_identities

    def authorize_row(self, descriptor: Any, table: str, row: Any, context: Any) -> None:
        if self._authorize_row_fn is not None:
            ctx = context.backend_context if isinstance(context, ReadContext) else context
            return self._authorize_row_fn(descriptor, table, row, ctx)
        return None

    def feed_earliest_after(self, descriptor: Any, feed: str, epoch: str, context: Any) -> Optional[str]:
        return self._earliest_after.get((feed, epoch))

    def encode_cursor(self, payload: Mapping[str, Any], context: ReadContext) -> str:
        return _encode_cursor_payload(payload, secret=self._cursor_secret)

    def decode_cursor(self, token: str, context: ReadContext) -> Optional[Mapping[str, Any]]:
        if token in self._cursor_bindings:
            return dict(self._cursor_bindings[token])
        return _decode_cursor_payload(token, secret=self._cursor_secret)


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


def _parse_signed64_text(value: Any, message: str) -> int:
    if type(value) is not str or len(value) > 20 or not _CANONICAL_INT.fullmatch(value):
        raise ResolutionError(message)
    parsed = int(value)
    if not _SIGNED64_MIN <= parsed <= _SIGNED64_MAX:
        raise ResolutionError(message)
    return parsed


def _parse_nonnegative_signed64_text(value: Any, message: str) -> int:
    if type(value) is not str or len(value) > 19 or not _CANONICAL_NONNEG_INT.fullmatch(value):
        raise ResolutionError(message)
    parsed = int(value)
    if not 0 <= parsed <= _SIGNED64_MAX:
        raise ResolutionError(message)
    return parsed


def _check_context(context: Any) -> ReadContext:
    if not isinstance(context, ReadContext):
        raise ResolutionError('Explicit ReadContext required')
    return context


def _check_bounds(*, limit: Any, work_limit: Any, wait_ms: Any) -> Tuple[int, int, int]:
    if type(limit) is not int or not 1 <= limit <= _MAX_LIMIT:
        raise ResolutionError('Read limit must be an integer between 1 and 100')
    if type(work_limit) is not int or not 1 <= work_limit <= _MAX_WORK_LIMIT:
        raise ResolutionError('Read work_limit must be a bounded positive integer')
    if type(wait_ms) is not int or not 0 <= wait_ms <= _MAX_WAIT_MS:
        raise ResolutionError('Read wait_ms must be an integer between 0 and 30000')
    return limit, work_limit, wait_ms


def _check_profiles(supported_profiles: Sequence[str]) -> Tuple[str, ...]:
    profiles = tuple(supported_profiles)
    if (not profiles or len(set(profiles)) != len(profiles)
            or any(profile not in _LOOKUP_HASH_PROFILES for profile in profiles)):
        raise ResolutionError('Explicit qualified native carrier profiles required')
    return profiles


def _identity_record(source: str, kind: str, type_id: int, entity_id: int) -> Mapping[str, Any]:
    return MappingProxyType({
        'source_system': source,
        'entity_kind': kind,
        'type_id': type_id,
        'id': entity_id,
    })


def _identity_tuple_from_mapping(ident: Any) -> Tuple[str, str, int, int]:
    if not isinstance(ident, Mapping) or set(ident) != {'source_system', 'entity_kind', 'type_id', 'id'}:
        raise ResolutionError('Canonical entity identity requires source_system, entity_kind, type_id, id')
    source = _check_nonempty_str(ident['source_system'], 'Invalid identity source_system')
    kind = ident['entity_kind']
    if type(kind) is not str or kind not in ('object', 'edge'):
        raise ResolutionError('Invalid identity entity_kind')
    type_id = _check_signed64(ident['type_id'], 'Invalid identity type_id')
    entity_id = _check_signed64(ident['id'], 'Invalid identity id')
    return (source, kind, type_id, entity_id)


def _strict_json_object(text: Any, message: str) -> dict:
    if type(text) is not str:
        raise ResolutionError(message)

    def pairs(items):
        out = {}
        for key, val in items:
            if key in out:
                raise ResolutionError('Duplicate JSON member in entity carrier')
            out[key] = val
        return out

    def reject_constant(_token):
        raise ResolutionError('Non-finite JSON token in entity carrier')

    try:
        parsed = json.loads(text, object_pairs_hook=pairs, parse_constant=reject_constant)
    except ResolutionError:
        raise
    except (ValueError, TypeError, RecursionError) as exc:
        raise ResolutionError(message) from exc
    if not isinstance(parsed, dict):
        raise ResolutionError(message)
    return parsed


def _parse_minimum_progress(minimum_progress: Any) -> Tuple[Tuple[str, str, int], ...]:
    if minimum_progress is None:
        return ()
    if not isinstance(minimum_progress, Mapping):
        raise ResolutionError('minimum_progress must be a mapping')
    parsed = []
    for feed, entry in minimum_progress.items():
        _check_nonempty_str(feed, 'Invalid minimum_progress feed name')
        if not isinstance(entry, Mapping) or set(entry) != {'epoch', 'position'}:
            raise ResolutionError('minimum_progress entry requires exact epoch and position')
        epoch = _check_nonempty_str(entry['epoch'], 'Invalid minimum_progress epoch')
        pos = _parse_nonnegative_signed64_text(entry['position'], 'Invalid minimum_progress position')
        parsed.append((feed, epoch, pos))
    return tuple(parsed)


def _evaluate_progress(
    descriptor: Any, required_progress: Tuple[Tuple[str, str, int], ...]
) -> Optional[Tuple[str, str]]:
    """Compare required minimum_progress against descriptor.source_progress.

    Per the 2026-12-12 owner decision (PRD Q11), behind progress returns
    immediate ('not_ready', 'PROGRESS_BEHIND') without waiting.
    """
    if not required_progress:
        return None
    actual = descriptor.source_progress
    if not isinstance(actual, Mapping):
        return ('recovery_required', 'PROGRESS_INCOMPARABLE')
    comparable = []
    for feed, req_epoch, req_pos in required_progress:
        pub_entry = actual.get(feed)
        if not isinstance(pub_entry, Mapping) or pub_entry.get('epoch') != req_epoch:
            return ('recovery_required', 'PROGRESS_INCOMPARABLE')
        pub_pos_raw = pub_entry.get('position')
        if pub_pos_raw is None:
            return ('recovery_required', 'PROGRESS_INCOMPARABLE')
        pub_pos = _parse_nonnegative_signed64_text(pub_pos_raw, 'Invalid publication feed position')
        comparable.append((pub_pos, req_pos))
    for pub_pos, req_pos in comparable:
        if pub_pos < req_pos:
            return ('not_ready', 'PROGRESS_BEHIND')
    return None


def _pre_execution_policy(
    policy: ReadPolicy, context: ReadContext, operation: str, referenced_properties: Iterable[str] = ()
) -> Optional[ReadResult]:
    """Run delegation, operation, and referenced-property admission before store access."""
    try:
        if policy.check_delegation(context, operation) is not None:
            return ReadResult(
                status='unsupported',
                code='DELEGATION_UNSUPPORTED',
                rows=(),
                complete=False,
                publication_id=None,
                source_progress=_EMPTY_PROGRESS,
            )
    except DelegationUnsupportedError:
        return ReadResult(
            status='unsupported',
            code='DELEGATION_UNSUPPORTED',
            rows=(),
            complete=False,
            publication_id=None,
            source_progress=_EMPTY_PROGRESS,
        )

    try:
        if policy.authorize_operation(context, operation) is not None:
            return ReadResult(
                status='denied',
                code='NOT_PERMITTED',
                rows=(),
                complete=False,
                publication_id=None,
                source_progress=_EMPTY_PROGRESS,
            )
    except PermissionError:
        return ReadResult(
            status='denied',
            code='NOT_PERMITTED',
            rows=(),
            complete=False,
            publication_id=None,
            source_progress=_EMPTY_PROGRESS,
        )

    for prop in referenced_properties:
        try:
            visible = policy.is_property_visible(context, prop)
        except PermissionError:
            visible = False
        if visible is not True:
            return ReadResult(
                status='denied',
                code='NOT_PERMITTED',
                rows=(),
                complete=False,
                publication_id=None,
                source_progress=_EMPTY_PROGRESS,
            )
    return None


def _row_visible(
    policy: ReadPolicy, descriptor: Any, table: str, identity: Mapping[str, Any], context: ReadContext
) -> bool:
    visible = policy.is_row_visible(descriptor, table, identity, context)
    if type(visible) is not bool:
        raise ResolutionError('Policy is_row_visible must return bool')
    return visible


def _maybe_authorize_row(
    policy: Any, descriptor: Any, table: str, row: Optional[Mapping[str, Any]], context: ReadContext
) -> None:
    hook = getattr(policy, 'authorize_row', None)
    if hook is not None:
        if not callable(hook):
            raise ResolutionError('Policy authorize_row must be callable')
        if hook(descriptor, table, row, context) is not None:
            raise ResolutionError('Current read row policy incomplete')


def _redact_props_json(props_json: str, props_dict: dict, policy: ReadPolicy, context: ReadContext) -> str:
    if not props_dict:
        return props_json
    visible_items = {}
    any_hidden = False
    for key, val in props_dict.items():
        if policy.is_property_visible(context, key) is True:
            visible_items[key] = val
        else:
            any_hidden = True
    if not any_hidden:
        return props_json
    return json.dumps(visible_items, ensure_ascii=False, separators=(',', ':'))


def _exact_value_equals(actual: Any, expected: Any) -> bool:
    """Strict JSON value equality with no type coercion (1 != True, '1' != 1)."""
    if type(actual) is not type(expected):
        return False
    if isinstance(actual, dict):
        if set(actual) != set(expected):
            return False
        return all(_exact_value_equals(actual[k], expected[k]) for k in actual)
    if isinstance(actual, list):
        if len(actual) != len(expected):
            return False
        return all(_exact_value_equals(a, b) for a, b in zip(actual, expected))
    return actual == expected


def _validate_json_value(value: Any, message: str) -> Any:
    if value is None or type(value) in (bool, int, str):
        return value
    if type(value) is float:
        if value != value or value in (float('inf'), float('-inf')):
            raise ResolutionError(message)
        return value
    if isinstance(value, list):
        return [_validate_json_value(item, message) for item in value]
    if isinstance(value, Mapping):
        out = {}
        for k, v in value.items():
            if type(k) is not str:
                raise ResolutionError(message)
            out[k] = _validate_json_value(v, message)
        return out
    raise ResolutionError(message)


def _request_digest(operation: str, canonical_args: Mapping[str, Any]) -> str:
    encoded = json.dumps(
        {'operation': operation, 'args': canonical_args},
        sort_keys=True,
        separators=(',', ':'),
        ensure_ascii=False,
        allow_nan=False,
    ).encode('utf-8')
    return hashlib.sha256(encoded).hexdigest()


def _encode_cursor_payload(payload: Mapping[str, Any], *, secret: Optional[bytes] = None) -> str:
    body = json.dumps(payload, sort_keys=True, separators=(',', ':'), ensure_ascii=False).encode('utf-8')
    token = base64.urlsafe_b64encode(body).decode('ascii')
    if secret is None:
        return token
    mac = hmac.new(secret, body, hashlib.sha256).hexdigest()
    return token + '.' + mac


def _decode_cursor_payload(token: str, *, secret: Optional[bytes] = None) -> Optional[Mapping[str, Any]]:
    if type(token) is not str or not token:
        return None
    if secret is not None:
        if '.' not in token:
            return None
        b64_part, mac_part = token.rsplit('.', 1)
    else:
        if '.' in token:
            return None
        b64_part, mac_part = token, None
    try:
        body = base64.urlsafe_b64decode(b64_part.encode('ascii'))
    except Exception:
        return None
    if secret is not None:
        expected_mac = hmac.new(secret, body, hashlib.sha256).hexdigest()
        if not hmac.compare_digest(expected_mac, mac_part or ''):
            return None
    try:
        decoded = json.loads(body.decode('utf-8'))
    except Exception:
        return None
    if not isinstance(decoded, dict):
        return None
    return decoded


def _mint_cursor(policy: Any, payload: Mapping[str, Any], context: ReadContext) -> str:
    hook = getattr(policy, 'encode_cursor', None)
    if callable(hook):
        token = hook(payload, context)
        return _check_nonempty_str(token, 'Policy encode_cursor must return non-empty string')
    return _encode_cursor_payload(payload)


def _decode_and_validate_cursor(
    policy: Any,
    cursor: str,
    *,
    operation: str,
    publication_id: str,
    request_digest: str,
    context: ReadContext,
) -> Optional[Mapping[str, Any]]:
    if type(cursor) is not str or not cursor:
        return None
    hook = getattr(policy, 'decode_cursor', None)
    payload = hook(cursor, context) if callable(hook) else _decode_cursor_payload(cursor)
    if not isinstance(payload, Mapping):
        return None
    if payload.get('publication_id') != publication_id:
        return None
    if payload.get('principal') != context.principal:
        return None
    if payload.get('policy_revision') != context.policy_revision:
        return None
    if payload.get('version') != _CURSOR_VERSION:
        return None
    if payload.get('operation') != operation:
        return None
    if payload.get('request_digest') != request_digest:
        return None
    return payload


def _resolve_continuation_flag(policy: Any, continuation_supported: Optional[bool]) -> bool:
    if continuation_supported is not None:
        if type(continuation_supported) is not bool:
            raise ResolutionError('continuation_supported must be a bool')
        return continuation_supported
    flag = getattr(policy, 'continuation_supported', False)
    if type(flag) is not bool:
        raise ResolutionError('Policy continuation_supported must be a bool')
    return flag


def _describe_uuid(executor, table: str, expected_uuid: str, label: str) -> None:
    rows = executor.query('DESCRIBE DETAIL ' + quote_table_identifier(table), {}).rows
    if len(rows) != 1 or rows[0].get('id') != expected_uuid:
        raise ResolutionError(label + ' target replaced')


def _lookup_entity_row(
    executor, *, table: str, version: int, profile: str,
    kind: str, source: str, type_id: int, entity_id: int,
) -> Optional[dict]:
    quoted = quote_table_identifier(table)
    typed = 'type_id' if kind == 'object' else 'rel_type_id'
    extra_cols = (
        ',cast(source_type AS STRING) AS source_type,'
        'cast(source_id AS STRING) AS source_id,'
        'cast(target_type AS STRING) AS target_type,'
        'cast(target_id AS STRING) AS target_id'
        if kind == 'edge' else ''
    )
    if profile == 'ashlar-delta/0.3':
        identity = {'source_system': source, typed: type_id, 'id': entity_id}
        expected_hash = hashlib.sha256(
            json.dumps(identity, ensure_ascii=False, separators=(',', ':')).encode()
        ).hexdigest()
        sql = (
            'SELECT source_system,'
            'cast(' + typed + ' AS STRING) AS ' + typed + ','
            'cast(id AS STRING) AS id,'
            'cast(entity_version AS STRING) AS entity_version,'
            'props_json,retained_json,lookup_hash' + extra_cols + ' '
            'FROM ' + quoted + ' VERSION AS OF ' + str(version) + ' '
            'WHERE lookup_hash=:hash AND source_system=:source '
            'AND ' + typed + '=cast(:type AS BIGINT) AND id=cast(:id AS BIGINT) LIMIT 2'
        )
        params = {'hash': expected_hash, 'source': source, 'type': str(type_id), 'id': str(entity_id)}
    else:
        hash_expr = 'xxhash64(CAST(:source AS STRING),CAST(:type AS BIGINT),CAST(:id AS BIGINT))'
        expected_hash = None
        sql = (
            'SELECT source_system,'
            'cast(' + typed + ' AS STRING) AS ' + typed + ','
            'cast(id AS STRING) AS id,'
            'cast(entity_version AS STRING) AS entity_version,'
            'props_json,retained_json,'
            'cast(lookup_hash AS STRING) AS lookup_hash,'
            'cast(' + hash_expr + ' AS STRING) AS requested_lookup_hash' + extra_cols + ' '
            'FROM ' + quoted + ' VERSION AS OF ' + str(version) + ' '
            'WHERE lookup_hash=' + hash_expr + ' AND source_system=:source '
            'AND ' + typed + '=cast(:type AS BIGINT) AND id=cast(:id AS BIGINT) LIMIT 2'
        )
        params = {'source': source, 'type': str(type_id), 'id': str(entity_id)}

    rows = executor.query(sql, params).rows
    if len(rows) > 1:
        raise ResolutionError('Ambiguous native entity identity')
    if not rows:
        return None
    row = dict(rows[0])
    if (row.get('source_system') != source
            or row.get(typed) != str(type_id)
            or row.get('id') != str(entity_id)):
        raise ResolutionError('Native entity identity carrier mismatch')
    if profile == 'ashlar-delta/0.3':
        if row.get('lookup_hash') != expected_hash:
            raise ResolutionError('Native entity identity carrier mismatch')
    else:
        requested = row.pop('requested_lookup_hash', None)
        native_hash = row.get('lookup_hash')
        _parse_signed64_text(native_hash, 'Native signed64 xxhash64 identity mismatch')
        if native_hash != requested:
            raise ResolutionError('Native signed64 xxhash64 identity mismatch')
    return row


def _classify_group_value(props: dict, group_property: str) -> Optional[Tuple[int, str]]:
    """Return sortable group bucket key or None if value type is unsupported."""
    if group_property not in props:
        return (0, '')
    val = props[group_property]
    if val is None:
        return (1, '')
    if type(val) is str:
        return (2, val)
    return None


def _group_row_from_key(bucket_key: Tuple[int, str], count: int) -> Mapping[str, Any]:
    kind, val = bucket_key
    if kind == 0:
        return MappingProxyType({'missing': True, 'count': count})
    if kind == 1:
        return MappingProxyType({'group': None, 'count': count})
    return MappingProxyType({'group': val, 'count': count})


def _parse_group_cursor_key(raw: Any) -> Optional[Tuple[int, str]]:
    if not isinstance(raw, list) or len(raw) != 2:
        return None
    kind, val = raw
    if type(kind) is not int or kind not in (0, 1, 2) or type(val) is not str:
        return None
    if kind in (0, 1) and val != '':
        return None
    return (kind, val)


def read_lookup(
    executor,
    backend,
    pins,
    vector,
    policy: ReadPolicy,
    *,
    publication_id: str,
    table: str,
    kind: str,
    source: str,
    type_id: int,
    entity_id: int,
    context: ReadContext,
    supported_profiles: Sequence[str],
    supported_revisions: Mapping[str, Sequence[str]],
    object_table: Optional[str] = None,
    limit: int = 100,
    work_limit: int = 1000,
    wait_ms: int = 0,
    minimum_progress: Optional[Mapping[str, Any]] = None,
    cursor: Optional[str] = None,
) -> ReadResult:
    """Resolve and execute a CONTRACT-002 lookup with policy, progress, and outage rules."""
    ctx = _check_context(context)
    if kind not in ('object', 'edge'):
        raise ResolutionError('Explicit lookup entity kind required')
    _check_nonempty_str(source, 'Explicit lookup source identity required')
    _check_signed64(type_id, 'Lookup type_id outside signed64 profile')
    _check_signed64(entity_id, 'Lookup id outside signed64 profile')
    _check_bounds(limit=limit, work_limit=work_limit, wait_ms=wait_ms)
    required_progress = _parse_minimum_progress(minimum_progress)
    if table not in vector.targets:
        raise ResolutionError('Lookup target absent from complete pin vector')
    profiles = _check_profiles(supported_profiles)
    if cursor is not None and type(cursor) is not str:
        raise ResolutionError('Cursor must be a string when provided')

    refused = _pre_execution_policy(policy, ctx, 'lookup')
    if refused is not None:
        return refused

    try:
        with pins.hold(vector, context=ctx.backend_context):
            resolved = resolve_publication(
                backend,
                publication_id,
                {t: pair[0] for t, pair in vector.targets.items()},
                context=ctx.backend_context,
                supported_profiles=profiles,
                supported_revisions=supported_revisions,
            )
            profile = resolved.descriptor.profile
            if profile not in _LOOKUP_HASH_PROFILES:
                raise ResolutionError('Unsupported exact lookup carrier profile')
            if any(resolved.snapshots[t].version != pair[1] for t, pair in vector.targets.items()):
                raise ResolutionError('Publication does not match held original version vector')

            def bind() -> None:
                if policy.bind_descriptor(resolved.descriptor, vector, ctx) is not None:
                    raise ResolutionError('Original descriptor/pin custody incomplete')

            def close_checks(*, check_table: bool) -> None:
                if check_table:
                    _describe_uuid(executor, table, resolved.snapshots[table].uuid, 'Lookup')
                if backend.validate_descriptor(resolved.descriptor, ctx.backend_context) is not None:
                    raise ResolutionError('Current publication admission expired')
                if backend.authorize(ctx.backend_context, publication_id, tuple(vector.targets)) is not None:
                    raise ResolutionError('Current read authority incomplete')
                bind()

            bind()
            progress_issue = _evaluate_progress(resolved.descriptor, required_progress)
            if progress_issue is not None:
                status, code = progress_issue
                close_checks(check_table=False)
                result = ReadResult(
                    status=status,
                    code=code,
                    rows=(),
                    complete=False,
                    publication_id=publication_id,
                    source_progress=resolved.descriptor.source_progress,
                )
            elif cursor is not None:
                close_checks(check_table=False)
                result = ReadResult(
                    status='recovery_required',
                    code='CURSOR_INVALID',
                    rows=(),
                    complete=False,
                    publication_id=publication_id,
                    source_progress=resolved.descriptor.source_progress,
                )
            else:
                _describe_uuid(executor, table, resolved.snapshots[table].uuid, 'Lookup')
                raw = _lookup_entity_row(
                    executor,
                    table=table,
                    version=resolved.snapshots[table].version,
                    profile=profile,
                    kind=kind,
                    source=source,
                    type_id=type_id,
                    entity_id=entity_id,
                )
                if raw is None:
                    _maybe_authorize_row(policy, resolved.descriptor, table, None, ctx)
                    close_checks(check_table=True)
                    result = ReadResult(
                        status='ok',
                        code=None,
                        rows=(),
                        complete=True,
                        publication_id=publication_id,
                        source_progress=resolved.descriptor.source_progress,
                    )
                else:
                    entity_version = _parse_nonnegative_signed64_text(
                        raw.get('entity_version'), 'Invalid entity_version carrier'
                    )
                    props_json = raw.get('props_json')
                    retained_json = raw.get('retained_json')
                    props_dict = _strict_json_object(props_json, 'Invalid entity props_json')
                    _strict_json_object(retained_json, 'Invalid entity retained_json')

                    ident = _identity_record(source, kind, type_id, entity_id)
                    visible = _row_visible(policy, resolved.descriptor, table, ident, ctx)
                    if visible and kind == 'edge':
                        src_type = _parse_signed64_text(raw.get('source_type'), 'Invalid edge source_type')
                        src_id = _parse_signed64_text(raw.get('source_id'), 'Invalid edge source_id')
                        dst_type = _parse_signed64_text(raw.get('target_type'), 'Invalid edge target_type')
                        dst_id = _parse_signed64_text(raw.get('target_id'), 'Invalid edge target_id')
                        src_ident = _identity_record(source, 'object', src_type, src_id)
                        dst_ident = _identity_record(source, 'object', dst_type, dst_id)
                        endpoint_table = object_table if object_table is not None else table
                        if (not _row_visible(policy, resolved.descriptor, endpoint_table, src_ident, ctx)
                                or not _row_visible(policy, resolved.descriptor, endpoint_table, dst_ident, ctx)):
                            visible = False

                    if not visible:
                        _maybe_authorize_row(policy, resolved.descriptor, table, None, ctx)
                        close_checks(check_table=True)
                        result = ReadResult(
                            status='ok',
                            code=None,
                            rows=(),
                            complete=True,
                            publication_id=publication_id,
                            source_progress=resolved.descriptor.source_progress,
                        )
                    else:
                        redacted_props = _redact_props_json(props_json, props_dict, policy, ctx)
                        if kind == 'object':
                            emitted = MappingProxyType({
                                'source_system': source,
                                'type_id': type_id,
                                'id': entity_id,
                                'entity_version': entity_version,
                                'props_json': redacted_props,
                                'retained_json': retained_json,
                            })
                        else:
                            emitted = MappingProxyType({
                                'source_system': source,
                                'rel_type_id': type_id,
                                'id': entity_id,
                                'source_type': src_type,
                                'source_id': src_id,
                                'target_type': dst_type,
                                'target_id': dst_id,
                                'entity_version': entity_version,
                                'props_json': redacted_props,
                                'retained_json': retained_json,
                            })
                        _maybe_authorize_row(policy, resolved.descriptor, table, emitted, ctx)
                        close_checks(check_table=True)
                        result = ReadResult(
                            status='ok',
                            code=None,
                            rows=(emitted,),
                            complete=True,
                            publication_id=publication_id,
                            source_progress=resolved.descriptor.source_progress,
                        )
        return result
    except DelegationUnsupportedError:
        return ReadResult(
            status='unsupported',
            code='DELEGATION_UNSUPPORTED',
            rows=(),
            complete=False,
            publication_id=None,
            source_progress=_EMPTY_PROGRESS,
        )
    except PermissionError:
        return ReadResult(
            status='denied',
            code='NOT_PERMITTED',
            rows=(),
            complete=False,
            publication_id=None,
            source_progress=_EMPTY_PROGRESS,
        )
    except (StoreUnavailableError, ConnectionError, TimeoutError):
        return ReadResult(
            status='unavailable',
            code='STORE_UNAVAILABLE',
            rows=(),
            complete=False,
            publication_id=None,
            source_progress=_EMPTY_PROGRESS,
        )


def read_list(
    executor,
    backend,
    pins,
    vector,
    policy: ReadPolicy,
    *,
    publication_id: str,
    object_table: str,
    source: str,
    type_id: int,
    equals: Optional[Mapping[str, Any]] = None,
    context: ReadContext,
    supported_profiles: Sequence[str],
    supported_revisions: Mapping[str, Sequence[str]],
    limit: int = 100,
    work_limit: int = 1000,
    wait_ms: int = 0,
    minimum_progress: Optional[Mapping[str, Any]] = None,
    cursor: Optional[str] = None,
    continuation_supported: Optional[bool] = None,
) -> ReadResult:
    """Resolve and execute a bounded filtered list read over object_current."""
    ctx = _check_context(context)
    _check_nonempty_str(source, 'Explicit list source identity required')
    _check_signed64(type_id, 'List type_id outside signed64 profile')
    if equals is None:
        equals_dict: dict[str, Any] = {}
    elif isinstance(equals, Mapping):
        equals_dict = {}
        for k, v in equals.items():
            _check_nonempty_str(k, 'List equals filter property name must be non-empty string')
            equals_dict[k] = _validate_json_value(v, 'List equals filter value must be finite JSON')
    else:
        raise ResolutionError('List equals filter must be a mapping')
    _check_bounds(limit=limit, work_limit=work_limit, wait_ms=wait_ms)
    required_progress = _parse_minimum_progress(minimum_progress)
    if object_table not in vector.targets:
        raise ResolutionError('List target absent from complete pin vector')
    profiles = _check_profiles(supported_profiles)
    can_continue = _resolve_continuation_flag(policy, continuation_supported)
    if cursor is not None and type(cursor) is not str:
        raise ResolutionError('Cursor must be a string when provided')

    refused = _pre_execution_policy(policy, ctx, 'list', referenced_properties=equals_dict.keys())
    if refused is not None:
        return refused

    req_digest = _request_digest('list', {
        'source_system': source,
        'type_id': type_id,
        'equals': equals_dict,
    })

    try:
        with pins.hold(vector, context=ctx.backend_context):
            resolved = resolve_publication(
                backend,
                publication_id,
                {t: pair[0] for t, pair in vector.targets.items()},
                context=ctx.backend_context,
                supported_profiles=profiles,
                supported_revisions=supported_revisions,
            )
            if resolved.descriptor.profile not in _LOOKUP_HASH_PROFILES:
                raise ResolutionError('Unsupported exact list carrier profile')
            if any(resolved.snapshots[t].version != pair[1] for t, pair in vector.targets.items()):
                raise ResolutionError('Publication does not match held original version vector')

            def bind() -> None:
                if policy.bind_descriptor(resolved.descriptor, vector, ctx) is not None:
                    raise ResolutionError('Original descriptor/pin custody incomplete')

            def close_checks(*, check_table: bool) -> None:
                if check_table:
                    _describe_uuid(executor, object_table, resolved.snapshots[object_table].uuid, 'List')
                if backend.validate_descriptor(resolved.descriptor, ctx.backend_context) is not None:
                    raise ResolutionError('Current publication admission expired')
                if backend.authorize(ctx.backend_context, publication_id, tuple(vector.targets)) is not None:
                    raise ResolutionError('Current read authority incomplete')
                bind()

            bind()
            progress_issue = _evaluate_progress(resolved.descriptor, required_progress)
            if progress_issue is not None:
                status, code = progress_issue
                close_checks(check_table=False)
                result = ReadResult(
                    status=status,
                    code=code,
                    rows=(),
                    complete=False,
                    publication_id=publication_id,
                    source_progress=resolved.descriptor.source_progress,
                )
            else:
                after_id: Optional[int] = None
                cursor_invalid = False
                if cursor is not None:
                    decoded_cursor = _decode_and_validate_cursor(
                        policy,
                        cursor,
                        operation='list',
                        publication_id=publication_id,
                        request_digest=req_digest,
                        context=ctx,
                    )
                    if decoded_cursor is None:
                        cursor_invalid = True
                    else:
                        raw_after = decoded_cursor.get('after_id')
                        if type(raw_after) is not int or not _SIGNED64_MIN <= raw_after <= _SIGNED64_MAX:
                            cursor_invalid = True
                        else:
                            after_id = raw_after

                if cursor_invalid:
                    close_checks(check_table=False)
                    result = ReadResult(
                        status='recovery_required',
                        code='CURSOR_INVALID',
                        rows=(),
                        complete=False,
                        publication_id=publication_id,
                        source_progress=resolved.descriptor.source_progress,
                    )
                else:
                    _describe_uuid(executor, object_table, resolved.snapshots[object_table].uuid, 'List')
                    quoted_obj = quote_table_identifier(object_table)
                    obj_version = resolved.snapshots[object_table].version
                    where_clause = 'WHERE source_system=:source AND type_id=cast(:type_id AS BIGINT)'
                    params = {'source': source, 'type_id': str(type_id)}
                    if after_id is not None:
                        where_clause += ' AND id>cast(:after_id AS BIGINT)'
                        params['after_id'] = str(after_id)
                    sql = (
                        'SELECT source_system,'
                        'cast(type_id AS STRING) AS type_id,'
                        'cast(id AS STRING) AS id,'
                        'cast(entity_version AS STRING) AS entity_version,'
                        'props_json,retained_json '
                        'FROM ' + quoted_obj + ' VERSION AS OF ' + str(obj_version) + ' '
                        + where_clause + ' '
                        'ORDER BY id ASC '
                        'LIMIT ' + str(work_limit + 1)
                    )
                    raw_rows = executor.query(sql, params).rows
                    if len(raw_rows) > work_limit:
                        close_checks(check_table=True)
                        result = ReadResult(
                            status='incomplete',
                            code='WORK_LIMIT',
                            rows=(),
                            complete=False,
                            publication_id=publication_id,
                            source_progress=resolved.descriptor.source_progress,
                        )
                    else:
                        seen_ids = set()
                        matched = []
                        for item in raw_rows:
                            row = dict(item)
                            if row.get('source_system') != source:
                                raise ResolutionError('Native list source mismatch')
                            row_type = _parse_signed64_text(row.get('type_id'), 'Invalid list type_id')
                            row_id = _parse_signed64_text(row.get('id'), 'Invalid list id')
                            if row_type != type_id:
                                raise ResolutionError('Native list type_id mismatch')
                            if after_id is not None and row_id <= after_id:
                                raise ResolutionError('Native list cursor ordering violation')
                            if row_id in seen_ids:
                                raise ResolutionError('Ambiguous native object identity')
                            seen_ids.add(row_id)
                            row_version = _parse_nonnegative_signed64_text(
                                row.get('entity_version'), 'Invalid list entity_version'
                            )
                            props_json = row.get('props_json')
                            retained_json = row.get('retained_json')
                            props_dict = _strict_json_object(props_json, 'Invalid list props_json')
                            _strict_json_object(retained_json, 'Invalid list retained_json')

                            ident = _identity_record(source, 'object', type_id, row_id)
                            if not _row_visible(policy, resolved.descriptor, object_table, ident, ctx):
                                continue
                            if equals_dict:
                                if any(
                                    k not in props_dict or not _exact_value_equals(props_dict[k], v)
                                    for k, v in equals_dict.items()
                                ):
                                    continue
                            redacted_props = _redact_props_json(props_json, props_dict, policy, ctx)
                            emitted = MappingProxyType({
                                'source_system': source,
                                'type_id': type_id,
                                'id': row_id,
                                'entity_version': row_version,
                                'props_json': redacted_props,
                                'retained_json': retained_json,
                            })
                            matched.append((row_id, emitted))

                        matched.sort(key=lambda pair: pair[0])
                        ordered = tuple(pair[1] for pair in matched)
                        if not ordered:
                            _maybe_authorize_row(policy, resolved.descriptor, object_table, None, ctx)
                        else:
                            for emitted in ordered[:limit]:
                                _maybe_authorize_row(policy, resolved.descriptor, object_table, emitted, ctx)
                        close_checks(check_table=True)

                        if len(ordered) > limit:
                            page_rows = ordered[:limit]
                            next_cursor = None
                            if can_continue:
                                next_cursor = _mint_cursor(
                                    policy,
                                    {
                                        'version': _CURSOR_VERSION,
                                        'operation': 'list',
                                        'publication_id': publication_id,
                                        'request_digest': req_digest,
                                        'principal': ctx.principal,
                                        'policy_revision': ctx.policy_revision,
                                        'after_id': page_rows[-1]['id'],
                                    },
                                    ctx,
                                )
                            result = ReadResult(
                                status='incomplete',
                                code='RESULT_LIMIT',
                                rows=page_rows,
                                complete=False,
                                publication_id=publication_id,
                                source_progress=resolved.descriptor.source_progress,
                                cursor=next_cursor,
                            )
                        else:
                            result = ReadResult(
                                status='ok',
                                code=None,
                                rows=ordered,
                                complete=True,
                                publication_id=publication_id,
                                source_progress=resolved.descriptor.source_progress,
                            )
        return result
    except DelegationUnsupportedError:
        return ReadResult(
            status='unsupported',
            code='DELEGATION_UNSUPPORTED',
            rows=(),
            complete=False,
            publication_id=None,
            source_progress=_EMPTY_PROGRESS,
        )
    except PermissionError:
        return ReadResult(
            status='denied',
            code='NOT_PERMITTED',
            rows=(),
            complete=False,
            publication_id=None,
            source_progress=_EMPTY_PROGRESS,
        )
    except (StoreUnavailableError, ConnectionError, TimeoutError):
        return ReadResult(
            status='unavailable',
            code='STORE_UNAVAILABLE',
            rows=(),
            complete=False,
            publication_id=None,
            source_progress=_EMPTY_PROGRESS,
        )


def _parse_related_spec(related: Any) -> Optional[RelatedCountSpec]:
    if related is None:
        return None
    if isinstance(related, RelatedCountSpec):
        return related
    if isinstance(related, Mapping) and set(related) == {'rel_type_id', 'direction', 'groupProperty'}:
        return RelatedCountSpec(
            rel_type_id=related['rel_type_id'],
            direction=related['direction'],
            group_property=related['groupProperty'],
        )
    raise ResolutionError('Related count requires exact rel_type_id, direction and groupProperty')


def read_count(
    executor,
    backend,
    pins,
    vector,
    policy: ReadPolicy,
    *,
    publication_id: str,
    object_table: str,
    source: str,
    type_id: int,
    group_property: str,
    related: Any = None,
    edge_table: Optional[str] = None,
    context: ReadContext,
    supported_profiles: Sequence[str],
    supported_revisions: Mapping[str, Sequence[str]],
    limit: int = 100,
    work_limit: int = 1000,
    wait_ms: int = 0,
    minimum_progress: Optional[Mapping[str, Any]] = None,
    cursor: Optional[str] = None,
    continuation_supported: Optional[bool] = None,
) -> ReadResult:
    """Resolve and execute a bounded grouped count (direct or 1-hop related)."""
    ctx = _check_context(context)
    _check_nonempty_str(source, 'Explicit count source identity required')
    _check_signed64(type_id, 'Count type_id outside signed64 profile')
    _check_nonempty_str(group_property, 'Explicit count groupProperty required')
    related_spec = _parse_related_spec(related)
    _check_bounds(limit=limit, work_limit=work_limit, wait_ms=wait_ms)
    required_progress = _parse_minimum_progress(minimum_progress)
    if object_table not in vector.targets:
        raise ResolutionError('Count object target absent from complete pin vector')
    if related_spec is not None:
        if (edge_table is None or edge_table == object_table
                or edge_table not in vector.targets):
            raise ResolutionError('Distinct object and edge targets in complete pin vector required')
    profiles = _check_profiles(supported_profiles)
    can_continue = _resolve_continuation_flag(policy, continuation_supported)
    if cursor is not None and type(cursor) is not str:
        raise ResolutionError('Cursor must be a string when provided')

    referenced_props = [group_property]
    if related_spec is not None and related_spec.group_property != group_property:
        referenced_props.append(related_spec.group_property)
    refused = _pre_execution_policy(policy, ctx, 'count', referenced_properties=referenced_props)
    if refused is not None:
        return refused

    canonical_args: dict[str, Any] = {
        'source_system': source,
        'type_id': type_id,
        'groupProperty': group_property,
    }
    if related_spec is not None:
        canonical_args['related'] = {
            'rel_type_id': related_spec.rel_type_id,
            'direction': related_spec.direction,
            'groupProperty': related_spec.group_property,
        }
    req_digest = _request_digest('count', canonical_args)

    try:
        with pins.hold(vector, context=ctx.backend_context):
            resolved = resolve_publication(
                backend,
                publication_id,
                {t: pair[0] for t, pair in vector.targets.items()},
                context=ctx.backend_context,
                supported_profiles=profiles,
                supported_revisions=supported_revisions,
            )
            if resolved.descriptor.profile not in _LOOKUP_HASH_PROFILES:
                raise ResolutionError('Unsupported exact count carrier profile')
            if any(resolved.snapshots[t].version != pair[1] for t, pair in vector.targets.items()):
                raise ResolutionError('Publication does not match held original version vector')

            def bind() -> None:
                if policy.bind_descriptor(resolved.descriptor, vector, ctx) is not None:
                    raise ResolutionError('Original descriptor/pin custody incomplete')

            def close_checks(*, check_tables: bool) -> None:
                if check_tables:
                    _describe_uuid(executor, object_table, resolved.snapshots[object_table].uuid, 'Count')
                    if related_spec is not None:
                        assert edge_table is not None
                        _describe_uuid(executor, edge_table, resolved.snapshots[edge_table].uuid, 'Count')
                if backend.validate_descriptor(resolved.descriptor, ctx.backend_context) is not None:
                    raise ResolutionError('Current publication admission expired')
                if backend.authorize(ctx.backend_context, publication_id, tuple(vector.targets)) is not None:
                    raise ResolutionError('Current read authority incomplete')
                bind()

            bind()
            progress_issue = _evaluate_progress(resolved.descriptor, required_progress)
            if progress_issue is not None:
                status, code = progress_issue
                close_checks(check_tables=False)
                result = ReadResult(
                    status=status,
                    code=code,
                    rows=(),
                    complete=False,
                    publication_id=publication_id,
                    source_progress=resolved.descriptor.source_progress,
                )
            else:
                after_group: Optional[Tuple[int, str]] = None
                cursor_invalid = False
                if cursor is not None:
                    decoded_cursor = _decode_and_validate_cursor(
                        policy,
                        cursor,
                        operation='count',
                        publication_id=publication_id,
                        request_digest=req_digest,
                        context=ctx,
                    )
                    if decoded_cursor is None:
                        cursor_invalid = True
                    else:
                        after_group = _parse_group_cursor_key(decoded_cursor.get('after_group'))
                        if after_group is None:
                            cursor_invalid = True

                if cursor_invalid:
                    close_checks(check_tables=False)
                    result = ReadResult(
                        status='recovery_required',
                        code='CURSOR_INVALID',
                        rows=(),
                        complete=False,
                        publication_id=publication_id,
                        source_progress=resolved.descriptor.source_progress,
                    )
                else:
                    _describe_uuid(executor, object_table, resolved.snapshots[object_table].uuid, 'Count')
                    quoted_obj = quote_table_identifier(object_table)
                    obj_version = resolved.snapshots[object_table].version
                    buckets: dict[Tuple[int, str], set[int]] = {}
                    work_exceeded = False
                    unsupported_value = False

                    if related_spec is None:
                        sql = (
                            'SELECT source_system,'
                            'cast(type_id AS STRING) AS type_id,'
                            'cast(id AS STRING) AS id,'
                            'props_json '
                            'FROM ' + quoted_obj + ' VERSION AS OF ' + str(obj_version) + ' '
                            'WHERE source_system=:source AND type_id=cast(:type_id AS BIGINT) '
                            'ORDER BY id ASC '
                            'LIMIT ' + str(work_limit + 1)
                        )
                        raw_rows = executor.query(sql, {'source': source, 'type_id': str(type_id)}).rows
                        if len(raw_rows) > work_limit:
                            work_exceeded = True
                        else:
                            seen_ids = set()
                            for item in raw_rows:
                                row = dict(item)
                                if row.get('source_system') != source:
                                    raise ResolutionError('Native count source mismatch')
                                row_type = _parse_signed64_text(row.get('type_id'), 'Invalid count type_id')
                                row_id = _parse_signed64_text(row.get('id'), 'Invalid count id')
                                if row_type != type_id:
                                    raise ResolutionError('Native count type_id mismatch')
                                if row_id in seen_ids:
                                    raise ResolutionError('Ambiguous native object identity')
                                seen_ids.add(row_id)
                                props_dict = _strict_json_object(row.get('props_json'), 'Invalid count props_json')
                                ident = _identity_record(source, 'object', type_id, row_id)
                                if not _row_visible(policy, resolved.descriptor, object_table, ident, ctx):
                                    continue
                                bucket_key = _classify_group_value(props_dict, group_property)
                                if bucket_key is None:
                                    unsupported_value = True
                                    break
                                buckets.setdefault(bucket_key, set()).add(row_id)
                    else:
                        assert edge_table is not None
                        _describe_uuid(executor, edge_table, resolved.snapshots[edge_table].uuid, 'Count')
                        quoted_edge = quote_table_identifier(edge_table)
                        edge_version = resolved.snapshots[edge_table].version
                        src_type_col, src_id_col, dst_type_col, dst_id_col = _DIRECTION_COLUMNS[
                            related_spec.direction
                        ]
                        sql = (
                            'SELECT s.source_system AS s_source_system,'
                            'cast(s.type_id AS STRING) AS s_type_id,'
                            'cast(s.id AS STRING) AS s_id,'
                            'cast(e.rel_type_id AS STRING) AS e_rel_type_id,'
                            'cast(e.id AS STRING) AS e_id,'
                            'cast(e.' + dst_type_col + ' AS STRING) AS e_dst_type,'
                            'cast(e.' + dst_id_col + ' AS STRING) AS e_dst_id,'
                            'cast(t.type_id AS STRING) AS t_type_id,'
                            'cast(t.id AS STRING) AS t_id,'
                            't.props_json AS t_props_json '
                            'FROM ' + quoted_obj + ' VERSION AS OF ' + str(obj_version) + ' s '
                            'INNER JOIN ' + quoted_edge + ' VERSION AS OF ' + str(edge_version) + ' e '
                            'ON e.source_system=s.source_system '
                            'AND e.rel_type_id=cast(:rel_type_id AS BIGINT) '
                            'AND e.' + src_type_col + '=s.type_id '
                            'AND e.' + src_id_col + '=s.id '
                            'LEFT JOIN ' + quoted_obj + ' VERSION AS OF ' + str(obj_version) + ' t '
                            'ON t.source_system=e.source_system '
                            'AND t.type_id=e.' + dst_type_col + ' '
                            'AND t.id=e.' + dst_id_col + ' '
                            'WHERE s.source_system=:source '
                            'AND s.type_id=cast(:type_id AS BIGINT) '
                            'ORDER BY s.id ASC, e.id ASC '
                            'LIMIT ' + str(work_limit + 1)
                        )
                        raw_rows = executor.query(
                            sql,
                            {
                                'source': source,
                                'type_id': str(type_id),
                                'rel_type_id': str(related_spec.rel_type_id),
                            },
                        ).rows
                        if len(raw_rows) > work_limit:
                            work_exceeded = True
                        else:
                            seen_pairs = set()
                            for item in raw_rows:
                                row = dict(item)
                                if row.get('s_source_system') != source:
                                    raise ResolutionError('Native related count source mismatch')
                                s_type = _parse_signed64_text(row.get('s_type_id'), 'Invalid related count start type')
                                s_id = _parse_signed64_text(row.get('s_id'), 'Invalid related count start id')
                                if s_type != type_id:
                                    raise ResolutionError('Native related count start type mismatch')
                                e_rel = _parse_signed64_text(row.get('e_rel_type_id'), 'Invalid related count edge type')
                                e_id = _parse_signed64_text(row.get('e_id'), 'Invalid related count edge id')
                                if e_rel != related_spec.rel_type_id:
                                    raise ResolutionError('Native related count edge type mismatch')
                                e_dst_type = _parse_signed64_text(row.get('e_dst_type'), 'Invalid related count endpoint type')
                                e_dst_id = _parse_signed64_text(row.get('e_dst_id'), 'Invalid related count endpoint id')
                                if row.get('t_type_id') is None or row.get('t_id') is None:
                                    raise ResolutionError('Typed graph endpoint absent from pinned publication')
                                t_type = _parse_signed64_text(row.get('t_type_id'), 'Invalid related count target type')
                                t_id = _parse_signed64_text(row.get('t_id'), 'Invalid related count target id')
                                if (t_type, t_id) != (e_dst_type, e_dst_id):
                                    raise ResolutionError('Related count endpoint carrier mismatch')
                                pair_key = (s_id, e_rel, e_id)
                                if pair_key in seen_pairs:
                                    raise ResolutionError('Ambiguous native related count identity')
                                seen_pairs.add(pair_key)
                                t_props = _strict_json_object(row.get('t_props_json'), 'Invalid related count props_json')

                                s_ident = _identity_record(source, 'object', s_type, s_id)
                                e_ident = _identity_record(source, 'edge', e_rel, e_id)
                                t_ident = _identity_record(source, 'object', t_type, t_id)
                                if (not _row_visible(policy, resolved.descriptor, object_table, s_ident, ctx)
                                        or not _row_visible(policy, resolved.descriptor, edge_table, e_ident, ctx)
                                        or not _row_visible(policy, resolved.descriptor, object_table, t_ident, ctx)):
                                    continue
                                bucket_key = _classify_group_value(t_props, related_spec.group_property)
                                if bucket_key is None:
                                    unsupported_value = True
                                    break
                                buckets.setdefault(bucket_key, set()).add(s_id)

                    if work_exceeded:
                        close_checks(check_tables=True)
                        result = ReadResult(
                            status='incomplete',
                            code='WORK_LIMIT',
                            rows=(),
                            complete=False,
                            publication_id=publication_id,
                            source_progress=resolved.descriptor.source_progress,
                        )
                    elif unsupported_value:
                        close_checks(check_tables=True)
                        result = ReadResult(
                            status='unsupported',
                            code='INVALID_REQUEST',
                            rows=(),
                            complete=False,
                            publication_id=None,
                            source_progress=_EMPTY_PROGRESS,
                        )
                    else:
                        ordered_keys = sorted(buckets)
                        if after_group is not None:
                            ordered_keys = [k for k in ordered_keys if k > after_group]
                        ordered_rows = tuple(_group_row_from_key(k, len(buckets[k])) for k in ordered_keys)
                        _maybe_authorize_row(policy, resolved.descriptor, object_table, None, ctx)
                        close_checks(check_tables=True)
                        if len(ordered_rows) > limit:
                            page_rows = ordered_rows[:limit]
                            last_key = ordered_keys[limit - 1]
                            next_cursor = None
                            if can_continue:
                                next_cursor = _mint_cursor(
                                    policy,
                                    {
                                        'version': _CURSOR_VERSION,
                                        'operation': 'count',
                                        'publication_id': publication_id,
                                        'request_digest': req_digest,
                                        'principal': ctx.principal,
                                        'policy_revision': ctx.policy_revision,
                                        'after_group': [last_key[0], last_key[1]],
                                    },
                                    ctx,
                                )
                            result = ReadResult(
                                status='incomplete',
                                code='RESULT_LIMIT',
                                rows=page_rows,
                                complete=False,
                                publication_id=publication_id,
                                source_progress=resolved.descriptor.source_progress,
                                cursor=next_cursor,
                            )
                        else:
                            result = ReadResult(
                                status='ok',
                                code=None,
                                rows=ordered_rows,
                                complete=True,
                                publication_id=publication_id,
                                source_progress=resolved.descriptor.source_progress,
                            )
        return result
    except DelegationUnsupportedError:
        return ReadResult(
            status='unsupported',
            code='DELEGATION_UNSUPPORTED',
            rows=(),
            complete=False,
            publication_id=None,
            source_progress=_EMPTY_PROGRESS,
        )
    except PermissionError:
        return ReadResult(
            status='denied',
            code='NOT_PERMITTED',
            rows=(),
            complete=False,
            publication_id=None,
            source_progress=_EMPTY_PROGRESS,
        )
    except (StoreUnavailableError, ConnectionError, TimeoutError):
        return ReadResult(
            status='unavailable',
            code='STORE_UNAVAILABLE',
            rows=(),
            complete=False,
            publication_id=None,
            source_progress=_EMPTY_PROGRESS,
        )


def _parse_traverse_steps(steps: Any) -> Tuple[Tuple[int, str], ...]:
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
        if isinstance(item, Mapping) and set(item) == {'rel_type_id', 'direction'}:
            rel_type_id, direction = item['rel_type_id'], item['direction']
        elif hasattr(item, 'rel_type_id') and hasattr(item, 'direction'):
            rel_type_id, direction = item.rel_type_id, item.direction
        else:
            raise ResolutionError('Traversal step requires exact rel_type_id and direction')
        _check_signed64(rel_type_id, 'Traversal relationship type outside signed64 profile')
        if type(direction) is not str or direction not in _DIRECTION_COLUMNS:
            raise ResolutionError('Traversal direction must be out or in')
        parsed.append((rel_type_id, direction))
    return tuple(parsed)


def read_traverse_api(
    executor,
    backend,
    pins,
    vector,
    policy: ReadPolicy,
    *,
    publication_id: str,
    object_table: str,
    edge_table: str,
    source: str,
    start_type_id: int,
    start_id: int,
    steps: Sequence[Any],
    mode: str,
    context: ReadContext,
    supported_profiles: Sequence[str],
    supported_revisions: Mapping[str, Sequence[str]],
    limit: int = 100,
    work_limit: int = 1000,
    wait_ms: int = 0,
    minimum_progress: Optional[Mapping[str, Any]] = None,
    cursor: Optional[str] = None,
) -> ReadResult:
    """Resolve and execute a policy-enforced bounded 1- or 2-hop native traversal.

    Hidden start/intermediate/terminal objects and hidden edges (including any
    edge incident to a hidden endpoint) are excluded and read as authorized empty.
    """
    ctx = _check_context(context)
    _check_nonempty_str(source, 'Explicit traversal source identity required')
    _check_signed64(start_type_id, 'Traversal start type_id outside signed64 profile')
    _check_signed64(start_id, 'Traversal start id outside signed64 profile')
    parsed_steps = _parse_traverse_steps(steps)
    if type(mode) is not str or mode not in ('nodes', 'paths'):
        raise ResolutionError('Traversal mode must be nodes or paths')
    _check_bounds(limit=limit, work_limit=work_limit, wait_ms=wait_ms)
    required_progress = _parse_minimum_progress(minimum_progress)
    if (object_table == edge_table
            or object_table not in vector.targets
            or edge_table not in vector.targets):
        raise ResolutionError('Distinct object and edge targets in complete pin vector required')
    profiles = _check_profiles(supported_profiles)
    if cursor is not None and type(cursor) is not str:
        raise ResolutionError('Cursor must be a string when provided')

    refused = _pre_execution_policy(policy, ctx, 'traverse')
    if refused is not None:
        return refused

    quoted_object = quote_table_identifier(object_table)
    quoted_edge = quote_table_identifier(edge_table)

    try:
        with pins.hold(vector, context=ctx.backend_context):
            resolved = resolve_publication(
                backend,
                publication_id,
                {t: pair[0] for t, pair in vector.targets.items()},
                context=ctx.backend_context,
                supported_profiles=profiles,
                supported_revisions=supported_revisions,
            )
            profile = resolved.descriptor.profile
            if profile not in _LOOKUP_HASH_PROFILES:
                raise ResolutionError('Unsupported exact traversal carrier profile')
            if any(resolved.snapshots[t].version != pair[1] for t, pair in vector.targets.items()):
                raise ResolutionError('Publication does not match held original version vector')

            def bind() -> None:
                if policy.bind_descriptor(resolved.descriptor, vector, ctx) is not None:
                    raise ResolutionError('Original descriptor/pin custody incomplete')

            def close_checks(*, check_tables: bool) -> None:
                if check_tables:
                    _describe_uuid(executor, object_table, resolved.snapshots[object_table].uuid, 'Traversal')
                    _describe_uuid(executor, edge_table, resolved.snapshots[edge_table].uuid, 'Traversal')
                if backend.validate_descriptor(resolved.descriptor, ctx.backend_context) is not None:
                    raise ResolutionError('Current publication admission expired')
                if backend.authorize(ctx.backend_context, publication_id, tuple(vector.targets)) is not None:
                    raise ResolutionError('Current read authority incomplete')
                bind()

            bind()
            progress_issue = _evaluate_progress(resolved.descriptor, required_progress)
            if progress_issue is not None:
                status, code = progress_issue
                close_checks(check_tables=False)
                result = ReadResult(
                    status=status,
                    code=code,
                    rows=(),
                    complete=False,
                    publication_id=publication_id,
                    source_progress=resolved.descriptor.source_progress,
                )
            elif cursor is not None:
                close_checks(check_tables=False)
                result = ReadResult(
                    status='recovery_required',
                    code='CURSOR_INVALID',
                    rows=(),
                    complete=False,
                    publication_id=publication_id,
                    source_progress=resolved.descriptor.source_progress,
                )
            else:
                _describe_uuid(executor, object_table, resolved.snapshots[object_table].uuid, 'Traversal')
                _describe_uuid(executor, edge_table, resolved.snapshots[edge_table].uuid, 'Traversal')
                obj_version = resolved.snapshots[object_table].version
                edge_version = resolved.snapshots[edge_table].version
                start_raw = _lookup_entity_row(
                    executor,
                    table=object_table,
                    version=obj_version,
                    profile=profile,
                    kind='object',
                    source=source,
                    type_id=start_type_id,
                    entity_id=start_id,
                )
                start_ident = _identity_record(source, 'object', start_type_id, start_id)
                if start_raw is None or not _row_visible(policy, resolved.descriptor, object_table, start_ident, ctx):
                    _maybe_authorize_row(policy, resolved.descriptor, object_table, None, ctx)
                    close_checks(check_tables=True)
                    result = ReadResult(
                        status='ok',
                        code=None,
                        rows=(),
                        complete=True,
                        publication_id=publication_id,
                        source_progress=resolved.descriptor.source_progress,
                    )
                else:
                    rel1, dir1 = parsed_steps[0]
                    src1_type, src1_id, dst1_type, dst1_id = _DIRECTION_COLUMNS[dir1]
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
                            'LEFT JOIN ' + quoted_object + ' VERSION AS OF ' + str(obj_version) + ' n1 '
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
                            'rel1': str(rel1),
                            'start_type': str(start_type_id),
                            'start_id': str(start_id),
                        }
                    else:
                        rel2, dir2 = parsed_steps[1]
                        src2_type, src2_id, dst2_type, dst2_id = _DIRECTION_COLUMNS[dir2]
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
                            'LEFT JOIN ' + quoted_object + ' VERSION AS OF ' + str(obj_version) + ' n1 '
                            'ON n1.source_system=e1.source_system '
                            'AND n1.type_id=e1.' + dst1_type + ' AND n1.id=e1.' + dst1_id + ' '
                            'INNER JOIN ' + quoted_edge + ' VERSION AS OF ' + str(edge_version) + ' e2 '
                            'ON e2.source_system=e1.source_system '
                            'AND e2.rel_type_id=cast(:rel2 AS BIGINT) '
                            'AND e2.' + src2_type + '=e1.' + dst1_type + ' '
                            'AND e2.' + src2_id + '=e1.' + dst1_id + ' '
                            'LEFT JOIN ' + quoted_object + ' VERSION AS OF ' + str(obj_version) + ' n2 '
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
                            'rel1': str(rel1),
                            'rel2': str(rel2),
                            'start_type': str(start_type_id),
                            'start_id': str(start_id),
                        }

                    raw_rows = executor.query(sql, params).rows
                    if len(raw_rows) > work_limit:
                        close_checks(check_tables=True)
                        result = ReadResult(
                            status='incomplete',
                            code='WORK_LIMIT',
                            rows=(),
                            complete=False,
                            publication_id=publication_id,
                            source_progress=resolved.descriptor.source_progress,
                        )
                    else:
                        seen_edge_sequences = set()
                        decoded_paths = []
                        for item in raw_rows:
                            row = dict(item)
                            if row.get('e1_source_system') != source:
                                raise ResolutionError('Native traversal source mismatch')
                            e1_rel = _parse_signed64_text(row.get('e1_rel_type_id'), 'Invalid traversal edge type')
                            e1_id = _parse_signed64_text(row.get('e1_id'), 'Invalid traversal edge identity')
                            if e1_rel != rel1:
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

                            if len(parsed_steps) == 1:
                                edge_seq = (e1_key,)
                                if edge_seq in seen_edge_sequences:
                                    raise ResolutionError('Ambiguous native traversal identity')
                                seen_edge_sequences.add(edge_seq)
                                if (not _row_visible(policy, resolved.descriptor, edge_table, e1_rec, ctx)
                                        or not _row_visible(policy, resolved.descriptor, object_table, n1_rec, ctx)):
                                    continue
                                decoded_paths.append((edge_seq, n1_key, (start_ident, n1_rec), (e1_rec,)))
                            else:
                                if row.get('e2_source_system') != source:
                                    raise ResolutionError('Native traversal source mismatch')
                                e2_rel = _parse_signed64_text(row.get('e2_rel_type_id'), 'Invalid traversal edge type')
                                e2_id = _parse_signed64_text(row.get('e2_id'), 'Invalid traversal edge identity')
                                if e2_rel != parsed_steps[1][0]:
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
                                edge_seq = (e1_key, e2_key)
                                if edge_seq in seen_edge_sequences:
                                    raise ResolutionError('Ambiguous native traversal identity')
                                seen_edge_sequences.add(edge_seq)
                                if (not _row_visible(policy, resolved.descriptor, edge_table, e1_rec, ctx)
                                        or not _row_visible(policy, resolved.descriptor, object_table, n1_rec, ctx)
                                        or not _row_visible(policy, resolved.descriptor, edge_table, e2_rec, ctx)
                                        or not _row_visible(policy, resolved.descriptor, object_table, n2_rec, ctx)):
                                    continue
                                decoded_paths.append(
                                    (edge_seq, n2_key, (start_ident, n1_rec, n2_rec), (e1_rec, e2_rec))
                                )

                        _maybe_authorize_row(policy, resolved.descriptor, object_table, start_ident, ctx)
                        close_checks(check_tables=True)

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
                            result = ReadResult(
                                status='incomplete',
                                code='RESULT_LIMIT',
                                rows=ordered[:limit],
                                complete=False,
                                publication_id=publication_id,
                                source_progress=resolved.descriptor.source_progress,
                            )
                        else:
                            result = ReadResult(
                                status='ok',
                                code=None,
                                rows=ordered,
                                complete=True,
                                publication_id=publication_id,
                                source_progress=resolved.descriptor.source_progress,
                            )
        return result
    except DelegationUnsupportedError:
        return ReadResult(
            status='unsupported',
            code='DELEGATION_UNSUPPORTED',
            rows=(),
            complete=False,
            publication_id=None,
            source_progress=_EMPTY_PROGRESS,
        )
    except PermissionError:
        return ReadResult(
            status='denied',
            code='NOT_PERMITTED',
            rows=(),
            complete=False,
            publication_id=None,
            source_progress=_EMPTY_PROGRESS,
        )
    except (StoreUnavailableError, ConnectionError, TimeoutError):
        return ReadResult(
            status='unavailable',
            code='STORE_UNAVAILABLE',
            rows=(),
            complete=False,
            publication_id=None,
            source_progress=_EMPTY_PROGRESS,
        )


def execute_read(
    executor,
    backend,
    pins,
    vector,
    policy: ReadPolicy,
    *,
    publication_id: str,
    tables: Mapping[str, str],
    operation: str,
    args: Mapping[str, Any],
    context: ReadContext,
    supported_profiles: Sequence[str],
    supported_revisions: Mapping[str, Sequence[str]],
    limit: int = 100,
    work_limit: int = 1000,
    wait_ms: int = 0,
    minimum_progress: Optional[Mapping[str, Any]] = None,
    cursor: Optional[str] = None,
    continuation_supported: Optional[bool] = None,
) -> ReadResult:
    """Dispatch a CONTRACT-002 read request to the corresponding native executor."""
    if not isinstance(args, Mapping):
        raise ResolutionError('Read args must be a mapping')
    if type(operation) is not str:
        raise ResolutionError('Read operation must be a string')

    if operation == 'lookup':
        if set(args) != {'identity'}:
            raise ResolutionError('Lookup args require exact identity')
        source, kind, type_id, entity_id = _identity_tuple_from_mapping(args['identity'])
        role = 'object_current' if kind == 'object' else 'edge_current'
        if role not in tables:
            raise ResolutionError('Missing ' + role + ' table mapping')
        return read_lookup(
            executor, backend, pins, vector, policy,
            publication_id=publication_id,
            table=tables[role],
            kind=kind,
            source=source,
            type_id=type_id,
            entity_id=entity_id,
            context=context,
            supported_profiles=supported_profiles,
            supported_revisions=supported_revisions,
            object_table=tables.get('object_current'),
            limit=limit,
            work_limit=work_limit,
            wait_ms=wait_ms,
            minimum_progress=minimum_progress,
            cursor=cursor,
        )

    if operation == 'list':
        if set(args) != {'source_system', 'type_id', 'equals'}:
            raise ResolutionError('List args require exact source_system, type_id and equals')
        if 'object_current' not in tables:
            raise ResolutionError('Missing object_current table mapping')
        return read_list(
            executor, backend, pins, vector, policy,
            publication_id=publication_id,
            object_table=tables['object_current'],
            source=args['source_system'],
            type_id=args['type_id'],
            equals=args['equals'],
            context=context,
            supported_profiles=supported_profiles,
            supported_revisions=supported_revisions,
            limit=limit,
            work_limit=work_limit,
            wait_ms=wait_ms,
            minimum_progress=minimum_progress,
            cursor=cursor,
            continuation_supported=continuation_supported,
        )

    if operation == 'count':
        keys = set(args)
        if not ({'source_system', 'type_id', 'groupProperty'} <= keys <= {'source_system', 'type_id', 'groupProperty', 'related'}):
            raise ResolutionError('Count args require source_system, type_id, groupProperty and optional related')
        if 'object_current' not in tables:
            raise ResolutionError('Missing object_current table mapping')
        related = args.get('related')
        edge_table = tables.get('edge_current') if related is not None else None
        return read_count(
            executor, backend, pins, vector, policy,
            publication_id=publication_id,
            object_table=tables['object_current'],
            source=args['source_system'],
            type_id=args['type_id'],
            group_property=args['groupProperty'],
            related=related,
            edge_table=edge_table,
            context=context,
            supported_profiles=supported_profiles,
            supported_revisions=supported_revisions,
            limit=limit,
            work_limit=work_limit,
            wait_ms=wait_ms,
            minimum_progress=minimum_progress,
            cursor=cursor,
            continuation_supported=continuation_supported,
        )

    if operation == 'traverse':
        if set(args) != {'start', 'steps', 'mode'}:
            raise ResolutionError('Traverse args require exact start, steps and mode')
        source, kind, start_type_id, start_id = _identity_tuple_from_mapping(args['start'])
        if kind != 'object':
            raise ResolutionError('Traversal start must be an object identity')
        if 'object_current' not in tables or 'edge_current' not in tables:
            raise ResolutionError('Missing object_current or edge_current table mapping')
        return read_traverse_api(
            executor, backend, pins, vector, policy,
            publication_id=publication_id,
            object_table=tables['object_current'],
            edge_table=tables['edge_current'],
            source=source,
            start_type_id=start_type_id,
            start_id=start_id,
            steps=args['steps'],
            mode=args['mode'],
            context=context,
            supported_profiles=supported_profiles,
            supported_revisions=supported_revisions,
            limit=limit,
            work_limit=work_limit,
            wait_ms=wait_ms,
            minimum_progress=minimum_progress,
            cursor=cursor,
        )

    if operation in ('history', 'changes'):
        ctx = _check_context(context)
        _check_bounds(limit=limit, work_limit=work_limit, wait_ms=wait_ms)
        required_progress = _parse_minimum_progress(minimum_progress)
        if 'whole_source_history' not in tables:
            raise ResolutionError('Missing whole_source_history table mapping')
        refused = _pre_execution_policy(policy, ctx, operation)
        if refused is not None:
            return refused
        if cursor is not None and type(cursor) is not str:
            raise ResolutionError('Cursor must be a string when provided')
        try:
            if required_progress or cursor is not None:
                with pins.hold(vector, context=ctx.backend_context):
                    resolved = resolve_publication(
                        backend,
                        publication_id,
                        {t: pair[0] for t, pair in vector.targets.items()},
                        context=ctx.backend_context,
                        supported_profiles=_check_profiles(supported_profiles),
                        supported_revisions=supported_revisions,
                    )
                    if policy.bind_descriptor(resolved.descriptor, vector, ctx) is not None:
                        raise ResolutionError('Original descriptor/pin custody incomplete')
                    progress_issue = _evaluate_progress(resolved.descriptor, required_progress)
                    if progress_issue is not None:
                        status, code = progress_issue
                        return ReadResult(
                            status=status,
                            code=code,
                            rows=(),
                            complete=False,
                            publication_id=publication_id,
                            source_progress=resolved.descriptor.source_progress,
                        )
                    if cursor is not None:
                        return ReadResult(
                            status='recovery_required',
                            code='CURSOR_INVALID',
                            rows=(),
                            complete=False,
                            publication_id=publication_id,
                            source_progress=resolved.descriptor.source_progress,
                        )
            if operation == 'history':
                if set(args) != {'identity', 'entity_version'}:
                    raise ResolutionError('History args require exact identity and entity_version')
                source, kind, type_id, entity_id = _identity_tuple_from_mapping(args['identity'])
                hist = read_history(
                    executor, backend, pins, vector, policy,
                    publication_id=publication_id,
                    history_table=tables['whole_source_history'],
                    source=source,
                    kind=kind,
                    type_id=type_id,
                    entity_id=entity_id,
                    entity_version=args['entity_version'],
                    context=ctx.backend_context,
                    supported_profiles=supported_profiles,
                    supported_revisions=supported_revisions,
                    limit=limit,
                    work_limit=work_limit,
                )
            else:
                if set(args) != {'feed', 'epoch', 'after'}:
                    raise ResolutionError('Changes args require exact feed, epoch and after')
                hist = read_changes(
                    executor, backend, pins, vector, policy,
                    publication_id=publication_id,
                    history_table=tables['whole_source_history'],
                    feed=args['feed'],
                    epoch=args['epoch'],
                    after=args['after'],
                    context=ctx.backend_context,
                    supported_profiles=supported_profiles,
                    supported_revisions=supported_revisions,
                    limit=limit,
                    work_limit=work_limit,
                )
            return ReadResult(
                status=hist.status,
                code=hist.code,
                rows=hist.rows,
                complete=hist.complete,
                publication_id=hist.publication_id,
                source_progress=hist.source_progress,
            )
        except DelegationUnsupportedError:
            return ReadResult(
                status='unsupported',
                code='DELEGATION_UNSUPPORTED',
                rows=(),
                complete=False,
                publication_id=None,
                source_progress=_EMPTY_PROGRESS,
            )
        except PermissionError:
            return ReadResult(
                status='denied',
                code='NOT_PERMITTED',
                rows=(),
                complete=False,
                publication_id=None,
                source_progress=_EMPTY_PROGRESS,
            )
        except (StoreUnavailableError, ConnectionError, TimeoutError):
            return ReadResult(
                status='unavailable',
                code='STORE_UNAVAILABLE',
                rows=(),
                complete=False,
                publication_id=None,
                source_progress=_EMPTY_PROGRESS,
            )

    return ReadResult(
        status='unsupported',
        code='INVALID_REQUEST',
        rows=(),
        complete=False,
        publication_id=None,
        source_progress=_EMPTY_PROGRESS,
    )
