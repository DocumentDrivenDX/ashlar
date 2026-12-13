# SPDX-License-Identifier: MIT OR Apache-2.0
"""Resolver-bound native consumer read API (CONTRACT-002) under pin custody.

Implements the 2026-12-12 owner-accepted native read boundary (PRD Q11):
- Bounded `lookup`, `list`, `traverse`, `count` (including related-property
  distinct-start count), `history`, and `changes` under one immutable complete
  publication and active pin custody.
- Explicit `RESULT_LIMIT` and `WORK_LIMIT` caps: `work_limit` counts only items
  visible to the caller so hidden rows never toggle `ok` vs `WORK_LIMIT`, and
  oversized results are cut off and marked `status='incomplete'`,
  `complete=False`, never complete.
- No waiting on `minimumProgress`: a behind feed returns immediate
  `status='not_ready'`, `code='PROGRESS_BEHIND'` so the caller retries.
- Disclosure and policy rules evaluated via an injected `ReadPolicy` port:
  hidden rows read as `ok`/empty, edges with hidden endpoints are excluded,
  visibility is checked before payload parsing/validation so corrupt hidden rows
  never raise, hidden properties are denied (`denied`/`NOT_PERMITTED`) uniformly
  for filters/groups and redacted from both `props_json` and `retained_json` on
  emitted rows, store failures after authorization classify as
  `unavailable`/`STORE_UNAVAILABLE`, unsupported delegation refuses with
  `unsupported`/`DELEGATION_UNSUPPORTED` without service-principal fallback,
  invalid request bounds/shapes return `unsupported`/`INVALID_REQUEST`, and
  cursors are always HMAC-signed and bound to the policy port's authoritative
  effective policy revision (`recovery_required`/`CURSOR_INVALID` on change).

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

from .native import quote_table_identifier
from .publication import ResolutionError, resolve_publication

_SIGNED64_MIN = -(2**63)
_SIGNED64_MAX = 2**63 - 1
_CANONICAL_INT = re.compile(r'0|-?[1-9][0-9]*')
_CANONICAL_NONNEG_INT = re.compile(r'0|[1-9][0-9]*')
_HEX64 = re.compile(r'[0-9a-f]{64}')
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
_MIN_CURSOR_SECRET_BYTES = 16
_CURSOR_VERSION = 'ashlar-read-cursor/0.1'
_EMPTY_PROGRESS: Mapping[str, Any] = MappingProxyType({})


class StoreUnavailableError(RuntimeError):
    """Backing store or query executor is unavailable after authorization."""


class DelegationUnsupportedError(RuntimeError):
    """Authenticated end-user delegation is unsupported; never fall back."""


class _InvalidRequestError(ValueError):
    """Caller request bound or shape violates CONTRACT-002."""


@dataclass(frozen=True)
class ReadContext:
    """Authenticated caller principal and caller-supplied context metadata.

    Effective policy revision is stated authoritatively by the policy port via
    `policy.effective_policy_revision(context)`, not trusted from caller text.
    """
    principal: str
    policy_revision: str
    custody_context: Any = None

    def __post_init__(self) -> None:
        _check_request_str(self.principal, 'Explicit read principal required')
        _check_request_str(self.policy_revision, 'Explicit policy revision required')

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
        _check_request_signed64(self.rel_type_id, 'Related count relationship type outside signed64 profile')
        if type(self.direction) is not str or self.direction not in _DIRECTION_COLUMNS:
            raise _InvalidRequestError('Related count direction must be out or in')
        _check_request_str(self.group_property, 'Explicit related count groupProperty required')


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
    property admission, effective policy revision identity, row visibility, and
    signed cursor encoding/decoding.
    """
    def bind_descriptor(self, descriptor: Any, vector: Any, context: Any) -> None: ...
    def check_delegation(self, context: ReadContext, operation: str) -> None: ...
    def authorize_operation(self, context: ReadContext, operation: str) -> None: ...
    def effective_policy_revision(self, context: ReadContext) -> str: ...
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
        policy_revision: str = 'policy1',
        hidden_identities: Iterable[Mapping[str, Any]] = (),
        hidden_properties: Iterable[str] = (),
        continuation_supported: bool = False,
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
        _check_nonempty_str(policy_revision, 'Policy policy_revision must be non-empty string')
        if cursor_secret is not None:
            if type(cursor_secret) is not bytes or len(cursor_secret) < _MIN_CURSOR_SECRET_BYTES:
                raise ResolutionError(
                    'cursor_secret must be bytes of at least ' + str(_MIN_CURSOR_SECRET_BYTES) + ' bytes'
                )
        elif continuation_supported:
            raise ResolutionError('Explicit cursor_secret required when continuation_supported is True')

        self._bind_descriptor_fn = bind_descriptor_fn
        self._authorize_row_fn = authorize_row_fn
        self.delegation_supported = delegation_supported
        self._policy_revision = policy_revision
        if type(operation_allowed) is bool:
            self._operation_allowed: Any = operation_allowed
        elif isinstance(operation_allowed, Collection) and not isinstance(operation_allowed, (str, bytes)):
            self._operation_allowed = frozenset(operation_allowed)
        else:
            raise ResolutionError('operation_allowed must be bool or collection of operation names')

        hidden_ids = set()
        for ident in hidden_identities:
            hidden_ids.add(_identity_tuple_from_mapping(ident, error_cls=ResolutionError))
        self._hidden_identities = frozenset(hidden_ids)

        hidden_props = set()
        for prop in hidden_properties:
            hidden_props.add(_check_nonempty_str(prop, 'Hidden property name must be non-empty string'))
        self._hidden_properties = frozenset(hidden_props)

        self.continuation_supported = continuation_supported
        self._cursor_secret = cursor_secret

        self._earliest_after: dict[Tuple[str, str], str] = {}
        if earliest_after_by_feed is not None:
            for key, value in earliest_after_by_feed.items():
                feed, epoch = key
                _check_nonempty_str(feed, 'Invalid feed name in earliest_after_by_feed')
                _check_nonempty_str(epoch, 'Invalid epoch in earliest_after_by_feed')
                _parse_nonnegative_signed64_text(value, 'Invalid earliest_after value')
                self._earliest_after[(feed, epoch)] = value

        # Bind the authoritative effective revision to both the revision label
        # and the canonical digest of the actual enforced rules so any rule
        # change invalidates existing cursors even if caller strings do not change.
        rules_fingerprint = hashlib.sha256(
            json.dumps(
                {
                    'policy_revision': self._policy_revision,
                    'operation_allowed': (
                        self._operation_allowed
                        if type(self._operation_allowed) is bool
                        else sorted(self._operation_allowed)
                    ),
                    'hidden_identities': sorted(self._hidden_identities),
                    'hidden_properties': sorted(self._hidden_properties),
                    'earliest_after': sorted(
                        [feed, epoch, pos] for (feed, epoch), pos in self._earliest_after.items()
                    ),
                },
                sort_keys=True,
                separators=(',', ':'),
                ensure_ascii=False,
            ).encode('utf-8')
        ).hexdigest()
        self._effective_revision = self._policy_revision + ':' + rules_fingerprint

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

    def effective_policy_revision(self, context: ReadContext) -> str:
        return self._effective_revision

    def is_property_visible(self, context: ReadContext, property_name: str) -> bool:
        return property_name not in self._hidden_properties

    def is_row_visible(
        self, descriptor: Any, table: str, identity: Mapping[str, Any], context: ReadContext
    ) -> bool:
        return _identity_tuple_from_mapping(identity, error_cls=ResolutionError) not in self._hidden_identities

    def authorize_row(self, descriptor: Any, table: str, row: Any, context: Any) -> None:
        if self._authorize_row_fn is not None:
            ctx = context.backend_context if isinstance(context, ReadContext) else context
            return self._authorize_row_fn(descriptor, table, row, ctx)
        return None

    def feed_earliest_after(self, descriptor: Any, feed: str, epoch: str, context: Any) -> Optional[str]:
        return self._earliest_after.get((feed, epoch))

    def encode_cursor(self, payload: Mapping[str, Any], context: ReadContext) -> str:
        if self._cursor_secret is None:
            raise ResolutionError('Signed cursor encoding requires cursor_secret')
        return _encode_cursor_payload(payload, secret=self._cursor_secret)

    def decode_cursor(self, token: str, context: ReadContext) -> Optional[Mapping[str, Any]]:
        if self._cursor_secret is None:
            return None
        return _decode_cursor_payload(token, secret=self._cursor_secret)


def _invalid_request_result() -> ReadResult:
    return ReadResult(
        status='unsupported',
        code='INVALID_REQUEST',
        rows=(),
        complete=False,
        publication_id=None,
        source_progress=_EMPTY_PROGRESS,
    )


def _check_nonempty_str(value: Any, message: str) -> str:
    if type(value) is not str or not value or '\x00' in value:
        raise ResolutionError(message)
    return value


def _check_request_str(value: Any, message: str) -> str:
    if type(value) is not str or not value or '\x00' in value:
        raise _InvalidRequestError(message)
    return value


def _check_signed64(value: Any, message: str) -> int:
    if type(value) is not int or not _SIGNED64_MIN <= value <= _SIGNED64_MAX:
        raise ResolutionError(message)
    return value


def _check_request_signed64(value: Any, message: str) -> int:
    if type(value) is not int or not _SIGNED64_MIN <= value <= _SIGNED64_MAX:
        raise _InvalidRequestError(message)
    return value


def _check_request_nonnegative_signed64(value: Any, message: str) -> int:
    if type(value) is not int or not 0 <= value <= _SIGNED64_MAX:
        raise _InvalidRequestError(message)
    return value


def _parse_signed64_text(value: Any, message: str) -> int:
    if type(value) is not str or len(value) > 20 or not _CANONICAL_INT.fullmatch(value):
        raise ResolutionError(message)
    parsed = int(value)
    if not _SIGNED64_MIN <= parsed <= _SIGNED64_MAX:
        raise ResolutionError(message)
    return parsed


def _parse_nonnegative_signed64_text(
    value: Any, message: str, *, error_cls: type = ResolutionError
) -> int:
    if type(value) is not str or len(value) > 19 or not _CANONICAL_NONNEG_INT.fullmatch(value):
        raise error_cls(message)
    parsed = int(value)
    if not 0 <= parsed <= _SIGNED64_MAX:
        raise error_cls(message)
    return parsed


def _check_context(context: Any) -> ReadContext:
    if not isinstance(context, ReadContext):
        raise _InvalidRequestError('Explicit ReadContext required')
    return context


def _check_bounds(*, limit: Any, work_limit: Any, wait_ms: Any) -> Tuple[int, int, int]:
    if type(limit) is not int or not 1 <= limit <= _MAX_LIMIT:
        raise _InvalidRequestError('Read limit must be an integer between 1 and 100')
    if type(work_limit) is not int or not 1 <= work_limit <= _MAX_WORK_LIMIT:
        raise _InvalidRequestError('Read work_limit must be a bounded positive integer')
    if type(wait_ms) is not int or not 0 <= wait_ms <= _MAX_WAIT_MS:
        raise _InvalidRequestError('Read wait_ms must be an integer between 0 and 30000')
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


def _identity_tuple_from_mapping(
    ident: Any, *, error_cls: type = _InvalidRequestError
) -> Tuple[str, str, int, int]:
    if not isinstance(ident, Mapping) or set(ident) != {'source_system', 'entity_kind', 'type_id', 'id'}:
        raise error_cls('Canonical entity identity requires source_system, entity_kind, type_id, id')
    source = ident['source_system']
    if type(source) is not str or not source or '\x00' in source:
        raise error_cls('Invalid identity source_system')
    kind = ident['entity_kind']
    if type(kind) is not str or kind not in ('object', 'edge'):
        raise error_cls('Invalid identity entity_kind')
    type_id = ident['type_id']
    entity_id = ident['id']
    if type(type_id) is not int or not _SIGNED64_MIN <= type_id <= _SIGNED64_MAX:
        raise error_cls('Invalid identity type_id')
    if type(entity_id) is not int or not _SIGNED64_MIN <= entity_id <= _SIGNED64_MAX:
        raise error_cls('Invalid identity id')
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
        raise _InvalidRequestError('minimum_progress must be a mapping')
    parsed = []
    for feed, entry in minimum_progress.items():
        _check_request_str(feed, 'Invalid minimum_progress feed name')
        if not isinstance(entry, Mapping) or set(entry) != {'epoch', 'position'}:
            raise _InvalidRequestError('minimum_progress entry requires exact epoch and position')
        epoch = _check_request_str(entry['epoch'], 'Invalid minimum_progress epoch')
        pos = _parse_nonnegative_signed64_text(
            entry['position'], 'Invalid minimum_progress position', error_cls=_InvalidRequestError
        )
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


def _effective_policy_revision(policy: ReadPolicy, context: ReadContext) -> str:
    hook = getattr(policy, 'effective_policy_revision', None)
    if not callable(hook):
        raise ResolutionError('Policy port must provide effective_policy_revision(context)')
    rev = hook(context)
    return _check_nonempty_str(rev, 'Policy effective_policy_revision must be non-empty string')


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


def _redact_json_value(value: Any, policy: ReadPolicy, context: ReadContext) -> Tuple[Any, bool]:
    if isinstance(value, dict):
        redacted = {}
        changed = False
        for key, item in value.items():
            if policy.is_property_visible(context, key) is True:
                clean_item, item_changed = _redact_json_value(item, policy, context)
                redacted[key] = clean_item
                if item_changed:
                    changed = True
            else:
                changed = True
        return redacted, changed
    if isinstance(value, list):
        items = []
        changed = False
        for elem in value:
            clean_elem, elem_changed = _redact_json_value(elem, policy, context)
            items.append(clean_elem)
            if elem_changed:
                changed = True
        return items, changed
    return value, False


def _redact_json_object(raw_json: str, parsed_dict: dict, policy: ReadPolicy, context: ReadContext) -> str:
    if not parsed_dict:
        return raw_json
    redacted, changed = _redact_json_value(parsed_dict, policy, context)
    if not changed:
        return raw_json
    return json.dumps(redacted, ensure_ascii=False, separators=(',', ':'))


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
            raise _InvalidRequestError(message)
        return value
    if isinstance(value, list):
        return [_validate_json_value(item, message) for item in value]
    if isinstance(value, Mapping):
        out = {}
        for k, v in value.items():
            if type(k) is not str:
                raise _InvalidRequestError(message)
            out[k] = _validate_json_value(v, message)
        return out
    raise _InvalidRequestError(message)


def _request_digest(operation: str, canonical_args: Mapping[str, Any]) -> str:
    encoded = json.dumps(
        {'operation': operation, 'args': canonical_args},
        sort_keys=True,
        separators=(',', ':'),
        ensure_ascii=False,
        allow_nan=False,
    ).encode('utf-8')
    return hashlib.sha256(encoded).hexdigest()


def _encode_cursor_payload(payload: Mapping[str, Any], *, secret: bytes) -> str:
    if type(secret) is not bytes or len(secret) < _MIN_CURSOR_SECRET_BYTES:
        raise ResolutionError('Signed cursor encoding requires a secret of at least 16 bytes')
    body = json.dumps(payload, sort_keys=True, separators=(',', ':'), ensure_ascii=False).encode('utf-8')
    token = base64.urlsafe_b64encode(body).decode('ascii')
    mac = hmac.new(secret, body, hashlib.sha256).hexdigest()
    return token + '.' + mac


def _decode_cursor_payload(token: str, *, secret: bytes) -> Optional[Mapping[str, Any]]:
    if type(secret) is not bytes or len(secret) < _MIN_CURSOR_SECRET_BYTES:
        return None
    if type(token) is not str or not token or '.' not in token:
        return None
    b64_part, mac_part = token.rsplit('.', 1)
    if not b64_part or not _HEX64.fullmatch(mac_part):
        return None
    try:
        body = base64.urlsafe_b64decode(b64_part.encode('ascii'))
    except Exception:
        return None
    expected_mac = hmac.new(secret, body, hashlib.sha256).hexdigest()
    if not hmac.compare_digest(expected_mac, mac_part):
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
    if not callable(hook):
        raise ResolutionError('Policy port must provide signed encode_cursor when continuation is supported')
    token = hook(payload, context)
    return _check_nonempty_str(token, 'Policy encode_cursor must return non-empty string')


def _decode_and_validate_cursor(
    policy: Any,
    cursor: str,
    *,
    operation: str,
    publication_id: str,
    request_digest: str,
    effective_policy_revision: str,
    context: ReadContext,
) -> Optional[Mapping[str, Any]]:
    if type(cursor) is not str or not cursor:
        return None
    hook = getattr(policy, 'decode_cursor', None)
    if not callable(hook):
        return None
    payload = hook(cursor, context)
    if not isinstance(payload, Mapping):
        return None
    if payload.get('version') != _CURSOR_VERSION:
        return None
    if payload.get('publication_id') != publication_id:
        return None
    if payload.get('principal') != context.principal:
        return None
    if payload.get('policy_revision') != effective_policy_revision:
        return None
    if payload.get('operation') != operation:
        return None
    if payload.get('request_digest') != request_digest:
        return None
    return payload


def _resolve_continuation_flag(policy: Any, continuation_supported: Optional[bool]) -> bool:
    if continuation_supported is not None:
        if type(continuation_supported) is not bool:
            raise _InvalidRequestError('continuation_supported must be a bool')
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
    include_payload: bool = True,
) -> Optional[dict]:
    quoted = quote_table_identifier(table)
    typed = 'type_id' if kind == 'object' else 'rel_type_id'
    payload_cols = (
        ',cast(entity_version AS STRING) AS entity_version,props_json,retained_json'
        if include_payload else ''
    )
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
            'cast(id AS STRING) AS id'
            + payload_cols + ',lookup_hash' + extra_cols + ' '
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
            'cast(id AS STRING) AS id'
            + payload_cols + ','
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


def _validate_manifest_feed_retention(descriptor: Any) -> Mapping[str, Tuple[str, int]]:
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


def _effective_earliest_after(
    descriptor: Any,
    retention_map: Mapping[str, Tuple[str, int]],
    policy: Any,
    feed: str,
    epoch: str,
    context: ReadContext,
) -> int:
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
    return max(manifest_floor, policy_floor)


def _extract_history_identity_and_endpoints(
    raw_row: Mapping[str, Any]
) -> Tuple[dict, Mapping[str, Any], Optional[Tuple[Mapping[str, Any], ...]]]:
    """Parse change_json identity and endpoints for visibility gating before payload checks."""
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
        parsed_eps = []
        for ep in raw_endpoints:
            if not isinstance(ep, dict) or set(ep) != {'source', 'kind', 'type_id', 'id'}:
                raise ResolutionError('Invalid edge history endpoint')
            if ep['source'] != source or ep['kind'] != 'object':
                raise ResolutionError('Invalid edge history endpoint authority')
            ep_type = _check_signed64(ep['type_id'], 'Invalid edge history endpoint type_id')
            ep_id = _check_signed64(ep['id'], 'Invalid edge history endpoint id')
            parsed_eps.append(_identity_record(source, 'object', ep_type, ep_id))
        endpoints = tuple(parsed_eps)
    return change, ident, endpoints


def _finish_visible_history_row(
    raw_row: Mapping[str, Any],
    change: dict,
    ident: Mapping[str, Any],
    endpoints: Optional[Tuple[Mapping[str, Any], ...]],
    *,
    require_position: bool,
    policy: ReadPolicy,
    context: ReadContext,
) -> Mapping[str, Any]:
    """Validate full history carrier and redact hidden properties on a visible entry."""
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
    version = state.get('version')
    if type(version) is not int or not 0 <= version <= _SIGNED64_MAX:
        raise ResolutionError('Invalid history entity version')
    schema_revision = _check_nonempty_str(state.get('schema_revision'), 'Invalid history schema_revision')
    props_json = state.get('props_json')
    retained_json = state.get('retained_json')
    props_dict = _strict_json_object(props_json, 'Invalid history props_json')
    retained_dict = _strict_json_object(retained_json, 'Invalid history retained_json')

    redacted_props = _redact_json_object(props_json, props_dict, policy, context)
    redacted_retained = _redact_json_object(retained_json, retained_dict, policy, context)

    return MappingProxyType({
        'feed': feed,
        'epoch': epoch,
        'position': position,
        'delivery_id': delivery_id,
        'operation': operation,
        'identity': ident,
        'entity_version': version,
        'schema_revision': schema_revision,
        'props_json': redacted_props,
        'retained_json': redacted_retained,
        'endpoints': endpoints,
    })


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
    try:
        ctx = _check_context(context)
        if type(kind) is not str or kind not in ('object', 'edge'):
            raise _InvalidRequestError('Explicit lookup entity kind required')
        _check_request_str(source, 'Explicit lookup source identity required')
        _check_request_signed64(type_id, 'Lookup type_id outside signed64 profile')
        _check_request_signed64(entity_id, 'Lookup id outside signed64 profile')
        _check_bounds(limit=limit, work_limit=work_limit, wait_ms=wait_ms)
        required_progress = _parse_minimum_progress(minimum_progress)
        if cursor is not None and type(cursor) is not str:
            raise _InvalidRequestError('Cursor must be a string when provided')
    except _InvalidRequestError:
        return _invalid_request_result()

    if table not in vector.targets:
        raise ResolutionError('Lookup target absent from complete pin vector')
    profiles = _check_profiles(supported_profiles)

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
                ident = _identity_record(source, kind, type_id, entity_id)
                # Check requested identity visibility BEFORE reading or parsing payload.
                if not _row_visible(policy, resolved.descriptor, table, ident, ctx):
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
                    raw = _lookup_entity_row(
                        executor,
                        table=table,
                        version=resolved.snapshots[table].version,
                        profile=profile,
                        kind=kind,
                        source=source,
                        type_id=type_id,
                        entity_id=entity_id,
                        include_payload=True,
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
                        visible = True
                        src_type = src_id = dst_type = dst_id = 0
                        if kind == 'edge':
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
                            entity_version = _parse_nonnegative_signed64_text(
                                raw.get('entity_version'), 'Invalid entity_version carrier'
                            )
                            props_json = raw.get('props_json')
                            retained_json = raw.get('retained_json')
                            props_dict = _strict_json_object(props_json, 'Invalid entity props_json')
                            retained_dict = _strict_json_object(retained_json, 'Invalid entity retained_json')
                            redacted_props = _redact_json_object(props_json, props_dict, policy, ctx)
                            redacted_retained = _redact_json_object(retained_json, retained_dict, policy, ctx)
                            if kind == 'object':
                                emitted = MappingProxyType({
                                    'source_system': source,
                                    'type_id': type_id,
                                    'id': entity_id,
                                    'entity_version': entity_version,
                                    'props_json': redacted_props,
                                    'retained_json': redacted_retained,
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
                                    'retained_json': redacted_retained,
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
    try:
        ctx = _check_context(context)
        _check_request_str(source, 'Explicit list source identity required')
        _check_request_signed64(type_id, 'List type_id outside signed64 profile')
        if equals is None:
            equals_dict: dict[str, Any] = {}
        elif isinstance(equals, Mapping):
            equals_dict = {}
            for k, v in equals.items():
                _check_request_str(k, 'List equals filter property name must be non-empty string')
                equals_dict[k] = _validate_json_value(v, 'List equals filter value must be finite JSON')
        else:
            raise _InvalidRequestError('List equals filter must be a mapping')
        _check_bounds(limit=limit, work_limit=work_limit, wait_ms=wait_ms)
        required_progress = _parse_minimum_progress(minimum_progress)
        can_continue = _resolve_continuation_flag(policy, continuation_supported)
        if cursor is not None and type(cursor) is not str:
            raise _InvalidRequestError('Cursor must be a string when provided')
    except _InvalidRequestError:
        return _invalid_request_result()

    if object_table not in vector.targets:
        raise ResolutionError('List target absent from complete pin vector')
    profiles = _check_profiles(supported_profiles)

    refused = _pre_execution_policy(policy, ctx, 'list', referenced_properties=equals_dict.keys())
    if refused is not None:
        return refused

    effective_rev = _effective_policy_revision(policy, ctx)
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
                        effective_policy_revision=effective_rev,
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
                        'ORDER BY id ASC'
                    )
                    raw_rows = executor.query(sql, params).rows
                    seen_ids = set()
                    matched = []
                    visible_examined = 0
                    work_exceeded = False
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

                        ident = _identity_record(source, 'object', type_id, row_id)
                        # Check visibility before counting work or parsing row payloads.
                        if not _row_visible(policy, resolved.descriptor, object_table, ident, ctx):
                            continue
                        visible_examined += 1
                        if visible_examined > work_limit:
                            work_exceeded = True
                            break

                        row_version = _parse_nonnegative_signed64_text(
                            row.get('entity_version'), 'Invalid list entity_version'
                        )
                        props_json = row.get('props_json')
                        retained_json = row.get('retained_json')
                        props_dict = _strict_json_object(props_json, 'Invalid list props_json')
                        retained_dict = _strict_json_object(retained_json, 'Invalid list retained_json')

                        if equals_dict:
                            if any(
                                k not in props_dict or not _exact_value_equals(props_dict[k], v)
                                for k, v in equals_dict.items()
                            ):
                                continue
                        redacted_props = _redact_json_object(props_json, props_dict, policy, ctx)
                        redacted_retained = _redact_json_object(retained_json, retained_dict, policy, ctx)
                        emitted = MappingProxyType({
                            'source_system': source,
                            'type_id': type_id,
                            'id': row_id,
                            'entity_version': row_version,
                            'props_json': redacted_props,
                            'retained_json': redacted_retained,
                        })
                        matched.append((row_id, emitted))

                    if work_exceeded:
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
                                        'policy_revision': effective_rev,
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
    raise _InvalidRequestError('Related count requires exact rel_type_id, direction and groupProperty')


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
    try:
        ctx = _check_context(context)
        _check_request_str(source, 'Explicit count source identity required')
        _check_request_signed64(type_id, 'Count type_id outside signed64 profile')
        _check_request_str(group_property, 'Explicit count groupProperty required')
        related_spec = _parse_related_spec(related)
        _check_bounds(limit=limit, work_limit=work_limit, wait_ms=wait_ms)
        required_progress = _parse_minimum_progress(minimum_progress)
        can_continue = _resolve_continuation_flag(policy, continuation_supported)
        if cursor is not None and type(cursor) is not str:
            raise _InvalidRequestError('Cursor must be a string when provided')
    except _InvalidRequestError:
        return _invalid_request_result()

    if object_table not in vector.targets:
        raise ResolutionError('Count object target absent from complete pin vector')
    if related_spec is not None:
        if (edge_table is None or edge_table == object_table
                or edge_table not in vector.targets):
            raise ResolutionError('Distinct object and edge targets in complete pin vector required')
    profiles = _check_profiles(supported_profiles)

    referenced_props = [group_property]
    if related_spec is not None and related_spec.group_property != group_property:
        referenced_props.append(related_spec.group_property)
    refused = _pre_execution_policy(policy, ctx, 'count', referenced_properties=referenced_props)
    if refused is not None:
        return refused

    effective_rev = _effective_policy_revision(policy, ctx)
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
                        effective_policy_revision=effective_rev,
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
                    visible_examined = 0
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
                            'ORDER BY id ASC'
                        )
                        raw_rows = executor.query(sql, {'source': source, 'type_id': str(type_id)}).rows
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

                            ident = _identity_record(source, 'object', type_id, row_id)
                            # Check visibility before counting work or parsing props_json.
                            if not _row_visible(policy, resolved.descriptor, object_table, ident, ctx):
                                continue
                            visible_examined += 1
                            if visible_examined > work_limit:
                                work_exceeded = True
                                break
                            props_dict = _strict_json_object(row.get('props_json'), 'Invalid count props_json')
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
                            'ORDER BY s.id ASC, e.id ASC'
                        )
                        raw_rows = executor.query(
                            sql,
                            {
                                'source': source,
                                'type_id': str(type_id),
                                'rel_type_id': str(related_spec.rel_type_id),
                            },
                        ).rows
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
                            pair_key = (s_id, e_rel, e_id)
                            if pair_key in seen_pairs:
                                raise ResolutionError('Ambiguous native related count identity')
                            seen_pairs.add(pair_key)

                            s_ident = _identity_record(source, 'object', s_type, s_id)
                            e_ident = _identity_record(source, 'edge', e_rel, e_id)
                            t_ident = _identity_record(source, 'object', e_dst_type, e_dst_id)
                            # Check visibility of start, edge, and target BEFORE work_limit or payload checks.
                            if (not _row_visible(policy, resolved.descriptor, object_table, s_ident, ctx)
                                    or not _row_visible(policy, resolved.descriptor, edge_table, e_ident, ctx)
                                    or not _row_visible(policy, resolved.descriptor, object_table, t_ident, ctx)):
                                continue
                            visible_examined += 1
                            if visible_examined > work_limit:
                                work_exceeded = True
                                break

                            if row.get('t_type_id') is None or row.get('t_id') is None:
                                raise ResolutionError('Typed graph endpoint absent from pinned publication')
                            t_type = _parse_signed64_text(row.get('t_type_id'), 'Invalid related count target type')
                            t_id = _parse_signed64_text(row.get('t_id'), 'Invalid related count target id')
                            if (t_type, t_id) != (e_dst_type, e_dst_id):
                                raise ResolutionError('Related count endpoint carrier mismatch')
                            t_props = _strict_json_object(row.get('t_props_json'), 'Invalid related count props_json')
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
                        result = _invalid_request_result()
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
                                        'policy_revision': effective_rev,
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
        raise _InvalidRequestError('Traversal steps must be a 1- or 2-item sequence')
    try:
        items = tuple(steps)
    except TypeError as exc:
        raise _InvalidRequestError('Traversal steps must be a 1- or 2-item sequence') from exc
    if len(items) not in (1, 2):
        raise _InvalidRequestError('Bounded traversal requires 1 or 2 steps')
    parsed = []
    for item in items:
        if isinstance(item, Mapping) and set(item) == {'rel_type_id', 'direction'}:
            rel_type_id, direction = item['rel_type_id'], item['direction']
        elif hasattr(item, 'rel_type_id') and hasattr(item, 'direction'):
            rel_type_id, direction = item.rel_type_id, item.direction
        else:
            raise _InvalidRequestError('Traversal step requires exact rel_type_id and direction')
        _check_request_signed64(rel_type_id, 'Traversal relationship type outside signed64 profile')
        if type(direction) is not str or direction not in _DIRECTION_COLUMNS:
            raise _InvalidRequestError('Traversal direction must be out or in')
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
    edge incident to a hidden endpoint) are excluded before work counting or
    endpoint payload checks and read as authorized empty.
    """
    try:
        ctx = _check_context(context)
        _check_request_str(source, 'Explicit traversal source identity required')
        _check_request_signed64(start_type_id, 'Traversal start type_id outside signed64 profile')
        _check_request_signed64(start_id, 'Traversal start id outside signed64 profile')
        parsed_steps = _parse_traverse_steps(steps)
        if type(mode) is not str or mode not in ('nodes', 'paths'):
            raise _InvalidRequestError('Traversal mode must be nodes or paths')
        _check_bounds(limit=limit, work_limit=work_limit, wait_ms=wait_ms)
        required_progress = _parse_minimum_progress(minimum_progress)
        if cursor is not None and type(cursor) is not str:
            raise _InvalidRequestError('Cursor must be a string when provided')
    except _InvalidRequestError:
        return _invalid_request_result()

    if (object_table == edge_table
            or object_table not in vector.targets
            or edge_table not in vector.targets):
        raise ResolutionError('Distinct object and edge targets in complete pin vector required')
    profiles = _check_profiles(supported_profiles)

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
                start_ident = _identity_record(source, 'object', start_type_id, start_id)
                if not _row_visible(policy, resolved.descriptor, object_table, start_ident, ctx):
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
                    start_raw = _lookup_entity_row(
                        executor,
                        table=object_table,
                        version=obj_version,
                        profile=profile,
                        kind='object',
                        source=source,
                        type_id=start_type_id,
                        entity_id=start_id,
                        include_payload=False,
                    )
                    if start_raw is None:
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
                                'ORDER BY e1.rel_type_id ASC, e1.id ASC'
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
                                'ORDER BY e1.rel_type_id ASC, e1.id ASC, e2.rel_type_id ASC, e2.id ASC'
                            )
                            params = {
                                'source': source,
                                'rel1': str(rel1),
                                'rel2': str(rel2),
                                'start_type': str(start_type_id),
                                'start_id': str(start_id),
                            }

                        raw_rows = executor.query(sql, params).rows
                        seen_edge_sequences = set()
                        decoded_paths = []
                        visible_examined = 0
                        work_exceeded = False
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

                            e1_key = (source, 'edge', e1_rel, e1_id)
                            n1_key = (source, 'object', e1_dst_type, e1_dst_id)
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
                                visible_examined += 1
                                if visible_examined > work_limit:
                                    work_exceeded = True
                                    break
                                if row.get('n1_type_id') is None or row.get('n1_id') is None:
                                    raise ResolutionError('Typed graph endpoint absent from pinned publication')
                                n1_type = _parse_signed64_text(row.get('n1_type_id'), 'Invalid traversal node type')
                                n1_id = _parse_signed64_text(row.get('n1_id'), 'Invalid traversal node identity')
                                if (n1_type, n1_id) != (e1_dst_type, e1_dst_id):
                                    raise ResolutionError('Traversal endpoint carrier mismatch')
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

                                e2_key = (source, 'edge', e2_rel, e2_id)
                                n2_key = (source, 'object', e2_dst_type, e2_dst_id)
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
                                visible_examined += 1
                                if visible_examined > work_limit:
                                    work_exceeded = True
                                    break
                                if row.get('n1_type_id') is None or row.get('n1_id') is None:
                                    raise ResolutionError('Typed graph endpoint absent from pinned publication')
                                n1_type = _parse_signed64_text(row.get('n1_type_id'), 'Invalid traversal node type')
                                n1_id = _parse_signed64_text(row.get('n1_id'), 'Invalid traversal node identity')
                                if (n1_type, n1_id) != (e1_dst_type, e1_dst_id):
                                    raise ResolutionError('Traversal endpoint carrier mismatch')
                                if row.get('n2_type_id') is None or row.get('n2_id') is None:
                                    raise ResolutionError('Typed graph endpoint absent from pinned publication')
                                n2_type = _parse_signed64_text(row.get('n2_type_id'), 'Invalid traversal node type')
                                n2_id = _parse_signed64_text(row.get('n2_id'), 'Invalid traversal node identity')
                                if (n2_type, n2_id) != (e2_dst_type, e2_dst_id):
                                    raise ResolutionError('Traversal endpoint carrier mismatch')
                                decoded_paths.append(
                                    (edge_seq, n2_key, (start_ident, n1_rec, n2_rec), (e1_rec, e2_rec))
                                )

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
                        else:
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


def read_history_api(
    executor,
    backend,
    pins,
    vector,
    policy: ReadPolicy,
    *,
    publication_id: str,
    history_table: str,
    source: str,
    kind: str,
    type_id: int,
    entity_id: int,
    entity_version: int,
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
    """Policy-enforced historical entity point read under current permissions."""
    try:
        ctx = _check_context(context)
        _check_request_str(source, 'Explicit history source identity required')
        if type(kind) is not str or kind not in ('object', 'edge'):
            raise _InvalidRequestError('Explicit history entity kind required')
        _check_request_signed64(type_id, 'History type_id outside signed64 profile')
        _check_request_signed64(entity_id, 'History id outside signed64 profile')
        _check_request_nonnegative_signed64(entity_version, 'History entity_version outside nonnegative signed64 profile')
        _check_bounds(limit=limit, work_limit=work_limit, wait_ms=wait_ms)
        required_progress = _parse_minimum_progress(minimum_progress)
        if cursor is not None and type(cursor) is not str:
            raise _InvalidRequestError('Cursor must be a string when provided')
    except _InvalidRequestError:
        return _invalid_request_result()

    if history_table not in vector.targets:
        raise ResolutionError('History target absent from complete pin vector')
    profiles = _check_profiles(supported_profiles)

    refused = _pre_execution_policy(policy, ctx, 'history')
    if refused is not None:
        return refused

    quoted_history = quote_table_identifier(history_table)
    endpoint_table = object_table if object_table is not None else history_table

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
                raise ResolutionError('Unsupported exact history carrier profile')
            if any(resolved.snapshots[t].version != pair[1] for t, pair in vector.targets.items()):
                raise ResolutionError('Publication does not match held original version vector')

            def bind() -> None:
                if policy.bind_descriptor(resolved.descriptor, vector, ctx) is not None:
                    raise ResolutionError('Original descriptor/pin custody incomplete')

            def close_checks(*, check_table: bool) -> None:
                if check_table:
                    _describe_uuid(executor, history_table, resolved.snapshots[history_table].uuid, 'History')
                if backend.validate_descriptor(resolved.descriptor, ctx.backend_context) is not None:
                    raise ResolutionError('Current publication admission expired')
                if backend.authorize(ctx.backend_context, publication_id, tuple(vector.targets)) is not None:
                    raise ResolutionError('Current read authority incomplete')
                bind()

            def absent_or_hidden_result(retention_map: Mapping[str, Tuple[str, int]]) -> ReadResult:
                progress = resolved.descriptor.source_progress
                expired = False
                if isinstance(progress, Mapping):
                    for feed_name, entry in progress.items():
                        if isinstance(entry, Mapping) and type(entry.get('epoch')) is str and entry['epoch']:
                            floor = _effective_earliest_after(
                                resolved.descriptor, retention_map, policy,
                                feed_name, entry['epoch'], ctx,
                            )
                            if floor > 0:
                                expired = True
                                break
                if expired:
                    close_checks(check_table=True)
                    return ReadResult(
                        status='recovery_required',
                        code='HISTORY_EXPIRED',
                        rows=(),
                        complete=False,
                        publication_id=publication_id,
                        source_progress=resolved.descriptor.source_progress,
                    )
                _maybe_authorize_row(policy, resolved.descriptor, history_table, None, ctx)
                close_checks(check_table=True)
                return ReadResult(
                    status='ok',
                    code=None,
                    rows=(),
                    complete=True,
                    publication_id=publication_id,
                    source_progress=resolved.descriptor.source_progress,
                )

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
                retention_map = _validate_manifest_feed_retention(resolved.descriptor)
                _describe_uuid(executor, history_table, resolved.snapshots[history_table].uuid, 'History')
                target_ident = _identity_record(source, kind, type_id, entity_id)
                if not _row_visible(policy, resolved.descriptor, history_table, target_ident, ctx):
                    result = absent_or_hidden_result(retention_map)
                else:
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
                        result = absent_or_hidden_result(retention_map)
                    else:
                        change, ident, endpoints = _extract_history_identity_and_endpoints(raw_rows[0])
                        if (ident['source_system'] != source
                                or ident['entity_kind'] != kind
                                or ident['type_id'] != type_id
                                or ident['id'] != entity_id):
                            raise ResolutionError('Native history identity carrier mismatch')
                        endpoints_visible = True
                        if endpoints is not None:
                            if any(not _row_visible(policy, resolved.descriptor, endpoint_table, ep, ctx)
                                   for ep in endpoints):
                                endpoints_visible = False
                        if not endpoints_visible:
                            result = absent_or_hidden_result(retention_map)
                        else:
                            decoded = _finish_visible_history_row(
                                raw_rows[0], change, ident, endpoints,
                                require_position=False, policy=policy, context=ctx,
                            )
                            if decoded['entity_version'] != entity_version:
                                raise ResolutionError('Native history identity carrier mismatch')
                            floor = _effective_earliest_after(
                                resolved.descriptor, retention_map, policy,
                                decoded['feed'], decoded['epoch'], ctx,
                            )
                            if decoded['position'] is None or int(decoded['position']) <= floor:
                                close_checks(check_table=True)
                                result = ReadResult(
                                    status='recovery_required',
                                    code='HISTORY_EXPIRED',
                                    rows=(),
                                    complete=False,
                                    publication_id=publication_id,
                                    source_progress=resolved.descriptor.source_progress,
                                )
                            else:
                                _maybe_authorize_row(policy, resolved.descriptor, history_table, decoded, ctx)
                                close_checks(check_table=True)
                                result = ReadResult(
                                    status='ok',
                                    code=None,
                                    rows=(decoded,),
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


def read_changes_api(
    executor,
    backend,
    pins,
    vector,
    policy: ReadPolicy,
    *,
    publication_id: str,
    history_table: str,
    feed: str,
    epoch: str,
    after: str,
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
    """Policy-enforced bounded changes-since read under current permissions."""
    try:
        ctx = _check_context(context)
        _check_request_str(feed, 'Explicit changes feed identity required')
        _check_request_str(epoch, 'Explicit changes epoch identity required')
        after_int = _parse_nonnegative_signed64_text(
            after, 'Explicit canonical nonnegative changes after position required',
            error_cls=_InvalidRequestError,
        )
        _check_bounds(limit=limit, work_limit=work_limit, wait_ms=wait_ms)
        required_progress = _parse_minimum_progress(minimum_progress)
        if cursor is not None and type(cursor) is not str:
            raise _InvalidRequestError('Cursor must be a string when provided')
    except _InvalidRequestError:
        return _invalid_request_result()

    if history_table not in vector.targets:
        raise ResolutionError('History target absent from complete pin vector')
    profiles = _check_profiles(supported_profiles)

    refused = _pre_execution_policy(policy, ctx, 'changes')
    if refused is not None:
        return refused

    quoted_history = quote_table_identifier(history_table)
    endpoint_table = object_table if object_table is not None else history_table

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
                raise ResolutionError('Unsupported exact changes carrier profile')
            if any(resolved.snapshots[t].version != pair[1] for t, pair in vector.targets.items()):
                raise ResolutionError('Publication does not match held original version vector')

            def bind() -> None:
                if policy.bind_descriptor(resolved.descriptor, vector, ctx) is not None:
                    raise ResolutionError('Original descriptor/pin custody incomplete')

            def close_checks(*, check_table: bool) -> None:
                if check_table:
                    _describe_uuid(executor, history_table, resolved.snapshots[history_table].uuid, 'History')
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
                retention_map = _validate_manifest_feed_retention(resolved.descriptor)
                _describe_uuid(executor, history_table, resolved.snapshots[history_table].uuid, 'History')
                progress = resolved.descriptor.source_progress
                feed_progress = progress.get(feed) if isinstance(progress, Mapping) else None
                if not isinstance(feed_progress, Mapping) or feed_progress.get('epoch') != epoch:
                    close_checks(check_table=True)
                    result = ReadResult(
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
                        resolved.descriptor, retention_map, policy, feed, epoch, ctx,
                    )
                    if after_int < floor:
                        close_checks(check_table=True)
                        result = ReadResult(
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
                        visible_examined = 0
                        work_exceeded = False
                        for item in raw_rows:
                            change, ident, endpoints = _extract_history_identity_and_endpoints(item)
                            if not _row_visible(policy, resolved.descriptor, history_table, ident, ctx):
                                continue
                            if endpoints is not None and any(
                                not _row_visible(policy, resolved.descriptor, endpoint_table, ep, ctx)
                                for ep in endpoints
                            ):
                                continue
                            decoded = _finish_visible_history_row(
                                item, change, ident, endpoints,
                                require_position=True, policy=policy, context=ctx,
                            )
                            if decoded['feed'] != feed or decoded['epoch'] != epoch:
                                raise ResolutionError('Native changes feed/epoch mismatch')
                            dkey = (decoded['feed'], decoded['epoch'], decoded['delivery_id'])
                            if dkey in seen_deliveries:
                                raise ResolutionError('Duplicate delivery in native history')
                            seen_deliveries.add(dkey)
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
                                visible_examined += 1
                                if visible_examined > work_limit:
                                    work_exceeded = True
                                    break
                                matched.append((pos_int, decoded))

                        if work_exceeded:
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
                                _maybe_authorize_row(policy, resolved.descriptor, history_table, None, ctx)
                            else:
                                for entry in ordered[:limit]:
                                    _maybe_authorize_row(policy, resolved.descriptor, history_table, entry, ctx)
                            close_checks(check_table=True)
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
    if not isinstance(args, Mapping) or type(operation) is not str:
        return _invalid_request_result()

    if operation == 'lookup':
        if set(args) != {'identity'}:
            return _invalid_request_result()
        try:
            source, kind, type_id, entity_id = _identity_tuple_from_mapping(args['identity'])
        except _InvalidRequestError:
            return _invalid_request_result()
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
            return _invalid_request_result()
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
            return _invalid_request_result()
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
            return _invalid_request_result()
        try:
            source, kind, start_type_id, start_id = _identity_tuple_from_mapping(args['start'])
        except _InvalidRequestError:
            return _invalid_request_result()
        if kind != 'object':
            return _invalid_request_result()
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

    if operation == 'history':
        if set(args) != {'identity', 'entity_version'}:
            return _invalid_request_result()
        try:
            source, kind, type_id, entity_id = _identity_tuple_from_mapping(args['identity'])
        except _InvalidRequestError:
            return _invalid_request_result()
        if 'whole_source_history' not in tables:
            raise ResolutionError('Missing whole_source_history table mapping')
        return read_history_api(
            executor, backend, pins, vector, policy,
            publication_id=publication_id,
            history_table=tables['whole_source_history'],
            source=source,
            kind=kind,
            type_id=type_id,
            entity_id=entity_id,
            entity_version=args['entity_version'],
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

    if operation == 'changes':
        if set(args) != {'feed', 'epoch', 'after'}:
            return _invalid_request_result()
        if 'whole_source_history' not in tables:
            raise ResolutionError('Missing whole_source_history table mapping')
        return read_changes_api(
            executor, backend, pins, vector, policy,
            publication_id=publication_id,
            history_table=tables['whole_source_history'],
            feed=args['feed'],
            epoch=args['epoch'],
            after=args['after'],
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

    return _invalid_request_result()
