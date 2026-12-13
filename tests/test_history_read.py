# SPDX-License-Identifier: MIT OR Apache-2.0
"""Fast non-Spark unit tests for ashlar.history_read (read_history, read_changes)."""
import base64
from contextlib import contextmanager
import hashlib
import json
import unittest

from ashlar.history_read import read_changes, read_history
from ashlar.native import SQLResult
from ashlar.pins import PinVector
from ashlar.publication import Descriptor, ResolutionError, Snapshot

HISTORY_TABLE = 'cat.sch.whole_source_history'
HIST_UUID = 'uuid-history'
SOURCE = 'whole-fixture'


def _plain(value):
    if isinstance(value, (tuple, list)):
        return [_plain(item) for item in value]
    if hasattr(value, 'items'):
        return {k: _plain(v) for k, v in value.items()}
    return value


def _history_row(
    *,
    feed='native-feed',
    epoch='epoch-1',
    position='1',
    delivery_id='hist-1-1',
    operation='create',
    source=SOURCE,
    kind='object',
    type_id=1,
    entity_id=1,
    version=1,
    schema_revision='fixture-schema-1',
    props_json='{"23":"old"}',
    retained_json='{}',
    endpoints=None,
    include_position=True,
):
    raw_event = {
        'kind': 'event',
        'source_profile': 'ashlar-whole-entity/0.1',
        'source_system': source,
        'schema_revision': schema_revision,
        'delivery_id': delivery_id,
        'entity_kind': kind,
        'type_id': str(type_id),
        'id': str(entity_id),
        'entity_version': str(version),
        'operation': operation,
        'props_json': props_json,
        'retained_json': retained_json,
    }
    if kind == 'edge':
        raw_event['endpoints'] = [
            {'type_id': str(ep['type_id']), 'id': str(ep['id'])} for ep in endpoints
        ]
    raw_bytes = (json.dumps(raw_event, separators=(',', ':')) + '\n').encode('utf-8')
    digest = hashlib.sha256(raw_bytes).hexdigest()
    change = {
        'feed': feed,
        'epoch': epoch,
        'delivery_id': delivery_id,
        'raw_digest': digest,
        'operation': operation,
        'state': {
            'key': {'source': source, 'kind': kind, 'type_id': type_id, 'id': entity_id},
            'version': version,
            'schema_revision': schema_revision,
            'props_json': props_json,
            'retained_json': retained_json,
            'endpoints': endpoints,
        },
    }
    if include_position:
        change['position'] = position
    return {
        'feed': feed,
        'epoch': epoch,
        'delivery_id': delivery_id,
        'digest': digest,
        'change_json': json.dumps(change, separators=(',', ':')),
        'raw_base64': base64.b64encode(raw_bytes).decode('ascii'),
    }


class _Pins:
    def __init__(self):
        self.active = False
        self.fail_exit = False

    @contextmanager
    def hold(self, vector, context):
        self.active = True
        try:
            yield
            if self.fail_exit:
                raise PermissionError('Final custody expired')
        finally:
            self.active = False


class _Backend:
    def __init__(self, *, profile='ashlar-delta/0.3', hist_version=3,
                 progress=None, validation_report=None):
        self.profile = profile
        self.versions = {HISTORY_TABLE: hist_version}
        self.uuids = {HISTORY_TABLE: HIST_UUID}
        self.progress = (
            {'native-feed': {'epoch': 'epoch-1', 'position': '3'}}
            if progress is None else progress
        )
        self.validation_report = {'complete': True} if validation_report is None else validation_report
        self.auth_calls = 0
        self.validate_calls = 0
        self.fail_second_validate = False
        self.fail_second_auth = False

    def authorize(self, context, publication_id, tables):
        self.auth_calls += 1
        if context != 'authorized':
            raise PermissionError('Denied')
        if self.fail_second_auth and self.auth_calls > 1:
            raise PermissionError('Authority revoked during read')

    def descriptors(self, publication_id):
        return [{
            'publication_id': publication_id,
            'profile_version': self.profile,
            'table_versions_json': json.dumps(self.versions),
            'schema_revisions_json': json.dumps({SOURCE: 'fixture-schema-1'}),
            'source_progress_json': json.dumps(self.progress),
            'validation_report_json': json.dumps(self.validation_report),
            'recorded_at': '1791478800000000',
        }]

    def validate_descriptor(self, descriptor, context):
        assert isinstance(descriptor, Descriptor)
        self.validate_calls += 1
        if self.fail_second_validate and self.validate_calls > 1:
            raise PermissionError('Retention window expired during read')

    def inspect_snapshot(self, table, version):
        return Snapshot(table, self.uuids[table], version)


class _Policy:
    def __init__(self, *, earliest_after=None):
        self.deny_bind = False
        self.deny_row = False
        self.deny_delivery_ids = set()
        self.earliest_after = earliest_after
        self.authorized_rows = []

    def bind_descriptor(self, descriptor, vector, context):
        if self.deny_bind:
            raise PermissionError('Wrong original custody')

    def authorize_row(self, descriptor, table, row, context):
        self.authorized_rows.append((table, dict(row) if row is not None else None, context))
        if self.deny_row:
            raise PermissionError('Current policy denies row')
        if row is not None and row.get('delivery_id') in self.deny_delivery_ids:
            raise PermissionError('Current policy denies delivery')

    def feed_earliest_after(self, descriptor, feed, epoch, context):
        if isinstance(self.earliest_after, dict):
            return self.earliest_after.get((feed, epoch))
        return self.earliest_after


class _Executor:
    def __init__(self, pins, rows):
        self.pins = pins
        self.rows = list(rows)
        self.uuid = HIST_UUID
        self.calls = []
        self.replace_after_first_describe = False
        self.describe_calls = 0

    def query(self, sql, params):
        assert self.pins.active
        self.calls.append((sql, dict(params)))
        if sql.startswith('DESCRIBE DETAIL '):
            self.describe_calls += 1
            if self.replace_after_first_describe and self.describe_calls > 1:
                return SQLResult([{'id': 'replaced-uuid'}])
            return SQLResult([{'id': self.uuid}])
        return SQLResult(self.rows)


def _vector(pub_id='native-history-3', version=3):
    return PinVector('owned-fixture', 'manifest', pub_id, 'a' * 64, {HISTORY_TABLE: (HIST_UUID, version)})


class HistoryReadTest(unittest.TestCase):
    def _sample_rows(self):
        return [
            _history_row(position='1', delivery_id='hist-1-1', operation='create', version=1, props_json='{"23":"old"}'),
            _history_row(position='2', delivery_id='hist-1-2', operation='replace', version=2, props_json='{"23":"new"}'),
            _history_row(position='3', delivery_id='hist-1-3', operation='delete', version=3, props_json='{"23":"new"}'),
        ]

    def test_read_history_returns_exact_entry_and_uses_current_permissions(self):
        pins = _Pins()
        backend = _Backend()
        policy = _Policy()
        executor = _Executor(pins, [self._sample_rows()[1]])
        result = read_history(
            executor, backend, pins, _vector(), policy,
            publication_id='native-history-3',
            history_table=HISTORY_TABLE,
            source=SOURCE, kind='object', type_id=1, entity_id=1, entity_version=2,
            context='authorized',
            supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual(result.status, 'ok')
        self.assertIsNone(result.code)
        self.assertTrue(result.complete)
        self.assertEqual(result.publication_id, 'native-history-3')
        self.assertEqual(_plain(result.source_progress), {'native-feed': {'epoch': 'epoch-1', 'position': '3'}})
        self.assertEqual(_plain(result.rows), [{
            'feed': 'native-feed',
            'epoch': 'epoch-1',
            'position': '2',
            'delivery_id': 'hist-1-2',
            'operation': 'replace',
            'identity': {'source_system': SOURCE, 'entity_kind': 'object', 'type_id': 1, 'id': 1},
            'entity_version': 2,
            'schema_revision': 'fixture-schema-1',
            'props_json': '{"23":"new"}',
            'retained_json': '{}',
            'endpoints': None,
        }])
        self.assertEqual(len(policy.authorized_rows), 1)
        self.assertEqual(policy.authorized_rows[0][2], 'authorized')

    def test_read_history_edge_preserves_endpoints(self):
        pins = _Pins()
        backend = _Backend()
        policy = _Policy()
        edge_row = _history_row(
            position='1', delivery_id='edge-1-1', operation='create',
            kind='edge', type_id=11, entity_id=1, version=1, props_json='{}',
            endpoints=[
                {'source': SOURCE, 'kind': 'object', 'type_id': 1, 'id': 1},
                {'source': SOURCE, 'kind': 'object', 'type_id': 2, 'id': 1},
            ],
        )
        executor = _Executor(pins, [edge_row])
        result = read_history(
            executor, backend, pins, _vector(), policy,
            publication_id='native-history-3',
            history_table=HISTORY_TABLE,
            source=SOURCE, kind='edge', type_id=11, entity_id=1, entity_version=1,
            context='authorized',
            supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual(_plain(result.rows[0]['endpoints']), [
            {'source_system': SOURCE, 'entity_kind': 'object', 'type_id': 1, 'id': 1},
            {'source_system': SOURCE, 'entity_kind': 'object', 'type_id': 2, 'id': 1},
        ])

    def test_read_history_absent_and_expired_handling(self):
        pins = _Pins()
        # All history retained -> absent returns ok/empty and authorizes absence.
        backend = _Backend(validation_report={
            'complete': True,
            'feed_retention': {'native-feed': {'epoch': 'epoch-1', 'earliest_after': '0'}},
        })
        policy = _Policy()
        executor = _Executor(pins, [])
        res = read_history(
            executor, backend, pins, _vector(), policy,
            publication_id='native-history-3', history_table=HISTORY_TABLE,
            source=SOURCE, kind='object', type_id=1, entity_id=99, entity_version=1,
            context='authorized',
            supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual((res.status, res.code, res.rows, res.complete), ('ok', None, (), True))
        self.assertEqual(policy.authorized_rows, [(HISTORY_TABLE, None, 'authorized')])

        # Entry at position 1 with earliest_after=1 -> HISTORY_EXPIRED.
        backend_exp = _Backend(validation_report={
            'complete': True,
            'feed_retention': {'native-feed': {'epoch': 'epoch-1', 'earliest_after': '1'}},
        })
        executor_exp = _Executor(pins, [self._sample_rows()[0]])
        res_exp = read_history(
            executor_exp, backend_exp, pins, _vector(), _Policy(),
            publication_id='native-history-3', history_table=HISTORY_TABLE,
            source=SOURCE, kind='object', type_id=1, entity_id=1, entity_version=1,
            context='authorized',
            supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual(
            (res_exp.status, res_exp.code, res_exp.rows, res_exp.complete),
            ('recovery_required', 'HISTORY_EXPIRED', (), False),
        )

        # Position-less history row (no source_position recorded) must return HISTORY_EXPIRED
        # both when earliest_after > 0 and when earliest_after == 0.
        no_pos_row = _history_row(include_position=False)
        for report in (
            {'complete': True, 'feed_retention': {'native-feed': {'epoch': 'epoch-1', 'earliest_after': '1'}}},
            {'complete': True, 'feed_retention': {'native-feed': {'epoch': 'epoch-1', 'earliest_after': '0'}}},
        ):
            res_no_pos = read_history(
                _Executor(pins, [no_pos_row]),
                _Backend(validation_report=report),
                pins, _vector(), _Policy(),
                publication_id='native-history-3', history_table=HISTORY_TABLE,
                source=SOURCE, kind='object', type_id=1, entity_id=1, entity_version=1,
                context='authorized',
                supported_profiles=['ashlar-delta/0.3'],
                supported_revisions={SOURCE: ['fixture-schema-1']},
            )
            self.assertEqual(
                (res_no_pos.status, res_no_pos.code, res_no_pos.rows, res_no_pos.complete),
                ('recovery_required', 'HISTORY_EXPIRED', (), False),
            )

        # Missing row when earliest_after > 0 -> cannot prove absence -> HISTORY_EXPIRED.
        executor_missing = _Executor(pins, [])
        res_missing = read_history(
            executor_missing, backend_exp, pins, _vector(), _Policy(),
            publication_id='native-history-3', history_table=HISTORY_TABLE,
            source=SOURCE, kind='object', type_id=1, entity_id=1, entity_version=1,
            context='authorized',
            supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual(
            (res_missing.status, res_missing.code, res_missing.rows, res_missing.complete),
            ('recovery_required', 'HISTORY_EXPIRED', (), False),
        )

    def test_read_changes_filters_orders_and_enforces_earliest_after(self):
        pins = _Pins()
        rows = list(reversed(self._sample_rows()))  # Unordered storage order.
        backend = _Backend(validation_report={
            'complete': True,
            'feed_retention': {'native-feed': {'epoch': 'epoch-1', 'earliest_after': '1'}},
        })
        executor = _Executor(pins, rows)
        # Inclusive boundary: after='1' == earliest_after='1' succeeds and returns positions 2, 3.
        result = read_changes(
            executor, backend, pins, _vector(), _Policy(),
            publication_id='native-history-3', history_table=HISTORY_TABLE,
            feed='native-feed', epoch='epoch-1', after='1',
            context='authorized',
            supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual(result.status, 'ok')
        self.assertTrue(result.complete)
        self.assertEqual([r['position'] for r in result.rows], ['2', '3'])
        self.assertEqual([r['delivery_id'] for r in result.rows], ['hist-1-2', 'hist-1-3'])

        # Below lower bound: after='0' < earliest_after='1' returns recovery_required/HISTORY_EXPIRED.
        # Even if policy attempts to pass a looser floor '0', manifest floor '1' still wins!
        executor2 = _Executor(pins, rows)
        expired = read_changes(
            executor2, backend, pins, _vector(), _Policy(earliest_after='0'),
            publication_id='native-history-3', history_table=HISTORY_TABLE,
            feed='native-feed', epoch='epoch-1', after='0',
            context='authorized',
            supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual(expired.status, 'recovery_required')
        self.assertEqual(expired.code, 'HISTORY_EXPIRED')
        self.assertEqual(expired.rows, ())
        self.assertFalse(expired.complete)
        self.assertEqual(_plain(expired.source_progress), {'native-feed': {'epoch': 'epoch-1', 'position': '3'}})
        # Should not even scan whole_source_history when already expired.
        self.assertTrue(all(sql.startswith('DESCRIBE DETAIL ') for sql, _ in executor2.calls))

        # Tighter current policy floor ('2') raises floor over manifest ('1') without mutating manifest.
        executor3 = _Executor(pins, rows)
        tightened = read_changes(
            executor3, backend, pins, _vector(), _Policy(earliest_after='2'),
            publication_id='native-history-3', history_table=HISTORY_TABLE,
            feed='native-feed', epoch='epoch-1', after='1',
            context='authorized',
            supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual((tightened.status, tightened.code, tightened.complete), ('recovery_required', 'HISTORY_EXPIRED', False))

    def test_read_changes_unknown_feed_or_mismatched_epoch(self):
        pins = _Pins()
        backend = _Backend()
        executor = _Executor(pins, [])
        for feed, epoch in (('other-feed', 'epoch-1'), ('native-feed', 'epoch-2')):
            res = read_changes(
                executor, backend, pins, _vector(), _Policy(),
                publication_id='native-history-3', history_table=HISTORY_TABLE,
                feed=feed, epoch=epoch, after='0',
                context='authorized',
                supported_profiles=['ashlar-delta/0.3'],
                supported_revisions={SOURCE: ['fixture-schema-1']},
            )
            self.assertEqual((res.status, res.code, res.rows, res.complete),
                             ('recovery_required', 'PROGRESS_INCOMPARABLE', (), False))

    def test_current_permission_denial_and_closing_checks(self):
        pins = _Pins()
        backend = _Backend()
        executor = _Executor(pins, self._sample_rows())
        # Operation-level denial precedes any SQL.
        with self.assertRaisesRegex(PermissionError, 'Denied'):
            read_changes(
                executor, backend, pins, _vector(), _Policy(),
                publication_id='native-history-3', history_table=HISTORY_TABLE,
                feed='native-feed', epoch='epoch-1', after='1',
                context='unauthorized',
                supported_profiles=['ashlar-delta/0.3'],
                supported_revisions={SOURCE: ['fixture-schema-1']},
            )
        self.assertEqual(executor.calls, [])

        # Current row policy denial refuses even for previously created history.
        deny_policy = _Policy()
        deny_policy.deny_delivery_ids.add('hist-1-2')
        with self.assertRaisesRegex(PermissionError, 'Current policy denies delivery'):
            read_changes(
                executor, backend, pins, _vector(), deny_policy,
                publication_id='native-history-3', history_table=HISTORY_TABLE,
                feed='native-feed', epoch='epoch-1', after='1',
                context='authorized',
                supported_profiles=['ashlar-delta/0.3'],
                supported_revisions={SOURCE: ['fixture-schema-1']},
            )

        # Target replaced during read refuses on closing UUID check.
        executor_drift = _Executor(pins, self._sample_rows())
        executor_drift.replace_after_first_describe = True
        with self.assertRaisesRegex(ResolutionError, 'History target replaced'):
            read_changes(
                executor_drift, backend, pins, _vector(), _Policy(),
                publication_id='native-history-3', history_table=HISTORY_TABLE,
                feed='native-feed', epoch='epoch-1', after='1',
                context='authorized',
                supported_profiles=['ashlar-delta/0.3'],
                supported_revisions={SOURCE: ['fixture-schema-1']},
            )

    def test_tampered_custody_and_missing_position_refused(self):
        pins = _Pins()
        backend = _Backend()
        bad_row = dict(self._sample_rows()[0])
        bad_row['raw_base64'] = base64.b64encode(b'tampered\n').decode('ascii')
        with self.assertRaisesRegex(ResolutionError, 'History raw payload digest mismatch'):
            read_history(
                _Executor(pins, [bad_row]), backend, pins, _vector(), _Policy(),
                publication_id='native-history-3', history_table=HISTORY_TABLE,
                source=SOURCE, kind='object', type_id=1, entity_id=1, entity_version=1,
                context='authorized',
                supported_profiles=['ashlar-delta/0.3'],
                supported_revisions={SOURCE: ['fixture-schema-1']},
            )

        no_pos = _history_row(include_position=False)
        with self.assertRaisesRegex(ResolutionError, 'History entry missing canonical feed position'):
            read_changes(
                _Executor(pins, [no_pos]), backend, pins, _vector(), _Policy(),
                publication_id='native-history-3', history_table=HISTORY_TABLE,
                feed='native-feed', epoch='epoch-1', after='0',
                context='authorized',
                supported_profiles=['ashlar-delta/0.3'],
                supported_revisions={SOURCE: ['fixture-schema-1']},
            )


if __name__ == '__main__':
    unittest.main()
