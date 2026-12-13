# SPDX-License-Identifier: MIT OR Apache-2.0
"""Fast non-Spark unit tests for ashlar.read_api (CONTRACT-002 native reads)."""
from contextlib import contextmanager
import hashlib
import json
import unittest

from ashlar.native import SQLResult
from ashlar.pins import PinVector
from ashlar.publication import Descriptor, ResolutionError, Snapshot
from ashlar.read_api import (
    DelegationUnsupportedError,
    InjectedReadPolicy,
    ReadContext,
    RelatedCountSpec,
    StoreUnavailableError,
    execute_read,
    read_count,
    read_list,
    read_lookup,
    read_traverse_api,
)

OBJECT_TABLE = 'cat.sch.object_current'
EDGE_TABLE = 'cat.sch.edge_current'
OBJ_UUID = 'uuid-object'
EDGE_UUID = 'uuid-edge'
SOURCE = 'whole-fixture'
TABLES = {'object_current': OBJECT_TABLE, 'edge_current': EDGE_TABLE}


def _plain(value):
    if isinstance(value, (tuple, list)):
        return [_plain(item) for item in value]
    if hasattr(value, 'items'):
        return {k: _plain(v) for k, v in value.items()}
    return value


def _sha_hash(source, typed_col, type_id, entity_id):
    identity = {'source_system': source, typed_col: type_id, 'id': entity_id}
    return hashlib.sha256(
        json.dumps(identity, ensure_ascii=False, separators=(',', ':')).encode()
    ).hexdigest()


class _Pins:
    def __init__(self):
        self.active = False
        self.fail_exit = None

    @contextmanager
    def hold(self, vector, context):
        self.active = True
        try:
            yield
            if self.fail_exit is not None:
                raise self.fail_exit
        finally:
            self.active = False


class _Backend:
    def __init__(self, *, profile='ashlar-delta/0.3', obj_version=2, edge_version=3,
                 source_progress=None):
        self.profile = profile
        self.versions = {OBJECT_TABLE: obj_version, EDGE_TABLE: edge_version}
        self.uuids = {OBJECT_TABLE: OBJ_UUID, EDGE_TABLE: EDGE_UUID}
        self.source_progress = (
            {'native-feed': {'epoch': 'epoch-1', 'position': '2'}}
            if source_progress is None else source_progress
        )
        self.auth_calls = 0
        self.validate_calls = 0
        self.fail_second_validate = False
        self.fail_second_auth = False
        self.descriptor_error = None
        self.inspect_error = None

    def authorize(self, context, publication_id, tables):
        self.auth_calls += 1
        if context != 'authorized':
            raise PermissionError('Denied')
        if self.fail_second_auth and self.auth_calls > 1:
            raise PermissionError('Authority revoked during read')

    def descriptors(self, publication_id):
        if self.descriptor_error is not None:
            raise self.descriptor_error
        return [{
            'publication_id': publication_id,
            'profile_version': self.profile,
            'table_versions_json': json.dumps(self.versions),
            'schema_revisions_json': json.dumps({SOURCE: 'fixture-schema-1'}),
            'source_progress_json': json.dumps(self.source_progress),
            'validation_report_json': json.dumps({'complete': True}),
            'recorded_at': '1791478800000000',
        }]

    def validate_descriptor(self, descriptor, context):
        assert isinstance(descriptor, Descriptor)
        self.validate_calls += 1
        if self.fail_second_validate and self.validate_calls > 1:
            raise PermissionError('Retention window expired during read')

    def inspect_snapshot(self, table, version):
        if self.inspect_error is not None:
            raise self.inspect_error
        return Snapshot(table, self.uuids[table], version)


class _Executor:
    def __init__(self, pins, *, list_rows=(), count_rows=(), related_rows=(),
                 lookup_rows=(), traverse_rows=(), query_error=None):
        self.pins = pins
        self.list_rows = list(list_rows)
        self.count_rows = list(count_rows)
        self.related_rows = list(related_rows)
        self.lookup_rows = list(lookup_rows)
        self.traverse_rows = list(traverse_rows)
        self.query_error = query_error
        self.calls = []
        self.replace_uuid_on_call = None
        self.describe_calls = 0

    def query(self, sql, parameters):
        assert self.pins.active, 'SQL executed outside active pin hold'
        self.calls.append((sql, dict(parameters)))
        if self.query_error is not None:
            raise self.query_error
        if sql.startswith('DESCRIBE DETAIL '):
            self.describe_calls += 1
            if self.replace_uuid_on_call == self.describe_calls:
                return SQLResult([{'id': 'replaced-uuid'}])
            if '`object_current`' in sql:
                return SQLResult([{'id': OBJ_UUID}])
            if '`edge_current`' in sql:
                return SQLResult([{'id': EDGE_UUID}])
            raise AssertionError('Unexpected DESCRIBE DETAIL: ' + sql)
        if 'INNER JOIN' in sql and 't_props_json' in sql:
            return SQLResult(list(self.related_rows))
        if 'FROM `cat`.`sch`.`edge_current`' in sql and 'e1_source_system' in sql:
            return SQLResult(list(self.traverse_rows))
        if 'lookup_hash' in sql:
            return SQLResult(list(self.lookup_rows))
        if 'retained_json' in sql:
            rows = list(self.list_rows)
            if 'after_id' in parameters:
                after_id = int(parameters['after_id'])
                rows = [r for r in rows if int(r['id']) > after_id]
            return SQLResult(rows)
        return SQLResult(list(self.count_rows))


def _vector(pub_id='native-graph-1', *, obj_version=2, edge_version=3):
    return PinVector(
        authority='unit-test',
        scope_kind='manifest',
        scope_id=pub_id,
        custody_digest='a' * 64,
        targets={
            OBJECT_TABLE: (OBJ_UUID, obj_version),
            EDGE_TABLE: (EDGE_UUID, edge_version),
        },
    )


def _policy(**kwargs):
    deny_bind = kwargs.pop('deny_bind', False)

    def bind(descriptor, vector, custody_ctx):
        if deny_bind:
            raise PermissionError('Wrong custody binding')
        assert custody_ctx == 'authorized'

    return InjectedReadPolicy(bind_descriptor_fn=bind, **kwargs)


def _ctx(principal='reader', policy_revision='policy1', custody='authorized'):
    return ReadContext(principal=principal, policy_revision=policy_revision, custody_context=custody)


class ReadListAndCountUnitTests(unittest.TestCase):
    """Group 1 (US-003-AC6): bounded list, count, related-count, and work-cap."""

    def test_list_result_limit_without_and_with_continuation(self):
        pins = _Pins()
        backend = _Backend()
        rows = [
            {
                'source_system': SOURCE, 'type_id': '1', 'id': '1',
                'entity_version': '1', 'props_json': '{"23":"alpha"}', 'retained_json': '{}',
            },
            {
                'source_system': SOURCE, 'type_id': '1', 'id': '3',
                'entity_version': '1', 'props_json': '{"23":"alpha"}', 'retained_json': '{}',
            },
        ]
        executor = _Executor(pins, list_rows=rows)

        # Without continuation: returns RESULT_LIMIT, complete=False, cursor=None.
        capped = read_list(
            executor, backend, pins, _vector(), _policy(continuation_supported=False),
            publication_id='native-graph-1', object_table=OBJECT_TABLE,
            source=SOURCE, type_id=1, equals={},
            limit=1, work_limit=1000, context=_ctx(),
            supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual(capped.status, 'incomplete')
        self.assertEqual(capped.code, 'RESULT_LIMIT')
        self.assertFalse(capped.complete)
        self.assertIsNone(capped.cursor)
        self.assertEqual(_plain(capped.rows), [{
            'source_system': SOURCE, 'type_id': 1, 'id': 1,
            'entity_version': 1, 'props_json': '{"23":"alpha"}', 'retained_json': '{}',
        }])

        # With continuation: emits cursor and page 2 returns remaining row as ok/complete.
        pol = _policy(continuation_supported=True, cursor_secret=b'test-secret-key')
        page1 = read_list(
            executor, backend, pins, _vector(), pol,
            publication_id='native-graph-1', object_table=OBJECT_TABLE,
            source=SOURCE, type_id=1, equals={},
            limit=1, work_limit=1000, context=_ctx(),
            supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual(page1.status, 'incomplete')
        self.assertEqual(page1.code, 'RESULT_LIMIT')
        self.assertIsNotNone(page1.cursor)

        page2 = read_list(
            executor, backend, pins, _vector(), pol,
            publication_id='native-graph-1', object_table=OBJECT_TABLE,
            source=SOURCE, type_id=1, equals={},
            limit=1, work_limit=1000, cursor=page1.cursor, context=_ctx(),
            supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual(page2.status, 'ok')
        self.assertIsNone(page2.code)
        self.assertTrue(page2.complete)
        self.assertIsNone(page2.cursor)
        self.assertEqual(_plain(page2.rows), [{
            'source_system': SOURCE, 'type_id': 1, 'id': 3,
            'entity_version': 1, 'props_json': '{"23":"alpha"}', 'retained_json': '{}',
        }])

    def test_list_equals_exact_type_matching_no_coercion(self):
        pins = _Pins()
        backend = _Backend()
        rows = [
            {'source_system': SOURCE, 'type_id': '1', 'id': '1', 'entity_version': '1',
             'props_json': '{"23":"1","24":null}', 'retained_json': '{}'},
            {'source_system': SOURCE, 'type_id': '1', 'id': '2', 'entity_version': '1',
             'props_json': '{"23":1}', 'retained_json': '{}'},
            {'source_system': SOURCE, 'type_id': '1', 'id': '3', 'entity_version': '1',
             'props_json': '{"23":true}', 'retained_json': '{}'},
        ]
        executor = _Executor(pins, list_rows=rows)

        # String '1' does not match int 1 or bool True.
        res_str = read_list(
            executor, backend, pins, _vector(), _policy(),
            publication_id='native-graph-1', object_table=OBJECT_TABLE,
            source=SOURCE, type_id=1, equals={'23': '1'},
            context=_ctx(), supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual([r['id'] for r in res_str.rows], [1])

        # Int 1 does not match True or '1'.
        res_int = read_list(
            executor, backend, pins, _vector(), _policy(),
            publication_id='native-graph-1', object_table=OBJECT_TABLE,
            source=SOURCE, type_id=1, equals={'23': 1},
            context=_ctx(), supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual([r['id'] for r in res_int.rows], [2])

        # Explicit null matches explicit null, not absent property.
        res_null = read_list(
            executor, backend, pins, _vector(), _policy(),
            publication_id='native-graph-1', object_table=OBJECT_TABLE,
            source=SOURCE, type_id=1, equals={'24': None},
            context=_ctx(), supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual([r['id'] for r in res_null.rows], [1])

    def test_list_work_limit_returns_empty_incomplete(self):
        pins = _Pins()
        backend = _Backend()
        rows = [
            {'source_system': SOURCE, 'type_id': '1', 'id': '1', 'entity_version': '1',
             'props_json': '{"23":"alpha"}', 'retained_json': '{}'},
            {'source_system': SOURCE, 'type_id': '1', 'id': '3', 'entity_version': '1',
             'props_json': '{"23":"alpha"}', 'retained_json': '{}'},
        ]
        executor = _Executor(pins, list_rows=rows)
        res = read_list(
            executor, backend, pins, _vector(), _policy(continuation_supported=True),
            publication_id='native-graph-1', object_table=OBJECT_TABLE,
            source=SOURCE, type_id=1, equals={}, limit=100, work_limit=1,
            context=_ctx(), supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual((res.status, res.code, res.complete, res.rows, res.cursor),
                         ('incomplete', 'WORK_LIMIT', False, (), None))

    def test_count_missing_null_and_case_sensitive_string_order(self):
        pins = _Pins()
        backend = _Backend()
        rows = [
            {'source_system': SOURCE, 'type_id': '1', 'id': '1', 'props_json': '{"23":"b"}'},
            {'source_system': SOURCE, 'type_id': '1', 'id': '2', 'props_json': '{"23":null}'},
            {'source_system': SOURCE, 'type_id': '1', 'id': '3', 'props_json': '{}'},
            {'source_system': SOURCE, 'type_id': '1', 'id': '4', 'props_json': '{"23":"A"}'},
            {'source_system': SOURCE, 'type_id': '1', 'id': '5', 'props_json': '{"23":"a"}'},
            {'source_system': SOURCE, 'type_id': '1', 'id': '6', 'props_json': '{"23":"a"}'},
        ]
        executor = _Executor(pins, count_rows=rows)
        res = read_count(
            executor, backend, pins, _vector(), _policy(),
            publication_id='native-graph-1', object_table=OBJECT_TABLE,
            source=SOURCE, type_id=1, group_property='23',
            context=_ctx(), supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual(res.status, 'ok')
        self.assertTrue(res.complete)
        self.assertEqual(_plain(res.rows), [
            {'missing': True, 'count': 1},
            {'group': None, 'count': 1},
            {'group': 'A', 'count': 1},
            {'group': 'a', 'count': 2},
            {'group': 'b', 'count': 1},
        ])

    def test_count_refuses_non_string_group_value_without_coercion(self):
        pins = _Pins()
        backend = _Backend()
        rows = [
            {'source_system': SOURCE, 'type_id': '1', 'id': '1', 'props_json': '{"23":42}'},
        ]
        executor = _Executor(pins, count_rows=rows)
        res = read_count(
            executor, backend, pins, _vector(), _policy(),
            publication_id='native-graph-1', object_table=OBJECT_TABLE,
            source=SOURCE, type_id=1, group_property='23',
            context=_ctx(), supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual((res.status, res.code, res.complete, res.rows, res.publication_id),
                         ('unsupported', 'INVALID_REQUEST', False, (), None))

    def test_count_work_cap_and_result_limit_pagination(self):
        pins = _Pins()
        backend = _Backend()
        rows = [
            {'source_system': SOURCE, 'type_id': '1', 'id': '1', 'props_json': '{"23":"alpha"}'},
            {'source_system': SOURCE, 'type_id': '1', 'id': '2', 'props_json': '{"23":"beta"}'},
        ]
        executor = _Executor(pins, count_rows=rows)

        work_capped = read_count(
            executor, backend, pins, _vector(), _policy(continuation_supported=True),
            publication_id='native-graph-1', object_table=OBJECT_TABLE,
            source=SOURCE, type_id=1, group_property='23',
            limit=100, work_limit=1, context=_ctx(),
            supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual((work_capped.status, work_capped.code, work_capped.complete, work_capped.rows, work_capped.cursor),
                         ('incomplete', 'WORK_LIMIT', False, (), None))

        pol = _policy(continuation_supported=True)
        page1 = read_count(
            executor, backend, pins, _vector(), pol,
            publication_id='native-graph-1', object_table=OBJECT_TABLE,
            source=SOURCE, type_id=1, group_property='23',
            limit=1, work_limit=100, context=_ctx(),
            supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual((page1.status, page1.code, page1.complete), ('incomplete', 'RESULT_LIMIT', False))
        self.assertEqual(_plain(page1.rows), [{'group': 'alpha', 'count': 1}])
        self.assertIsNotNone(page1.cursor)

        page2 = read_count(
            executor, backend, pins, _vector(), pol,
            publication_id='native-graph-1', object_table=OBJECT_TABLE,
            source=SOURCE, type_id=1, group_property='23',
            limit=1, work_limit=100, cursor=page1.cursor, context=_ctx(),
            supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual((page2.status, page2.code, page2.complete, page2.cursor), ('ok', None, True, None))
        self.assertEqual(_plain(page2.rows), [{'group': 'beta', 'count': 1}])

    def test_related_count_deduplicates_parallel_edges_and_rejects_dangling_endpoint(self):
        pins = _Pins()
        backend = _Backend()
        related_rows = [
            {
                's_source_system': SOURCE, 's_type_id': '1', 's_id': '1',
                'e_rel_type_id': '11', 'e_id': '1',
                'e_dst_type': '2', 'e_dst_id': '1',
                't_type_id': '2', 't_id': '1', 't_props_json': '{"23":"bridge"}',
            },
            {
                's_source_system': SOURCE, 's_type_id': '1', 's_id': '1',
                'e_rel_type_id': '11', 'e_id': '2',
                'e_dst_type': '2', 'e_dst_id': '1',
                't_type_id': '2', 't_id': '1', 't_props_json': '{"23":"bridge"}',
            },
        ]
        executor = _Executor(pins, related_rows=related_rows)
        res = execute_read(
            executor, backend, pins, _vector(), _policy(),
            publication_id='native-graph-1', tables=TABLES,
            operation='count',
            args={
                'source_system': SOURCE,
                'type_id': 1,
                'groupProperty': '23',
                'related': {'rel_type_id': 11, 'direction': 'out', 'groupProperty': '23'},
            },
            context=_ctx(), supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual((res.status, res.code, res.complete), ('ok', None, True))
        self.assertEqual(_plain(res.rows), [{'group': 'bridge', 'count': 1}])

        # Dangling endpoint raises ResolutionError.
        dangling = [dict(related_rows[0], t_type_id=None, t_id=None, t_props_json=None)]
        bad_exec = _Executor(pins, related_rows=dangling)
        with self.assertRaisesRegex(ResolutionError, 'endpoint absent'):
            read_count(
                bad_exec, backend, pins, _vector(), _policy(),
                publication_id='native-graph-1', object_table=OBJECT_TABLE,
                edge_table=EDGE_TABLE, source=SOURCE, type_id=1, group_property='23',
                related=RelatedCountSpec(11, 'out', '23'),
                context=_ctx(), supported_profiles=['ashlar-delta/0.3'],
                supported_revisions={SOURCE: ['fixture-schema-1']},
            )

    def test_table_replacement_during_list_raises_resolution_error(self):
        pins = _Pins()
        backend = _Backend()
        executor = _Executor(pins, list_rows=[])
        executor.replace_uuid_on_call = 2
        with self.assertRaisesRegex(ResolutionError, 'replaced'):
            read_list(
                executor, backend, pins, _vector(), _policy(),
                publication_id='native-graph-1', object_table=OBJECT_TABLE,
                source=SOURCE, type_id=1, equals={}, context=_ctx(),
                supported_profiles=['ashlar-delta/0.3'],
                supported_revisions={SOURCE: ['fixture-schema-1']},
            )

    def test_invalid_bounds_and_bool_as_int_refuse(self):
        pins = _Pins()
        backend = _Backend()
        executor = _Executor(pins)
        with self.assertRaises(ResolutionError):
            read_list(
                executor, backend, pins, _vector(), _policy(),
                publication_id='native-graph-1', object_table=OBJECT_TABLE,
                source=SOURCE, type_id=True, equals={}, context=_ctx(),
                supported_profiles=['ashlar-delta/0.3'],
                supported_revisions={SOURCE: ['fixture-schema-1']},
            )
        with self.assertRaises(ResolutionError):
            read_list(
                executor, backend, pins, _vector(), _policy(),
                publication_id='native-graph-1', object_table=OBJECT_TABLE,
                source=SOURCE, type_id=1, equals={}, limit=101, context=_ctx(),
                supported_profiles=['ashlar-delta/0.3'],
                supported_revisions={SOURCE: ['fixture-schema-1']},
            )
        with self.assertRaises(ResolutionError):
            read_list(
                executor, backend, pins, _vector(), _policy(),
                publication_id='native-graph-1', object_table=OBJECT_TABLE,
                source=SOURCE, type_id=1, equals={}, work_limit=0, context=_ctx(),
                supported_profiles=['ashlar-delta/0.3'],
                supported_revisions={SOURCE: ['fixture-schema-1']},
            )


class ReadProgressOutageDelegationUnitTests(unittest.TestCase):
    """Groups 2 & 3 (US-003-AC7, US-003-AC8): progress readiness, outage, delegation."""

    def _a1_lookup_row(self):
        return {
            'source_system': SOURCE,
            'type_id': '1',
            'id': '1',
            'entity_version': '1',
            'props_json': '{"23":"alpha"}',
            'retained_json': '{}',
            'lookup_hash': _sha_hash(SOURCE, 'type_id', 1, 1),
        }

    def test_progress_behind_returns_immediately_without_waiting(self):
        pins = _Pins()
        backend = _Backend()
        executor = _Executor(pins, lookup_rows=[self._a1_lookup_row()])

        # Even with wait_ms=30000, per 2026-12-12 owner decision, no waiting occurs.
        res = read_lookup(
            executor, backend, pins, _vector(), _policy(),
            publication_id='native-graph-1', table=OBJECT_TABLE, kind='object',
            source=SOURCE, type_id=1, entity_id=1,
            wait_ms=30000,
            minimum_progress={'native-feed': {'epoch': 'epoch-1', 'position': '3'}},
            context=_ctx(), supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual((res.status, res.code, res.complete, res.rows, res.publication_id),
                         ('not_ready', 'PROGRESS_BEHIND', False, (), 'native-graph-1'))
        self.assertEqual(_plain(res.source_progress), {'native-feed': {'epoch': 'epoch-1', 'position': '2'}})
        self.assertEqual(executor.calls, [])

    def test_progress_satisfied_and_incomparable(self):
        pins = _Pins()
        backend = _Backend()
        executor = _Executor(pins, lookup_rows=[self._a1_lookup_row()])

        ok = read_lookup(
            executor, backend, pins, _vector(), _policy(),
            publication_id='native-graph-1', table=OBJECT_TABLE, kind='object',
            source=SOURCE, type_id=1, entity_id=1,
            minimum_progress={'native-feed': {'epoch': 'epoch-1', 'position': '2'}},
            context=_ctx(), supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual((ok.status, ok.code, ok.complete), ('ok', None, True))
        self.assertEqual(_plain(ok.rows), [{
            'source_system': SOURCE, 'type_id': 1, 'id': 1, 'entity_version': 1,
            'props_json': '{"23":"alpha"}', 'retained_json': '{}',
        }])

        # Unknown feed -> PROGRESS_INCOMPARABLE.
        unknown = read_lookup(
            executor, backend, pins, _vector(), _policy(),
            publication_id='native-graph-1', table=OBJECT_TABLE, kind='object',
            source=SOURCE, type_id=1, entity_id=1,
            minimum_progress={'other-feed': {'epoch': 'epoch-1', 'position': '1'}},
            context=_ctx(), supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual((unknown.status, unknown.code, unknown.complete, unknown.rows),
                         ('recovery_required', 'PROGRESS_INCOMPARABLE', False, ()))

        # Mismatched epoch -> PROGRESS_INCOMPARABLE.
        wrong_epoch = read_lookup(
            executor, backend, pins, _vector(), _policy(),
            publication_id='native-graph-1', table=OBJECT_TABLE, kind='object',
            source=SOURCE, type_id=1, entity_id=1,
            minimum_progress={'native-feed': {'epoch': 'epoch-2', 'position': '1'}},
            context=_ctx(), supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual((wrong_epoch.status, wrong_epoch.code, wrong_epoch.complete, wrong_epoch.rows),
                         ('recovery_required', 'PROGRESS_INCOMPARABLE', False, ()))

        # Cursor-only publication progress without numeric position -> PROGRESS_INCOMPARABLE.
        cursor_backend = _Backend(source_progress={'native-feed': {'epoch': 'epoch-1', 'cursor': '1775'}})
        incomparable = read_lookup(
            executor, cursor_backend, pins, _vector(), _policy(),
            publication_id='native-graph-1', table=OBJECT_TABLE, kind='object',
            source=SOURCE, type_id=1, entity_id=1,
            minimum_progress={'native-feed': {'epoch': 'epoch-1', 'position': '1'}},
            context=_ctx(), supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual((incomparable.status, incomparable.code, incomparable.complete),
                         ('recovery_required', 'PROGRESS_INCOMPARABLE', False))

    def test_authorization_precedes_progress_disclosure_and_store_outage(self):
        pins = _Pins()
        backend = _Backend()
        backend.descriptor_error = StoreUnavailableError('Delta metastore unreachable')
        executor = _Executor(pins)

        # Denied operation never discloses progress or calls backend/executor.
        denied = read_lookup(
            executor, backend, pins, _vector(), _policy(operation_allowed=False),
            publication_id='native-graph-1', table=OBJECT_TABLE, kind='object',
            source=SOURCE, type_id=1, entity_id=1,
            minimum_progress={'native-feed': {'epoch': 'epoch-1', 'position': '3'}},
            context=_ctx(), supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual((denied.status, denied.code, denied.complete, denied.rows, denied.publication_id),
                         ('denied', 'NOT_PERMITTED', False, (), None))
        self.assertEqual(_plain(denied.source_progress), {})
        self.assertEqual(backend.auth_calls, 0)
        self.assertEqual(executor.calls, [])

        # Host-level backend.authorize PermissionError also refuses before progress disclosure.
        host_denied = read_lookup(
            executor, backend, pins, _vector(), _policy(),
            publication_id='native-graph-1', table=OBJECT_TABLE, kind='object',
            source=SOURCE, type_id=1, entity_id=1,
            minimum_progress={'native-feed': {'epoch': 'epoch-1', 'position': '3'}},
            context=_ctx(custody='unauthorized'),
            supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual((host_denied.status, host_denied.code, host_denied.complete, host_denied.publication_id),
                         ('denied', 'NOT_PERMITTED', False, None))
        self.assertEqual(_plain(host_denied.source_progress), {})

    def test_store_outage_classifies_unavailable_without_masking_resolution_errors(self):
        pins = _Pins()
        # Outage during descriptor fetch -> unavailable/STORE_UNAVAILABLE, no publication_id.
        backend_down = _Backend()
        backend_down.descriptor_error = StoreUnavailableError('Manifest store unreachable')
        executor = _Executor(pins)
        res_desc = read_lookup(
            executor, backend_down, pins, _vector(), _policy(),
            publication_id='native-graph-1', table=OBJECT_TABLE, kind='object',
            source=SOURCE, type_id=1, entity_id=1, context=_ctx(),
            supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual((res_desc.status, res_desc.code, res_desc.complete, res_desc.rows, res_desc.publication_id),
                         ('unavailable', 'STORE_UNAVAILABLE', False, (), None))
        self.assertEqual(_plain(res_desc.source_progress), {})

        # Outage during SQL query execution -> unavailable/STORE_UNAVAILABLE.
        backend_ok = _Backend()
        exec_down = _Executor(pins, query_error=StoreUnavailableError('SQL warehouse offline'))
        res_query = read_lookup(
            exec_down, backend_ok, pins, _vector(), _policy(),
            publication_id='native-graph-1', table=OBJECT_TABLE, kind='object',
            source=SOURCE, type_id=1, entity_id=1, context=_ctx(),
            supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual((res_query.status, res_query.code, res_query.complete, res_query.publication_id),
                         ('unavailable', 'STORE_UNAVAILABLE', False, None))

        # Integrity error (replaced table UUID) is NOT masked as STORE_UNAVAILABLE.
        exec_replaced = _Executor(pins, lookup_rows=[self._a1_lookup_row()])
        exec_replaced.replace_uuid_on_call = 1
        with self.assertRaisesRegex(ResolutionError, 'replaced'):
            read_lookup(
                exec_replaced, backend_ok, pins, _vector(), _policy(),
                publication_id='native-graph-1', table=OBJECT_TABLE, kind='object',
                source=SOURCE, type_id=1, entity_id=1, context=_ctx(),
                supported_profiles=['ashlar-delta/0.3'],
                supported_revisions={SOURCE: ['fixture-schema-1']},
            )

    def test_delegation_unsupported_refuses_without_store_access_or_fallback(self):
        pins = _Pins()
        backend = _Backend()
        executor = _Executor(pins, lookup_rows=[self._a1_lookup_row()])
        res = read_lookup(
            executor, backend, pins, _vector(), _policy(delegation_supported=False),
            publication_id='native-graph-1', table=OBJECT_TABLE, kind='object',
            source=SOURCE, type_id=1, entity_id=1, context=_ctx(),
            supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual((res.status, res.code, res.complete, res.rows, res.publication_id),
                         ('unsupported', 'DELEGATION_UNSUPPORTED', False, (), None))
        self.assertEqual(_plain(res.source_progress), {})
        self.assertEqual(backend.auth_calls, 0)
        self.assertEqual(executor.calls, [])

        # Invalid wait_ms outside 0..30000 refuses as ResolutionError.
        with self.assertRaises(ResolutionError):
            read_lookup(
                executor, backend, pins, _vector(), _policy(),
                publication_id='native-graph-1', table=OBJECT_TABLE, kind='object',
                source=SOURCE, type_id=1, entity_id=1, wait_ms=30001, context=_ctx(),
                supported_profiles=['ashlar-delta/0.3'],
                supported_revisions={SOURCE: ['fixture-schema-1']},
            )


class ReadPolicyAndCursorUnitTests(unittest.TestCase):
    """Group 4 (US-003-AC9): injected policy port row/property hiding & cursor invalidation.

    Exercises local injected policy enforcement only; claims no Unity Catalog security.
    """

    def test_hidden_object_and_hidden_endpoint_edge_lookup_read_ok_empty(self):
        pins = _Pins()
        backend = _Backend()
        obj_row = {
            'source_system': SOURCE, 'type_id': '1', 'id': '1', 'entity_version': '1',
            'props_json': '{"23":"secret","24":"public"}', 'retained_json': '{}',
            'lookup_hash': _sha_hash(SOURCE, 'type_id', 1, 1),
        }
        exec_obj = _Executor(pins, lookup_rows=[obj_row])
        hidden_a1 = {'source_system': SOURCE, 'entity_kind': 'object', 'type_id': 1, 'id': 1}
        res_hidden = read_lookup(
            exec_obj, backend, pins, _vector(), _policy(hidden_identities=[hidden_a1]),
            publication_id='native-graph-1', table=OBJECT_TABLE, kind='object',
            source=SOURCE, type_id=1, entity_id=1, context=_ctx(),
            supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual((res_hidden.status, res_hidden.code, res_hidden.complete, res_hidden.rows),
                         ('ok', None, True, ()))

        # Edge lookup with a hidden endpoint is excluded (reads ok/empty).
        edge_row = {
            'source_system': SOURCE, 'rel_type_id': '11', 'id': '1', 'entity_version': '1',
            'source_type': '1', 'source_id': '1', 'target_type': '2', 'target_id': '1',
            'props_json': '{}', 'retained_json': '{}',
            'lookup_hash': _sha_hash(SOURCE, 'rel_type_id', 11, 1),
        }
        exec_edge = _Executor(pins, lookup_rows=[edge_row])
        res_edge = read_lookup(
            exec_edge, backend, pins, _vector(), _policy(hidden_identities=[hidden_a1]),
            publication_id='native-graph-1', table=EDGE_TABLE, object_table=OBJECT_TABLE,
            kind='edge', source=SOURCE, type_id=11, entity_id=1, context=_ctx(),
            supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual((res_edge.status, res_edge.code, res_edge.complete, res_edge.rows),
                         ('ok', None, True, ()))

        # Visible lookup with hidden property redacts the hidden property from props_json.
        res_redacted = read_lookup(
            exec_obj, backend, pins, _vector(), _policy(hidden_properties=['23']),
            publication_id='native-graph-1', table=OBJECT_TABLE, kind='object',
            source=SOURCE, type_id=1, entity_id=1, context=_ctx(),
            supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual((res_redacted.status, res_redacted.complete), ('ok', True))
        self.assertEqual(res_redacted.rows[0]['props_json'], '{"24":"public"}')

    def test_hidden_property_denied_before_sql_on_list_count_and_related_count(self):
        pins = _Pins()
        backend = _Backend()
        executor = _Executor(pins)

        # List equals on hidden property -> denied/NOT_PERMITTED, zero SQL.
        res_list = read_list(
            executor, backend, pins, _vector(), _policy(hidden_properties=['23']),
            publication_id='native-graph-1', object_table=OBJECT_TABLE,
            source=SOURCE, type_id=1, equals={'23': 'alpha'}, context=_ctx(),
            supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual((res_list.status, res_list.code, res_list.complete, res_list.rows, res_list.publication_id),
                         ('denied', 'NOT_PERMITTED', False, (), None))
        self.assertEqual(_plain(res_list.source_progress), {})

        # Count groupProperty on hidden property -> denied/NOT_PERMITTED, zero SQL.
        res_count = read_count(
            executor, backend, pins, _vector(), _policy(hidden_properties=['23']),
            publication_id='native-graph-1', object_table=OBJECT_TABLE,
            source=SOURCE, type_id=1, group_property='23', context=_ctx(),
            supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual((res_count.status, res_count.code, res_count.complete, res_count.publication_id),
                         ('denied', 'NOT_PERMITTED', False, None))

        # Related count with hidden related.groupProperty -> denied/NOT_PERMITTED, zero SQL.
        res_rel = read_count(
            executor, backend, pins, _vector(), _policy(hidden_properties=['24']),
            publication_id='native-graph-1', object_table=OBJECT_TABLE, edge_table=EDGE_TABLE,
            source=SOURCE, type_id=1, group_property='23',
            related=RelatedCountSpec(11, 'out', '24'), context=_ctx(),
            supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual((res_rel.status, res_rel.code, res_rel.complete, res_rel.publication_id),
                         ('denied', 'NOT_PERMITTED', False, None))
        self.assertEqual(backend.auth_calls, 0)
        self.assertEqual(executor.calls, [])

    def test_hidden_rows_do_not_influence_count_or_trigger_type_refusal(self):
        pins = _Pins()
        backend = _Backend()
        rows = [
            # Hidden row has non-string value 999; must be filtered out before grouping.
            {'source_system': SOURCE, 'type_id': '1', 'id': '1', 'props_json': '{"23":999}'},
            {'source_system': SOURCE, 'type_id': '1', 'id': '3', 'props_json': '{"23":"alpha"}'},
        ]
        executor = _Executor(pins, count_rows=rows)
        hidden_a1 = {'source_system': SOURCE, 'entity_kind': 'object', 'type_id': 1, 'id': 1}
        res = read_count(
            executor, backend, pins, _vector(), _policy(hidden_identities=[hidden_a1]),
            publication_id='native-graph-1', object_table=OBJECT_TABLE,
            source=SOURCE, type_id=1, group_property='23', context=_ctx(),
            supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual((res.status, res.complete), ('ok', True))
        self.assertEqual(_plain(res.rows), [{'group': 'alpha', 'count': 1}])

    def test_traverse_excludes_hidden_start_intermediate_terminal_and_edge(self):
        pins = _Pins()
        backend = _Backend()
        start_row = {
            'source_system': SOURCE, 'type_id': '1', 'id': '1', 'entity_version': '1',
            'props_json': '{"23":"alpha"}', 'retained_json': '{}',
            'lookup_hash': _sha_hash(SOURCE, 'type_id', 1, 1),
        }
        two_hop_rows = [
            {
                'e1_source_system': SOURCE, 'e1_rel_type_id': '11', 'e1_id': '1',
                'e1_dst_type': '2', 'e1_dst_id': '1', 'n1_type_id': '2', 'n1_id': '1',
                'e2_source_system': SOURCE, 'e2_rel_type_id': '12', 'e2_id': '3',
                'e2_dst_type': '3', 'e2_dst_id': '1', 'n2_type_id': '3', 'n2_id': '1',
            },
            {
                'e1_source_system': SOURCE, 'e1_rel_type_id': '11', 'e1_id': '2',
                'e1_dst_type': '2', 'e1_dst_id': '1', 'n1_type_id': '2', 'n1_id': '1',
                'e2_source_system': SOURCE, 'e2_rel_type_id': '12', 'e2_id': '4',
                'e2_dst_type': '3', 'e2_dst_id': '2', 'n2_type_id': '3', 'n2_id': '2',
            },
        ]
        steps = [{'rel_type_id': 11, 'direction': 'out'}, {'rel_type_id': 12, 'direction': 'out'}]

        # Hidden start -> ok/empty without executing edge join.
        exec_start = _Executor(pins, lookup_rows=[start_row], traverse_rows=two_hop_rows)
        hidden_a1 = {'source_system': SOURCE, 'entity_kind': 'object', 'type_id': 1, 'id': 1}
        res_start = read_traverse_api(
            exec_start, backend, pins, _vector(), _policy(hidden_identities=[hidden_a1]),
            publication_id='native-graph-1', object_table=OBJECT_TABLE, edge_table=EDGE_TABLE,
            source=SOURCE, start_type_id=1, start_id=1, steps=steps, mode='nodes',
            context=_ctx(), supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual((res_start.status, res_start.complete, res_start.rows), ('ok', True, ()))
        self.assertFalse(any('e1_source_system' in sql for sql, _ in exec_start.calls))

        # Hidden intermediate B1 -> all paths through B1 excluded.
        exec_mid = _Executor(pins, lookup_rows=[start_row], traverse_rows=two_hop_rows)
        hidden_b1 = {'source_system': SOURCE, 'entity_kind': 'object', 'type_id': 2, 'id': 1}
        res_mid = read_traverse_api(
            exec_mid, backend, pins, _vector(), _policy(hidden_identities=[hidden_b1]),
            publication_id='native-graph-1', object_table=OBJECT_TABLE, edge_table=EDGE_TABLE,
            source=SOURCE, start_type_id=1, start_id=1, steps=steps, mode='nodes',
            context=_ctx(), supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual((res_mid.status, res_mid.complete, res_mid.rows), ('ok', True, ()))

        # Hidden terminal C1 -> only C2 returned.
        exec_term = _Executor(pins, lookup_rows=[start_row], traverse_rows=two_hop_rows)
        hidden_c1 = {'source_system': SOURCE, 'entity_kind': 'object', 'type_id': 3, 'id': 1}
        res_term = read_traverse_api(
            exec_term, backend, pins, _vector(), _policy(hidden_identities=[hidden_c1]),
            publication_id='native-graph-1', object_table=OBJECT_TABLE, edge_table=EDGE_TABLE,
            source=SOURCE, start_type_id=1, start_id=1, steps=steps, mode='nodes',
            context=_ctx(), supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual(_plain(res_term.rows), [
            {'source_system': SOURCE, 'entity_kind': 'object', 'type_id': 3, 'id': 2},
        ])

        # Hidden edge (11, 1) -> only path using (11, 2) returned in paths mode.
        exec_edge = _Executor(pins, lookup_rows=[start_row], traverse_rows=two_hop_rows)
        hidden_e1 = {'source_system': SOURCE, 'entity_kind': 'edge', 'type_id': 11, 'id': 1}
        res_edge = read_traverse_api(
            exec_edge, backend, pins, _vector(), _policy(hidden_identities=[hidden_e1]),
            publication_id='native-graph-1', object_table=OBJECT_TABLE, edge_table=EDGE_TABLE,
            source=SOURCE, start_type_id=1, start_id=1, steps=steps, mode='paths',
            context=_ctx(), supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual([[(e['type_id'], e['id']) for e in p['edges']] for p in res_edge.rows],
                         [[(11, 2), (12, 4)]])

    def test_cursor_invalidated_by_policy_principal_publication_args_and_tamper(self):
        pins = _Pins()
        backend = _Backend()
        rows = [
            {'source_system': SOURCE, 'type_id': '1', 'id': '1', 'entity_version': '1',
             'props_json': '{"23":"alpha"}', 'retained_json': '{}'},
            {'source_system': SOURCE, 'type_id': '1', 'id': '3', 'entity_version': '1',
             'props_json': '{"23":"alpha"}', 'retained_json': '{}'},
        ]
        executor = _Executor(pins, list_rows=rows)
        pol = _policy(continuation_supported=True, cursor_secret=b'hmac-unit-key')

        page1 = read_list(
            executor, backend, pins, _vector(), pol,
            publication_id='native-graph-1', object_table=OBJECT_TABLE,
            source=SOURCE, type_id=1, equals={}, limit=1, work_limit=1000,
            context=_ctx(principal='reader', policy_revision='old-policy'),
            supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertIsNotNone(page1.cursor)

        # Changed policy_revision -> CURSOR_INVALID.
        res_pol = read_list(
            executor, backend, pins, _vector(), pol,
            publication_id='native-graph-1', object_table=OBJECT_TABLE,
            source=SOURCE, type_id=1, equals={}, limit=100, work_limit=1000,
            cursor=page1.cursor, context=_ctx(principal='reader', policy_revision='policy1'),
            supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual((res_pol.status, res_pol.code, res_pol.complete, res_pol.rows),
                         ('recovery_required', 'CURSOR_INVALID', False, ()))

        # Changed principal -> CURSOR_INVALID.
        res_user = read_list(
            executor, backend, pins, _vector(), pol,
            publication_id='native-graph-1', object_table=OBJECT_TABLE,
            source=SOURCE, type_id=1, equals={}, limit=100, work_limit=1000,
            cursor=page1.cursor, context=_ctx(principal='other-reader', policy_revision='old-policy'),
            supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual((res_user.status, res_user.code), ('recovery_required', 'CURSOR_INVALID'))

        # Changed publication_id -> CURSOR_INVALID (never silently continues on newer snapshot).
        res_pub = read_list(
            executor, backend, pins, _vector(pub_id='native-graph-2'), pol,
            publication_id='native-graph-2', object_table=OBJECT_TABLE,
            source=SOURCE, type_id=1, equals={}, limit=100, work_limit=1000,
            cursor=page1.cursor, context=_ctx(principal='reader', policy_revision='old-policy'),
            supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual((res_pub.status, res_pub.code), ('recovery_required', 'CURSOR_INVALID'))

        # Changed equals filter -> CURSOR_INVALID.
        res_args = read_list(
            executor, backend, pins, _vector(), pol,
            publication_id='native-graph-1', object_table=OBJECT_TABLE,
            source=SOURCE, type_id=1, equals={'23': 'alpha'}, limit=100, work_limit=1000,
            cursor=page1.cursor, context=_ctx(principal='reader', policy_revision='old-policy'),
            supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual((res_args.status, res_args.code), ('recovery_required', 'CURSOR_INVALID'))

        # Tampered cursor HMAC -> CURSOR_INVALID.
        tampered = page1.cursor[:-1] + ('0' if page1.cursor[-1] != '0' else '1')
        res_tamper = read_list(
            executor, backend, pins, _vector(), pol,
            publication_id='native-graph-1', object_table=OBJECT_TABLE,
            source=SOURCE, type_id=1, equals={}, limit=100, work_limit=1000,
            cursor=tampered, context=_ctx(principal='reader', policy_revision='old-policy'),
            supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual((res_tamper.status, res_tamper.code), ('recovery_required', 'CURSOR_INVALID'))


if __name__ == '__main__':
    unittest.main()
