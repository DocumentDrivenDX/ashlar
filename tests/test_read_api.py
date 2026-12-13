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
    InjectedReadPolicy,
    ReadContext,
    RelatedCountSpec,
    execute_read,
    read_count,
    read_list,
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


if __name__ == '__main__':
    unittest.main()
