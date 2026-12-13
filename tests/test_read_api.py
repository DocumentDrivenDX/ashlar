# SPDX-License-Identifier: MIT OR Apache-2.0
"""Fast non-Spark unit tests for ashlar.read_api (CONTRACT-002 native reads)."""
import base64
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
    StoreUnavailableError,
    execute_read,
    read_changes_api,
    read_count,
    read_history_api,
    read_list,
    read_lookup,
    read_traverse_api,
)

OBJECT_TABLE = 'cat.sch.object_current'
EDGE_TABLE = 'cat.sch.edge_current'
HISTORY_TABLE = 'cat.sch.whole_source_history'
OBJ_UUID = 'uuid-object'
EDGE_UUID = 'uuid-edge'
HIST_UUID = 'uuid-history'
SOURCE = 'whole-fixture'
TABLES = {
    'object_current': OBJECT_TABLE,
    'edge_current': EDGE_TABLE,
    'whole_source_history': HISTORY_TABLE,
}
TEST_CURSOR_SECRET = b'0123456789abcdef0123456789abcdef'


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
    props_json='{"23":"secret","24":"public"}',
    retained_json='{"23":"secret-retained","keep":"ok"}',
    endpoints=None,
    corrupt_payload=False,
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
        'position': position,
        'delivery_id': delivery_id,
        'raw_digest': digest,
        'operation': operation,
        'state': {
            'key': {'source': source, 'kind': kind, 'type_id': type_id, 'id': entity_id},
            'version': version,
            'schema_revision': schema_revision,
            'props_json': 'not-json' if corrupt_payload else props_json,
            'retained_json': 'not-json' if corrupt_payload else retained_json,
            'endpoints': endpoints,
        },
    }
    return {
        'feed': feed,
        'epoch': epoch,
        'delivery_id': delivery_id,
        'digest': 'bad' if corrupt_payload else digest,
        'change_json': json.dumps(change, separators=(',', ':')),
        'raw_base64': '!!!' if corrupt_payload else base64.b64encode(raw_bytes).decode('ascii'),
    }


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
                 hist_version=4, source_progress=None, feed_retention=None):
        self.profile = profile
        self.versions = {
            OBJECT_TABLE: obj_version,
            EDGE_TABLE: edge_version,
            HISTORY_TABLE: hist_version,
        }
        self.uuids = {
            OBJECT_TABLE: OBJ_UUID,
            EDGE_TABLE: EDGE_UUID,
            HISTORY_TABLE: HIST_UUID,
        }
        self.source_progress = (
            {'native-feed': {'epoch': 'epoch-1', 'position': '2'}}
            if source_progress is None else source_progress
        )
        self.feed_retention = feed_retention
        self.auth_calls = 0
        self.validate_calls = 0
        self.descriptor_error = None
        self.inspect_error = None

    def authorize(self, context, publication_id, tables):
        self.auth_calls += 1
        if context != 'authorized':
            raise PermissionError('Denied')

    def descriptors(self, publication_id):
        if self.descriptor_error is not None:
            raise self.descriptor_error
        report = {'complete': True}
        if self.feed_retention is not None:
            report['feed_retention'] = self.feed_retention
        return [{
            'publication_id': publication_id,
            'profile_version': self.profile,
            'table_versions_json': json.dumps(self.versions),
            'schema_revisions_json': json.dumps({SOURCE: 'fixture-schema-1'}),
            'source_progress_json': json.dumps(self.source_progress),
            'validation_report_json': json.dumps(report),
            'recorded_at': '1791478800000000',
        }]

    def validate_descriptor(self, descriptor, context):
        assert isinstance(descriptor, Descriptor)
        self.validate_calls += 1

    def inspect_snapshot(self, table, version):
        if self.inspect_error is not None:
            raise self.inspect_error
        return Snapshot(table, self.uuids[table], version)


class _Executor:
    def __init__(self, pins, *, list_rows=(), count_rows=(), related_rows=(),
                 lookup_rows=(), traverse_rows=(), history_rows=(), query_error=None):
        self.pins = pins
        self.list_rows = list(list_rows)
        self.count_rows = list(count_rows)
        self.related_rows = list(related_rows)
        self.lookup_rows = list(lookup_rows)
        self.traverse_rows = list(traverse_rows)
        self.history_rows = list(history_rows)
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
            if '`whole_source_history`' in sql:
                return SQLResult([{'id': HIST_UUID}])
            raise AssertionError('Unexpected DESCRIBE DETAIL: ' + sql)
        if '`whole_source_history`' in sql:
            return SQLResult(list(self.history_rows))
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


def _vector(pub_id='native-graph-1', *, obj_version=2, edge_version=3, hist_version=4):
    return PinVector(
        authority='unit-test',
        scope_kind='manifest',
        scope_id=pub_id,
        custody_digest='a' * 64,
        targets={
            OBJECT_TABLE: (OBJ_UUID, obj_version),
            EDGE_TABLE: (EDGE_UUID, edge_version),
            HISTORY_TABLE: (HIST_UUID, hist_version),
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

    def test_list_result_limit_without_and_with_signed_continuation(self):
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
        self.assertEqual((capped.status, capped.code, capped.complete, capped.cursor),
                         ('incomplete', 'RESULT_LIMIT', False, None))
        self.assertEqual(_plain(capped.rows), [{
            'source_system': SOURCE, 'type_id': 1, 'id': 1,
            'entity_version': 1, 'props_json': '{"23":"alpha"}', 'retained_json': '{}',
        }])

        # Continuation without cursor_secret refuses (no unsigned cursor path).
        with self.assertRaisesRegex(ResolutionError, 'cursor_secret'):
            _policy(continuation_supported=True)

        # With signed continuation: emits signed cursor and page 2 completes cleanly.
        pol = _policy(continuation_supported=True, cursor_secret=TEST_CURSOR_SECRET)
        page1 = read_list(
            executor, backend, pins, _vector(), pol,
            publication_id='native-graph-1', object_table=OBJECT_TABLE,
            source=SOURCE, type_id=1, equals={},
            limit=1, work_limit=1000, context=_ctx(),
            supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual((page1.status, page1.code, page1.complete), ('incomplete', 'RESULT_LIMIT', False))
        self.assertIsNotNone(page1.cursor)

        page2 = read_list(
            executor, backend, pins, _vector(), pol,
            publication_id='native-graph-1', object_table=OBJECT_TABLE,
            source=SOURCE, type_id=1, equals={},
            limit=1, work_limit=1000, cursor=page1.cursor, context=_ctx(),
            supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual((page2.status, page2.code, page2.complete, page2.cursor), ('ok', None, True, None))
        self.assertEqual([r['id'] for r in page2.rows], [3])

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

        res_str = read_list(
            executor, backend, pins, _vector(), _policy(),
            publication_id='native-graph-1', object_table=OBJECT_TABLE,
            source=SOURCE, type_id=1, equals={'23': '1'},
            context=_ctx(), supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual([r['id'] for r in res_str.rows], [1])

        res_int = read_list(
            executor, backend, pins, _vector(), _policy(),
            publication_id='native-graph-1', object_table=OBJECT_TABLE,
            source=SOURCE, type_id=1, equals={'23': 1},
            context=_ctx(), supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual([r['id'] for r in res_int.rows], [2])

        res_null = read_list(
            executor, backend, pins, _vector(), _policy(),
            publication_id='native-graph-1', object_table=OBJECT_TABLE,
            source=SOURCE, type_id=1, equals={'24': None},
            context=_ctx(), supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual([r['id'] for r in res_null.rows], [1])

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
        self.assertEqual((res.status, res.complete), ('ok', True))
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
        rows = [{'source_system': SOURCE, 'type_id': '1', 'id': '1', 'props_json': '{"23":42}'}]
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
        pol = _policy(continuation_supported=True, cursor_secret=TEST_CURSOR_SECRET)

        work_capped = read_count(
            executor, backend, pins, _vector(), pol,
            publication_id='native-graph-1', object_table=OBJECT_TABLE,
            source=SOURCE, type_id=1, group_property='23',
            limit=100, work_limit=1, context=_ctx(),
            supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual((work_capped.status, work_capped.code, work_capped.complete, work_capped.rows, work_capped.cursor),
                         ('incomplete', 'WORK_LIMIT', False, (), None))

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

    def test_related_count_deduplicates_parallel_edges_and_rejects_dangling_visible_endpoint(self):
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

        # Dangling visible endpoint raises ResolutionError.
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

    def test_invalid_bounds_and_shapes_return_unsupported_invalid_request(self):
        pins = _Pins()
        backend = _Backend()
        executor = _Executor(pins)

        invalid_calls = [
            read_list(
                executor, backend, pins, _vector(), _policy(),
                publication_id='native-graph-1', object_table=OBJECT_TABLE,
                source=SOURCE, type_id=True, equals={}, context=_ctx(),
                supported_profiles=['ashlar-delta/0.3'],
                supported_revisions={SOURCE: ['fixture-schema-1']},
            ),
            read_list(
                executor, backend, pins, _vector(), _policy(),
                publication_id='native-graph-1', object_table=OBJECT_TABLE,
                source=SOURCE, type_id=1, equals={}, limit=101, context=_ctx(),
                supported_profiles=['ashlar-delta/0.3'],
                supported_revisions={SOURCE: ['fixture-schema-1']},
            ),
            read_list(
                executor, backend, pins, _vector(), _policy(),
                publication_id='native-graph-1', object_table=OBJECT_TABLE,
                source=SOURCE, type_id=1, equals={}, work_limit=0, context=_ctx(),
                supported_profiles=['ashlar-delta/0.3'],
                supported_revisions={SOURCE: ['fixture-schema-1']},
            ),
            read_lookup(
                executor, backend, pins, _vector(), _policy(),
                publication_id='native-graph-1', table=OBJECT_TABLE, kind='object',
                source=SOURCE, type_id=1, entity_id=1, wait_ms=30001, context=_ctx(),
                supported_profiles=['ashlar-delta/0.3'],
                supported_revisions={SOURCE: ['fixture-schema-1']},
            ),
            execute_read(
                executor, backend, pins, _vector(), _policy(),
                publication_id='native-graph-1', tables=TABLES,
                operation='list', args={'wrong': 1}, context=_ctx(),
                supported_profiles=['ashlar-delta/0.3'],
                supported_revisions={SOURCE: ['fixture-schema-1']},
            ),
            execute_read(
                executor, backend, pins, _vector(), _policy(),
                publication_id='native-graph-1', tables=TABLES,
                operation='traverse',
                args={
                    'start': {'source_system': SOURCE, 'entity_kind': 'object', 'type_id': 1, 'id': 1},
                    'steps': [
                        {'rel_type_id': 11, 'direction': 'out'},
                        {'rel_type_id': 12, 'direction': 'out'},
                        {'rel_type_id': 13, 'direction': 'out'},
                    ],
                    'mode': 'nodes',
                },
                context=_ctx(), supported_profiles=['ashlar-delta/0.3'],
                supported_revisions={SOURCE: ['fixture-schema-1']},
            ),
            execute_read(
                executor, backend, pins, _vector(), _policy(),
                publication_id='native-graph-1', tables=TABLES,
                operation='unknown', args={}, context=_ctx(),
                supported_profiles=['ashlar-delta/0.3'],
                supported_revisions={SOURCE: ['fixture-schema-1']},
            ),
            read_lookup(
                executor, backend, pins, _vector(), _policy(),
                publication_id='native-graph-1', table=OBJECT_TABLE, kind='object',
                source=SOURCE, type_id=1, entity_id=1,
                context=ReadContext('', 'policy1'),
                supported_profiles=['ashlar-delta/0.3'],
                supported_revisions={SOURCE: ['fixture-schema-1']},
            ),
            read_lookup(
                executor, backend, pins, _vector(), _policy(),
                publication_id='native-graph-1', table=OBJECT_TABLE, kind='object',
                source=SOURCE, type_id=1, entity_id=1,
                context=ReadContext('reader', ''),
                supported_profiles=['ashlar-delta/0.3'],
                supported_revisions={SOURCE: ['fixture-schema-1']},
            ),
            read_count(
                executor, backend, pins, _vector(), _policy(),
                publication_id='native-graph-1', object_table=OBJECT_TABLE,
                edge_table=EDGE_TABLE, source=SOURCE, type_id=1, group_property='23',
                related=RelatedCountSpec(11, 'sideways', '23'),
                context=_ctx(), supported_profiles=['ashlar-delta/0.3'],
                supported_revisions={SOURCE: ['fixture-schema-1']},
            ),
        ]
        for res in invalid_calls:
            self.assertEqual((res.status, res.code, res.complete, res.rows, res.publication_id),
                             ('unsupported', 'INVALID_REQUEST', False, (), None))
            self.assertEqual(_plain(res.source_progress), {})
        self.assertEqual(executor.calls, [])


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

        for bad_progress, target_backend in (
            ({'other-feed': {'epoch': 'epoch-1', 'position': '1'}}, backend),
            ({'native-feed': {'epoch': 'epoch-2', 'position': '1'}}, backend),
            ({'native-feed': {'epoch': 'epoch-1', 'position': '1'}},
             _Backend(source_progress={'native-feed': {'epoch': 'epoch-1', 'cursor': '1775'}})),
        ):
            incomp = read_lookup(
                executor, target_backend, pins, _vector(), _policy(),
                publication_id='native-graph-1', table=OBJECT_TABLE, kind='object',
                source=SOURCE, type_id=1, entity_id=1,
                minimum_progress=bad_progress,
                context=_ctx(), supported_profiles=['ashlar-delta/0.3'],
                supported_revisions={SOURCE: ['fixture-schema-1']},
            )
            self.assertEqual((incomp.status, incomp.code, incomp.complete, incomp.rows),
                             ('recovery_required', 'PROGRESS_INCOMPARABLE', False, ()))

    def test_authorization_precedes_progress_disclosure_and_store_outage(self):
        pins = _Pins()
        backend = _Backend()
        backend.descriptor_error = StoreUnavailableError('Delta metastore unreachable')
        executor = _Executor(pins)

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


class ReadPolicyAndCursorUnitTests(unittest.TestCase):
    """Group 4 (US-003-AC9): injected policy port row/property hiding, work_limit, cursors.

    Exercises local injected policy enforcement only; claims no Unity Catalog security.
    """

    def test_hidden_object_edge_and_props_retained_redaction(self):
        pins = _Pins()
        backend = _Backend()
        obj_row = {
            'source_system': SOURCE, 'type_id': '1', 'id': '1', 'entity_version': '1',
            'props_json': '{"23":"secret","24":"public"}',
            'retained_json': '{"23":"secret-retained","nested":{"23":"drop","ok":1},"keep":"yes"}',
            'lookup_hash': _sha_hash(SOURCE, 'type_id', 1, 1),
        }
        exec_obj = _Executor(pins, lookup_rows=[obj_row], list_rows=[obj_row])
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

        # Visible lookup and list redact hidden property from BOTH props_json and retained_json.
        res_lookup = read_lookup(
            exec_obj, backend, pins, _vector(), _policy(hidden_properties=['23']),
            publication_id='native-graph-1', table=OBJECT_TABLE, kind='object',
            source=SOURCE, type_id=1, entity_id=1, context=_ctx(),
            supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual(res_lookup.rows[0]['props_json'], '{"24":"public"}')
        self.assertEqual(res_lookup.rows[0]['retained_json'], '{"nested":{"ok":1},"keep":"yes"}')

        res_list = read_list(
            exec_obj, backend, pins, _vector(), _policy(hidden_properties=['23']),
            publication_id='native-graph-1', object_table=OBJECT_TABLE,
            source=SOURCE, type_id=1, equals={}, context=_ctx(),
            supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual(res_list.rows[0]['props_json'], '{"24":"public"}')
        self.assertEqual(res_list.rows[0]['retained_json'], '{"nested":{"ok":1},"keep":"yes"}')

    def test_hidden_property_denied_before_sql_on_list_count_and_related_count(self):
        pins = _Pins()
        backend = _Backend()
        executor = _Executor(pins)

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

        res_count = read_count(
            executor, backend, pins, _vector(), _policy(hidden_properties=['23']),
            publication_id='native-graph-1', object_table=OBJECT_TABLE,
            source=SOURCE, type_id=1, group_property='23', context=_ctx(),
            supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual((res_count.status, res_count.code, res_count.complete, res_count.publication_id),
                         ('denied', 'NOT_PERMITTED', False, None))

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

    def test_work_limit_counts_only_visible_rows_across_all_operations(self):
        pins = _Pins()
        backend = _Backend(source_progress={'native-feed': {'epoch': 'epoch-1', 'position': '3'}})
        hidden_a1 = {'source_system': SOURCE, 'entity_kind': 'object', 'type_id': 1, 'id': 1}
        pol = _policy(hidden_identities=[hidden_a1])

        # list: 1 hidden + 1 visible with work_limit=1 -> ok (NOT WORK_LIMIT).
        list_rows = [
            {'source_system': SOURCE, 'type_id': '1', 'id': '1', 'entity_version': '1',
             'props_json': '{"23":"alpha"}', 'retained_json': '{}'},
            {'source_system': SOURCE, 'type_id': '1', 'id': '3', 'entity_version': '1',
             'props_json': '{"23":"alpha"}', 'retained_json': '{}'},
        ]
        res_list = read_list(
            _Executor(pins, list_rows=list_rows), backend, pins, _vector(), pol,
            publication_id='native-graph-1', object_table=OBJECT_TABLE,
            source=SOURCE, type_id=1, equals={}, limit=100, work_limit=1,
            context=_ctx(), supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual((res_list.status, res_list.complete), ('ok', True))
        self.assertEqual([r['id'] for r in res_list.rows], [3])

        # count: 1 hidden + 1 visible with work_limit=1 -> ok.
        res_count = read_count(
            _Executor(pins, count_rows=list_rows), backend, pins, _vector(), pol,
            publication_id='native-graph-1', object_table=OBJECT_TABLE,
            source=SOURCE, type_id=1, group_property='23', limit=100, work_limit=1,
            context=_ctx(), supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual((res_count.status, res_count.complete), ('ok', True))
        self.assertEqual(_plain(res_count.rows), [{'group': 'alpha', 'count': 1}])

        # related-count: 1 hidden edge + 1 visible edge with work_limit=1 -> ok.
        hidden_e1 = {'source_system': SOURCE, 'entity_kind': 'edge', 'type_id': 11, 'id': 1}
        rel_rows = [
            {
                's_source_system': SOURCE, 's_type_id': '1', 's_id': '1',
                'e_rel_type_id': '11', 'e_id': '1', 'e_dst_type': '2', 'e_dst_id': '1',
                't_type_id': '2', 't_id': '1', 't_props_json': '{"23":"bridge"}',
            },
            {
                's_source_system': SOURCE, 's_type_id': '1', 's_id': '1',
                'e_rel_type_id': '11', 'e_id': '2', 'e_dst_type': '2', 'e_dst_id': '1',
                't_type_id': '2', 't_id': '1', 't_props_json': '{"23":"bridge"}',
            },
        ]
        res_rel = read_count(
            _Executor(pins, related_rows=rel_rows), backend, pins, _vector(),
            _policy(hidden_identities=[hidden_e1]),
            publication_id='native-graph-1', object_table=OBJECT_TABLE, edge_table=EDGE_TABLE,
            source=SOURCE, type_id=1, group_property='23',
            related=RelatedCountSpec(11, 'out', '23'), limit=100, work_limit=1,
            context=_ctx(), supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual((res_rel.status, res_rel.complete), ('ok', True))
        self.assertEqual(_plain(res_rel.rows), [{'group': 'bridge', 'count': 1}])

        # traverse: 1 hidden path + 1 visible path with work_limit=1 -> ok.
        start_row = {
            'source_system': SOURCE, 'type_id': '1', 'id': '1',
            'lookup_hash': _sha_hash(SOURCE, 'type_id', 1, 1),
        }
        trav_rows = [
            {
                'e1_source_system': SOURCE, 'e1_rel_type_id': '11', 'e1_id': '1',
                'e1_dst_type': '2', 'e1_dst_id': '1', 'n1_type_id': '2', 'n1_id': '1',
            },
            {
                'e1_source_system': SOURCE, 'e1_rel_type_id': '11', 'e1_id': '2',
                'e1_dst_type': '2', 'e1_dst_id': '1', 'n1_type_id': '2', 'n1_id': '1',
            },
        ]
        res_trav = read_traverse_api(
            _Executor(pins, lookup_rows=[start_row], traverse_rows=trav_rows),
            backend, pins, _vector(), _policy(hidden_identities=[hidden_e1]),
            publication_id='native-graph-1', object_table=OBJECT_TABLE, edge_table=EDGE_TABLE,
            source=SOURCE, start_type_id=1, start_id=1,
            steps=[{'rel_type_id': 11, 'direction': 'out'}], mode='paths',
            limit=100, work_limit=1, context=_ctx(),
            supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual((res_trav.status, res_trav.complete), ('ok', True))
        self.assertEqual(len(res_trav.rows), 1)

        # changes: 1 hidden entry + 1 visible entry after '0' with work_limit=1 -> ok.
        hist_rows = [
            _history_row(position='1', delivery_id='h1', entity_id=1),
            _history_row(position='2', delivery_id='h2', entity_id=3),
        ]
        res_changes = read_changes_api(
            _Executor(pins, history_rows=hist_rows), backend, pins, _vector(), pol,
            publication_id='native-graph-1', history_table=HISTORY_TABLE, object_table=OBJECT_TABLE,
            feed='native-feed', epoch='epoch-1', after='0', limit=100, work_limit=1,
            context=_ctx(), supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual((res_changes.status, res_changes.complete), ('ok', True))
        self.assertEqual([r['delivery_id'] for r in res_changes.rows], ['h2'])

    def test_corrupt_hidden_row_never_raises_across_operations(self):
        pins = _Pins()
        backend = _Backend(source_progress={'native-feed': {'epoch': 'epoch-1', 'position': '2'}})
        hidden_a1 = {'source_system': SOURCE, 'entity_kind': 'object', 'type_id': 1, 'id': 1}
        pol = _policy(hidden_identities=[hidden_a1])

        corrupt_obj = {
            'source_system': SOURCE, 'type_id': '1', 'id': '1', 'entity_version': 'not-an-int',
            'props_json': '{corrupt', 'retained_json': '{corrupt',
            'lookup_hash': _sha_hash(SOURCE, 'type_id', 1, 1),
        }
        good_obj = {
            'source_system': SOURCE, 'type_id': '1', 'id': '3', 'entity_version': '1',
            'props_json': '{"23":"alpha"}', 'retained_json': '{}',
            'lookup_hash': _sha_hash(SOURCE, 'type_id', 1, 3),
        }

        # lookup on hidden corrupt object -> ok/empty.
        res_lookup = read_lookup(
            _Executor(pins, lookup_rows=[corrupt_obj]), backend, pins, _vector(), pol,
            publication_id='native-graph-1', table=OBJECT_TABLE, kind='object',
            source=SOURCE, type_id=1, entity_id=1, context=_ctx(),
            supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual((res_lookup.status, res_lookup.complete, res_lookup.rows), ('ok', True, ()))

        # lookup on edge with hidden endpoint and corrupt payload -> ok/empty.
        corrupt_edge = {
            'source_system': SOURCE, 'rel_type_id': '11', 'id': '1', 'entity_version': 'bad',
            'source_type': '1', 'source_id': '1', 'target_type': '2', 'target_id': '1',
            'props_json': '{corrupt', 'retained_json': '{corrupt',
            'lookup_hash': _sha_hash(SOURCE, 'rel_type_id', 11, 1),
        }
        res_edge = read_lookup(
            _Executor(pins, lookup_rows=[corrupt_edge]), backend, pins, _vector(), pol,
            publication_id='native-graph-1', table=EDGE_TABLE, object_table=OBJECT_TABLE,
            kind='edge', source=SOURCE, type_id=11, entity_id=1, context=_ctx(),
            supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual((res_edge.status, res_edge.complete, res_edge.rows), ('ok', True, ()))

        # list & count skip corrupt hidden row cleanly and return visible row.
        res_list = read_list(
            _Executor(pins, list_rows=[corrupt_obj, good_obj]), backend, pins, _vector(), pol,
            publication_id='native-graph-1', object_table=OBJECT_TABLE,
            source=SOURCE, type_id=1, equals={}, context=_ctx(),
            supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual([r['id'] for r in res_list.rows], [3])

        res_count = read_count(
            _Executor(pins, count_rows=[corrupt_obj, good_obj]), backend, pins, _vector(), pol,
            publication_id='native-graph-1', object_table=OBJECT_TABLE,
            source=SOURCE, type_id=1, group_property='23', context=_ctx(),
            supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual(_plain(res_count.rows), [{'group': 'alpha', 'count': 1}])

        # related-count skips dangling/corrupt hidden row without raising.
        corrupt_rel = [
            {
                's_source_system': SOURCE, 's_type_id': '1', 's_id': '1',
                'e_rel_type_id': '11', 'e_id': '1', 'e_dst_type': '2', 'e_dst_id': '1',
                't_type_id': None, 't_id': None, 't_props_json': '{corrupt',
            },
        ]
        res_rel = read_count(
            _Executor(pins, related_rows=corrupt_rel), backend, pins, _vector(), pol,
            publication_id='native-graph-1', object_table=OBJECT_TABLE, edge_table=EDGE_TABLE,
            source=SOURCE, type_id=1, group_property='23',
            related=RelatedCountSpec(11, 'out', '23'), context=_ctx(),
            supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual((res_rel.status, res_rel.complete, res_rel.rows), ('ok', True, ()))

        # changes skips corrupt hidden history row without raising.
        corrupt_hist = _history_row(position='1', delivery_id='h-bad', entity_id=1, corrupt_payload=True)
        good_hist = _history_row(position='2', delivery_id='h-good', entity_id=3)
        res_changes = read_changes_api(
            _Executor(pins, history_rows=[corrupt_hist, good_hist]), backend, pins, _vector(), pol,
            publication_id='native-graph-1', history_table=HISTORY_TABLE, object_table=OBJECT_TABLE,
            feed='native-feed', epoch='epoch-1', after='0', context=_ctx(),
            supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual([r['delivery_id'] for r in res_changes.rows], ['h-good'])

    def test_history_and_changes_enforce_row_endpoint_and_property_policy(self):
        pins = _Pins()
        backend = _Backend(source_progress={'native-feed': {'epoch': 'epoch-1', 'position': '3'}})
        hidden_a1 = {'source_system': SOURCE, 'entity_kind': 'object', 'type_id': 1, 'id': 1}
        pol = _policy(hidden_identities=[hidden_a1], hidden_properties=['23'])

        obj_hidden_hist = _history_row(position='1', delivery_id='h-obj-hidden', entity_id=1)
        edge_hidden_ep_hist = _history_row(
            position='2', delivery_id='h-edge-hidden-ep', kind='edge', type_id=11, entity_id=1,
            endpoints=[
                {'source': SOURCE, 'kind': 'object', 'type_id': 1, 'id': 1},
                {'source': SOURCE, 'kind': 'object', 'type_id': 2, 'id': 1},
            ],
        )
        obj_visible_hist = _history_row(position='3', delivery_id='h-obj-visible', entity_id=3)

        # history on hidden object -> ok/empty (indistinguishable from absent).
        h_hidden = execute_read(
            _Executor(pins, history_rows=[obj_hidden_hist]), backend, pins, _vector(), pol,
            publication_id='native-graph-1', tables=TABLES, operation='history',
            args={'identity': hidden_a1, 'entity_version': 1}, context=_ctx(),
            supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual((h_hidden.status, h_hidden.complete, h_hidden.rows), ('ok', True, ()))

        # history on edge with hidden endpoint -> ok/empty.
        h_edge = execute_read(
            _Executor(pins, history_rows=[edge_hidden_ep_hist]), backend, pins, _vector(), pol,
            publication_id='native-graph-1', tables=TABLES, operation='history',
            args={
                'identity': {'source_system': SOURCE, 'entity_kind': 'edge', 'type_id': 11, 'id': 1},
                'entity_version': 1,
            },
            context=_ctx(), supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual((h_edge.status, h_edge.complete, h_edge.rows), ('ok', True, ()))

        # history on visible object redacts hidden property from BOTH props_json and retained_json.
        h_vis = execute_read(
            _Executor(pins, history_rows=[obj_visible_hist]), backend, pins, _vector(), pol,
            publication_id='native-graph-1', tables=TABLES, operation='history',
            args={
                'identity': {'source_system': SOURCE, 'entity_kind': 'object', 'type_id': 1, 'id': 3},
                'entity_version': 1,
            },
            context=_ctx(), supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual(len(h_vis.rows), 1)
        self.assertEqual(h_vis.rows[0]['props_json'], '{"24":"public"}')
        self.assertEqual(h_vis.rows[0]['retained_json'], '{"keep":"ok"}')

        # changes omits hidden object and hidden-endpoint edge, and redacts visible entry.
        ch_res = execute_read(
            _Executor(pins, history_rows=[obj_hidden_hist, edge_hidden_ep_hist, obj_visible_hist]),
            backend, pins, _vector(), pol,
            publication_id='native-graph-1', tables=TABLES, operation='changes',
            args={'feed': 'native-feed', 'epoch': 'epoch-1', 'after': '0'}, context=_ctx(),
            supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual((ch_res.status, ch_res.complete), ('ok', True))
        self.assertEqual([r['delivery_id'] for r in ch_res.rows], ['h-obj-visible'])
        self.assertEqual(ch_res.rows[0]['props_json'], '{"24":"public"}')
        self.assertEqual(ch_res.rows[0]['retained_json'], '{"keep":"ok"}')

    def test_traverse_excludes_hidden_start_intermediate_terminal_and_edge(self):
        pins = _Pins()
        backend = _Backend()
        start_row = {
            'source_system': SOURCE, 'type_id': '1', 'id': '1',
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

        hidden_b1 = {'source_system': SOURCE, 'entity_kind': 'object', 'type_id': 2, 'id': 1}
        res_mid = read_traverse_api(
            _Executor(pins, lookup_rows=[start_row], traverse_rows=two_hop_rows),
            backend, pins, _vector(), _policy(hidden_identities=[hidden_b1]),
            publication_id='native-graph-1', object_table=OBJECT_TABLE, edge_table=EDGE_TABLE,
            source=SOURCE, start_type_id=1, start_id=1, steps=steps, mode='nodes',
            context=_ctx(), supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual((res_mid.status, res_mid.complete, res_mid.rows), ('ok', True, ()))

        hidden_c1 = {'source_system': SOURCE, 'entity_kind': 'object', 'type_id': 3, 'id': 1}
        res_term = read_traverse_api(
            _Executor(pins, lookup_rows=[start_row], traverse_rows=two_hop_rows),
            backend, pins, _vector(), _policy(hidden_identities=[hidden_c1]),
            publication_id='native-graph-1', object_table=OBJECT_TABLE, edge_table=EDGE_TABLE,
            source=SOURCE, start_type_id=1, start_id=1, steps=steps, mode='nodes',
            context=_ctx(), supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual(_plain(res_term.rows), [
            {'source_system': SOURCE, 'entity_kind': 'object', 'type_id': 3, 'id': 2},
        ])

        hidden_e1 = {'source_system': SOURCE, 'entity_kind': 'edge', 'type_id': 11, 'id': 1}
        res_edge = read_traverse_api(
            _Executor(pins, lookup_rows=[start_row], traverse_rows=two_hop_rows),
            backend, pins, _vector(), _policy(hidden_identities=[hidden_e1]),
            publication_id='native-graph-1', object_table=OBJECT_TABLE, edge_table=EDGE_TABLE,
            source=SOURCE, start_type_id=1, start_id=1, steps=steps, mode='paths',
            context=_ctx(), supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual([[(e['type_id'], e['id']) for e in p['edges']] for p in res_edge.rows],
                         [[(11, 2), (12, 4)]])

    def test_cursor_bound_to_effective_policy_not_caller_string_and_always_signed(self):
        pins = _Pins()
        backend = _Backend()
        rows = [
            {'source_system': SOURCE, 'type_id': '1', 'id': '1', 'entity_version': '1',
             'props_json': '{"23":"alpha"}', 'retained_json': '{}'},
            {'source_system': SOURCE, 'type_id': '1', 'id': '3', 'entity_version': '1',
             'props_json': '{"23":"alpha"}', 'retained_json': '{}'},
        ]
        executor = _Executor(pins, list_rows=rows)
        pol_v1 = _policy(
            policy_revision='old-policy',
            continuation_supported=True,
            cursor_secret=TEST_CURSOR_SECRET,
        )
        page1 = read_list(
            executor, backend, pins, _vector(), pol_v1,
            publication_id='native-graph-1', object_table=OBJECT_TABLE,
            source=SOURCE, type_id=1, equals={}, limit=1, work_limit=1000,
            context=_ctx(principal='reader', policy_revision='old-policy'),
            supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertIsNotNone(page1.cursor)

        # Changing the actual policy rules (even with the SAME caller context string
        # and even with the SAME policy_revision label!) invalidates the cursor.
        pol_changed_rules = _policy(
            policy_revision='old-policy',
            hidden_properties=['24'],
            continuation_supported=True,
            cursor_secret=TEST_CURSOR_SECRET,
        )
        res_rules = read_list(
            executor, backend, pins, _vector(), pol_changed_rules,
            publication_id='native-graph-1', object_table=OBJECT_TABLE,
            source=SOURCE, type_id=1, equals={}, limit=100, work_limit=1000,
            cursor=page1.cursor,
            context=_ctx(principal='reader', policy_revision='old-policy'),
            supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual((res_rules.status, res_rules.code, res_rules.complete, res_rules.rows),
                         ('recovery_required', 'CURSOR_INVALID', False, ()))

        # Changing policy_revision on the policy port invalidates the cursor.
        pol_v2 = _policy(
            policy_revision='policy1',
            continuation_supported=True,
            cursor_secret=TEST_CURSOR_SECRET,
        )
        res_rev = read_list(
            executor, backend, pins, _vector(), pol_v2,
            publication_id='native-graph-1', object_table=OBJECT_TABLE,
            source=SOURCE, type_id=1, equals={}, limit=100, work_limit=1000,
            cursor=page1.cursor,
            context=_ctx(principal='reader', policy_revision='policy1'),
            supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        self.assertEqual((res_rev.status, res_rev.code), ('recovery_required', 'CURSOR_INVALID'))

        # Changed principal, changed publication, changed filter, tampered MAC, and
        # unsigned literal tokens all yield CURSOR_INVALID.
        tampered = page1.cursor[:-1] + ('0' if page1.cursor[-1] != '0' else '1')
        for label, cur, target_pub, target_eq, target_ctx in (
            ('principal', page1.cursor, 'native-graph-1', {}, _ctx('other-reader', 'old-policy')),
            ('publication', page1.cursor, 'native-graph-2', {}, _ctx('reader', 'old-policy')),
            ('equals', page1.cursor, 'native-graph-1', {'23': 'alpha'}, _ctx('reader', 'old-policy')),
            ('tampered-mac', tampered, 'native-graph-1', {}, _ctx('reader', 'old-policy')),
            ('unsigned-token', 'fixture-cursor', 'native-graph-1', {}, _ctx('reader', 'old-policy')),
        ):
            res = read_list(
                executor, backend, pins, _vector(pub_id=target_pub), pol_v1,
                publication_id=target_pub, object_table=OBJECT_TABLE,
                source=SOURCE, type_id=1, equals=target_eq, limit=100, work_limit=1000,
                cursor=cur, context=target_ctx,
                supported_profiles=['ashlar-delta/0.3'],
                supported_revisions={SOURCE: ['fixture-schema-1']},
            )
            self.assertEqual((res.status, res.code), ('recovery_required', 'CURSOR_INVALID'), label)

    def test_cursor_reveals_nothing_derived_from_hidden_rules(self):
        pins = _Pins()
        backend = _Backend()
        rows = [
            {'source_system': SOURCE, 'type_id': '1', 'id': '1', 'entity_version': '1',
             'props_json': '{"23":"alpha"}', 'retained_json': '{}'},
            {'source_system': SOURCE, 'type_id': '1', 'id': '3', 'entity_version': '1',
             'props_json': '{"23":"alpha"}', 'retained_json': '{}'},
        ]
        executor = _Executor(pins, list_rows=rows)
        hidden_id = {'source_system': SOURCE, 'entity_kind': 'object', 'type_id': 99, 'id': 777}
        pol_open = _policy(
            policy_revision='policy1',
            continuation_supported=True,
            cursor_secret=TEST_CURSOR_SECRET,
        )
        pol_secret_rules = _policy(
            policy_revision='policy1',
            hidden_identities=[hidden_id],
            hidden_properties=['secret_prop'],
            continuation_supported=True,
            cursor_secret=TEST_CURSOR_SECRET,
        )
        ctx = _ctx('reader', 'policy1')
        c_open = read_list(
            executor, backend, pins, _vector(), pol_open,
            publication_id='native-graph-1', object_table=OBJECT_TABLE,
            source=SOURCE, type_id=1, equals={}, limit=1, work_limit=1000,
            context=ctx, supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        ).cursor
        c_secret = read_list(
            executor, backend, pins, _vector(), pol_secret_rules,
            publication_id='native-graph-1', object_table=OBJECT_TABLE,
            source=SOURCE, type_id=1, equals={}, limit=1, work_limit=1000,
            context=ctx, supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        ).cursor

        body_open, mac_open = c_open.rsplit('.', 1)
        body_secret, mac_secret = c_secret.rsplit('.', 1)
        # Base64 body holds only the resume offset and version — identical regardless of hidden rules.
        self.assertEqual(body_open, body_secret)
        self.assertNotEqual(mac_open, mac_secret)
        decoded_body = json.loads(base64.urlsafe_b64decode(body_secret.encode('ascii')).decode('utf-8'))
        self.assertEqual(decoded_body, {'version': 'ashlar-read-cursor/0.1', 'after_id': 1})

        # Unkeyed SHA-256 of hidden rules never appears in cursor or effective_policy_revision.
        bare_hash = hashlib.sha256(
            json.dumps(
                {
                    'policy_revision': 'policy1',
                    'operation_allowed': True,
                    'hidden_identities': [[SOURCE, 'object', 99, 777]],
                    'hidden_properties': ['secret_prop'],
                    'earliest_after': [],
                },
                sort_keys=True,
                separators=(',', ':'),
                ensure_ascii=False,
            ).encode('utf-8')
        ).hexdigest()
        self.assertNotIn(bare_hash, c_secret)
        self.assertNotIn(bare_hash, pol_secret_rules.effective_policy_revision(ctx))
        self.assertNotIn('secret_prop', c_secret)
        self.assertNotIn('777', c_secret)


if __name__ == '__main__':
    unittest.main()
