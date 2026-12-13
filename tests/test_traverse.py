# SPDX-License-Identifier: MIT OR Apache-2.0
"""Fast non-Spark unit tests for ashlar.traverse.read_traverse."""
from contextlib import contextmanager
import hashlib
import json
import unittest

from ashlar.native import SQLResult
from ashlar.pins import PinVector
from ashlar.publication import Descriptor, ResolutionError, Snapshot
from ashlar.traverse import TraverseStep, read_traverse

OBJECT_TABLE = 'cat.sch.object_current'
EDGE_TABLE = 'cat.sch.edge_current'
OBJ_UUID = 'uuid-object'
EDGE_UUID = 'uuid-edge'
SOURCE = 'whole-fixture'


def _sha_hash(source, type_id, entity_id):
    identity = {'source_system': source, 'type_id': type_id, 'id': entity_id}
    return hashlib.sha256(
        json.dumps(identity, ensure_ascii=False, separators=(',', ':')).encode()
    ).hexdigest()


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
    def __init__(self, *, profile='ashlar-delta/0.3', obj_version=2, edge_version=3):
        self.profile = profile
        self.versions = {OBJECT_TABLE: obj_version, EDGE_TABLE: edge_version}
        self.uuids = {OBJECT_TABLE: OBJ_UUID, EDGE_TABLE: EDGE_UUID}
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
            'source_progress_json': json.dumps({'native-feed': {'epoch': 'epoch-1', 'position': '2'}}),
            'validation_report_json': json.dumps({'complete': True}),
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
    def __init__(self):
        self.deny_bind = False
        self.deny_row_on = None
        self.authorized_rows = []

    def bind_descriptor(self, descriptor, vector, context):
        if self.deny_bind:
            raise PermissionError('Wrong original custody')

    def authorize_row(self, descriptor, table, row, context):
        self.authorized_rows.append((table, dict(row) if row is not None else None))
        if self.deny_row_on == table:
            raise PermissionError('Denied row')


class _Executor:
    def __init__(self, pins, *, start_rows, traverse_rows):
        self.pins = pins
        self.start_rows = list(start_rows)
        self.traverse_rows = list(traverse_rows)
        self.uuids = {OBJECT_TABLE: OBJ_UUID, EDGE_TABLE: EDGE_UUID}
        self.calls = []

    def query(self, sql, params):
        assert self.pins.active
        self.calls.append((sql, dict(params)))
        if sql.startswith('DESCRIBE DETAIL '):
            for table, uuid in self.uuids.items():
                quoted = '.'.join('`' + p + '`' for p in table.split('.'))
                if quoted in sql:
                    return SQLResult([{'id': uuid}])
            return SQLResult([])
        if 'FROM `cat`.`sch`.`object_current` VERSION AS OF ' in sql and 'LEFT JOIN' not in sql:
            return SQLResult(self.start_rows)
        return SQLResult(self.traverse_rows)


def _start_row(type_id=1, entity_id=1, *, source=SOURCE, profile='ashlar-delta/0.3'):
    row = {
        'source_system': source,
        'type_id': str(type_id),
        'id': str(entity_id),
    }
    if profile == 'ashlar-delta/0.3':
        row['lookup_hash'] = _sha_hash(source, type_id, entity_id)
    else:
        row['lookup_hash'] = '-9223372036854775808'
        row['requested_lookup_hash'] = '-9223372036854775808'
    return row


class TraverseTests(unittest.TestCase):
    def _setup(self, *, start_rows=None, traverse_rows=(), profile='ashlar-delta/0.3'):
        pins = _Pins()
        backend = _Backend(profile=profile)
        policy = _Policy()
        executor = _Executor(
            pins,
            start_rows=[_start_row(profile=profile)] if start_rows is None else start_rows,
            traverse_rows=traverse_rows,
        )
        vector = PinVector(
            'auth', 'manifest', 'native-graph-1', 'a' * 64,
            {OBJECT_TABLE: (OBJ_UUID, 2), EDGE_TABLE: (EDGE_UUID, 3)},
        )
        return pins, executor, backend, policy, vector

    def _run(self, pins, executor, backend, policy, vector, **overrides):
        kwargs = dict(
            publication_id='native-graph-1',
            object_table=OBJECT_TABLE,
            edge_table=EDGE_TABLE,
            source=SOURCE,
            start_type_id=1,
            start_id=1,
            steps=[{'rel_type_id': 11, 'direction': 'out'}],
            mode='nodes',
            limit=100,
            work_limit=1000,
            context='authorized',
            supported_profiles=[backend.profile],
            supported_revisions={SOURCE: ['fixture-schema-1']},
        )
        kwargs.update(overrides)
        return read_traverse(executor, backend, pins, vector, policy, **kwargs)

    def test_two_hop_nodes_and_paths_preserve_parallel_edges_and_ordering(self):
        # Supply rows out of order to verify deterministic Python-side sorting too.
        rows = [
            {
                'e1_source_system': SOURCE, 'e1_rel_type_id': '11', 'e1_id': '2',
                'e1_dst_type': '2', 'e1_dst_id': '1', 'n1_type_id': '2', 'n1_id': '1',
                'e2_source_system': SOURCE, 'e2_rel_type_id': '12', 'e2_id': '4',
                'e2_dst_type': '3', 'e2_dst_id': '2', 'n2_type_id': '3', 'n2_id': '2',
            },
            {
                'e1_source_system': SOURCE, 'e1_rel_type_id': '11', 'e1_id': '1',
                'e1_dst_type': '2', 'e1_dst_id': '1', 'n1_type_id': '2', 'n1_id': '1',
                'e2_source_system': SOURCE, 'e2_rel_type_id': '12', 'e2_id': '3',
                'e2_dst_type': '3', 'e2_dst_id': '1', 'n2_type_id': '3', 'n2_id': '1',
            },
            {
                'e1_source_system': SOURCE, 'e1_rel_type_id': '11', 'e1_id': '2',
                'e1_dst_type': '2', 'e1_dst_id': '1', 'n1_type_id': '2', 'n1_id': '1',
                'e2_source_system': SOURCE, 'e2_rel_type_id': '12', 'e2_id': '3',
                'e2_dst_type': '3', 'e2_dst_id': '1', 'n2_type_id': '3', 'n2_id': '1',
            },
            {
                'e1_source_system': SOURCE, 'e1_rel_type_id': '11', 'e1_id': '1',
                'e1_dst_type': '2', 'e1_dst_id': '1', 'n1_type_id': '2', 'n1_id': '1',
                'e2_source_system': SOURCE, 'e2_rel_type_id': '12', 'e2_id': '4',
                'e2_dst_type': '3', 'e2_dst_id': '2', 'n2_type_id': '3', 'n2_id': '2',
            },
        ]
        steps = [TraverseStep(11, 'out'), TraverseStep(12, 'out')]

        pins, executor, backend, policy, vector = self._setup(traverse_rows=rows)
        nodes_res = self._run(pins, executor, backend, policy, vector, steps=steps, mode='nodes')
        self.assertEqual(nodes_res.status, 'ok')
        self.assertIsNone(nodes_res.code)
        self.assertTrue(nodes_res.complete)
        self.assertEqual(nodes_res.publication_id, 'native-graph-1')
        self.assertEqual([dict(r) for r in nodes_res.rows], [
            {'source_system': SOURCE, 'entity_kind': 'object', 'type_id': 3, 'id': 1},
            {'source_system': SOURCE, 'entity_kind': 'object', 'type_id': 3, 'id': 2},
        ])
        self.assertFalse(pins.active)
        with self.assertRaises(TypeError):
            nodes_res.rows[0]['id'] = 99

        pins, executor, backend, policy, vector = self._setup(traverse_rows=rows)
        paths_res = self._run(pins, executor, backend, policy, vector, steps=steps, mode='paths')
        self.assertEqual(paths_res.status, 'ok')
        self.assertTrue(paths_res.complete)
        edge_pairs = [
            [(e['type_id'], e['id']) for e in path['edges']]
            for path in paths_res.rows
        ]
        self.assertEqual(edge_pairs, [
            [(11, 1), (12, 3)],
            [(11, 1), (12, 4)],
            [(11, 2), (12, 3)],
            [(11, 2), (12, 4)],
        ])
        # Verify pinned versions and bound parameters on traversal SQL.
        trav_sql, trav_params = executor.calls[3]
        self.assertIn('VERSION AS OF 3 e1', trav_sql)
        self.assertIn('VERSION AS OF 2 n1', trav_sql)
        self.assertIn('VERSION AS OF 3 e2', trav_sql)
        self.assertIn('VERSION AS OF 2 n2', trav_sql)
        self.assertIn('LIMIT 1001', trav_sql)
        self.assertEqual(trav_params, {
            'source': SOURCE, 'rel1': '11', 'rel2': '12', 'start_type': '1', 'start_id': '1',
        })

    def test_incoming_direction_swaps_endpoint_columns(self):
        row = {
            'e1_source_system': SOURCE, 'e1_rel_type_id': '12', 'e1_id': '3',
            'e1_dst_type': '2', 'e1_dst_id': '1', 'n1_type_id': '2', 'n1_id': '1',
        }
        pins, executor, backend, policy, vector = self._setup(
            start_rows=[_start_row(3, 1)], traverse_rows=[row]
        )
        res = self._run(
            pins, executor, backend, policy, vector,
            start_type_id=3, start_id=1,
            steps=[{'rel_type_id': 12, 'direction': 'in'}],
            mode='nodes',
        )
        self.assertEqual([dict(r) for r in res.rows], [
            {'source_system': SOURCE, 'entity_kind': 'object', 'type_id': 2, 'id': 1},
        ])
        trav_sql, _ = executor.calls[3]
        self.assertIn('e1.target_type=cast(:start_type AS BIGINT)', trav_sql)
        self.assertIn('e1.target_id=cast(:start_id AS BIGINT)', trav_sql)
        self.assertIn('n1.type_id=e1.source_type AND n1.id=e1.source_id', trav_sql)

    def test_absent_start_returns_empty_ok_without_running_edge_query(self):
        pins, executor, backend, policy, vector = self._setup(start_rows=[])
        res = self._run(pins, executor, backend, policy, vector)
        self.assertEqual(res.status, 'ok')
        self.assertIsNone(res.code)
        self.assertEqual(res.rows, ())
        self.assertTrue(res.complete)
        # Only DESCRIBE (2 opening + 2 closing) + 1 start lookup = 5 calls; no edge join.
        self.assertEqual(len(executor.calls), 5)
        self.assertEqual(policy.authorized_rows, [(OBJECT_TABLE, None)])

    def test_authorize_row_uses_uniform_identity_shape_for_start_edges_and_nodes(self):
        row = {
            'e1_source_system': SOURCE, 'e1_rel_type_id': '11', 'e1_id': '1',
            'e1_dst_type': '2', 'e1_dst_id': '1', 'n1_type_id': '2', 'n1_id': '1',
        }
        pins, executor, backend, policy, vector = self._setup(traverse_rows=[row])
        res = self._run(pins, executor, backend, policy, vector)
        self.assertEqual(res.status, 'ok')
        self.assertEqual(policy.authorized_rows, [
            (OBJECT_TABLE, {'source_system': SOURCE, 'entity_kind': 'object', 'type_id': 1, 'id': 1}),
            (EDGE_TABLE, {'source_system': SOURCE, 'entity_kind': 'edge', 'type_id': 11, 'id': 1}),
            (OBJECT_TABLE, {'source_system': SOURCE, 'entity_kind': 'object', 'type_id': 2, 'id': 1}),
        ])

    def test_cycle_in_paths_mode_returns_fixed_depth_edge_sequences(self):
        cycle_rows = [
            {
                'e1_source_system': SOURCE, 'e1_rel_type_id': '11', 'e1_id': '2',
                'e1_dst_type': '2', 'e1_dst_id': '1', 'n1_type_id': '2', 'n1_id': '1',
                'e2_source_system': SOURCE, 'e2_rel_type_id': '13', 'e2_id': '5',
                'e2_dst_type': '1', 'e2_dst_id': '1', 'n2_type_id': '1', 'n2_id': '1',
            },
            {
                'e1_source_system': SOURCE, 'e1_rel_type_id': '11', 'e1_id': '1',
                'e1_dst_type': '2', 'e1_dst_id': '1', 'n1_type_id': '2', 'n1_id': '1',
                'e2_source_system': SOURCE, 'e2_rel_type_id': '13', 'e2_id': '5',
                'e2_dst_type': '1', 'e2_dst_id': '1', 'n2_type_id': '1', 'n2_id': '1',
            },
        ]
        pins, executor, backend, policy, vector = self._setup(traverse_rows=cycle_rows)
        res = self._run(
            pins, executor, backend, policy, vector,
            steps=[TraverseStep(11, 'out'), TraverseStep(13, 'out')],
            mode='paths',
        )
        self.assertEqual(res.status, 'ok')
        self.assertTrue(res.complete)
        a1 = {'source_system': SOURCE, 'entity_kind': 'object', 'type_id': 1, 'id': 1}
        b1 = {'source_system': SOURCE, 'entity_kind': 'object', 'type_id': 2, 'id': 1}
        self.assertEqual(
            [
                {'nodes': [dict(n) for n in p['nodes']], 'edges': [dict(e) for e in p['edges']]}
                for p in res.rows
            ],
            [
                {
                    'nodes': [a1, b1, a1],
                    'edges': [
                        {'source_system': SOURCE, 'entity_kind': 'edge', 'type_id': 11, 'id': 1},
                        {'source_system': SOURCE, 'entity_kind': 'edge', 'type_id': 13, 'id': 5},
                    ],
                },
                {
                    'nodes': [a1, b1, a1],
                    'edges': [
                        {'source_system': SOURCE, 'entity_kind': 'edge', 'type_id': 11, 'id': 2},
                        {'source_system': SOURCE, 'entity_kind': 'edge', 'type_id': 13, 'id': 5},
                    ],
                },
            ],
        )

    def test_xxhash64_profile_validates_signed64_start_hash(self):
        pins, executor, backend, policy, vector = self._setup(profile='ashlar-delta/0.4-xxhash64')
        res = self._run(pins, executor, backend, policy, vector)
        self.assertEqual(res.status, 'ok')
        start_sql, _ = executor.calls[2]
        self.assertIn('xxhash64(CAST(:source AS STRING),CAST(:type AS BIGINT),CAST(:id AS BIGINT))', start_sql)

        # Mismatched native xxhash64 refuses.
        pins, executor, backend, policy, vector = self._setup(
            start_rows=[dict(_start_row(profile='ashlar-delta/0.4-xxhash64'), lookup_hash='-1')],
            profile='ashlar-delta/0.4-xxhash64',
        )
        with self.assertRaises(ResolutionError):
            self._run(pins, executor, backend, policy, vector)
        self.assertFalse(pins.active)

    def test_result_limit_and_work_limit_return_incomplete(self):
        rows = [
            {
                'e1_source_system': SOURCE, 'e1_rel_type_id': '11', 'e1_id': '1',
                'e1_dst_type': '2', 'e1_dst_id': '1', 'n1_type_id': '2', 'n1_id': '1',
            },
            {
                'e1_source_system': SOURCE, 'e1_rel_type_id': '11', 'e1_id': '2',
                'e1_dst_type': '2', 'e1_dst_id': '2', 'n1_type_id': '2', 'n1_id': '2',
            },
        ]
        pins, executor, backend, policy, vector = self._setup(traverse_rows=rows)
        capped = self._run(pins, executor, backend, policy, vector, limit=1, work_limit=10)
        self.assertEqual(capped.status, 'incomplete')
        self.assertEqual(capped.code, 'RESULT_LIMIT')
        self.assertFalse(capped.complete)
        self.assertEqual(len(capped.rows), 1)
        self.assertEqual(dict(capped.rows[0])['id'], 1)

        pins, executor, backend, policy, vector = self._setup(traverse_rows=rows)
        work_capped = self._run(pins, executor, backend, policy, vector, limit=10, work_limit=1)
        self.assertEqual(work_capped.status, 'incomplete')
        self.assertEqual(work_capped.code, 'WORK_LIMIT')
        self.assertFalse(work_capped.complete)
        self.assertEqual(work_capped.rows, ())

    def test_dangling_endpoint_and_duplicate_identity_refuse(self):
        dangling = [{
            'e1_source_system': SOURCE, 'e1_rel_type_id': '11', 'e1_id': '1',
            'e1_dst_type': '2', 'e1_dst_id': '99', 'n1_type_id': None, 'n1_id': None,
        }]
        pins, executor, backend, policy, vector = self._setup(traverse_rows=dangling)
        with self.assertRaises(ResolutionError):
            self._run(pins, executor, backend, policy, vector)
        self.assertFalse(pins.active)

        dup_edge = {
            'e1_source_system': SOURCE, 'e1_rel_type_id': '11', 'e1_id': '1',
            'e1_dst_type': '2', 'e1_dst_id': '1', 'n1_type_id': '2', 'n1_id': '1',
        }
        pins, executor, backend, policy, vector = self._setup(traverse_rows=[dup_edge, dup_edge])
        with self.assertRaises(ResolutionError):
            self._run(pins, executor, backend, policy, vector)
        self.assertFalse(pins.active)

        # Duplicate start object row also refuses.
        pins, executor, backend, policy, vector = self._setup(
            start_rows=[_start_row(), _start_row()]
        )
        with self.assertRaises(ResolutionError):
            self._run(pins, executor, backend, policy, vector)
        self.assertFalse(pins.active)

    def test_invalid_inputs_refuse_before_pins_or_sql(self):
        bad_cases = [
            {'source': ''},
            {'source': 'bad\x00source'},
            {'start_type_id': True},
            {'start_id': 2**63},
            {'steps': []},
            {'steps': [{'rel_type_id': 1, 'direction': 'out'}] * 3},
            {'steps': [{'rel_type_id': 1, 'direction': 'both'}]},
            {'steps': [{'rel_type_id': '1', 'direction': 'out'}]},
            {'mode': 'edges'},
            {'limit': 0},
            {'limit': 101},
            {'limit': True},
            {'work_limit': 0},
            {'work_limit': 1_000_001},
            {'object_table': EDGE_TABLE},
            {'supported_profiles': ['future/1']},
        ]
        for overrides in bad_cases:
            pins, executor, backend, policy, vector = self._setup()
            with self.subTest(overrides=overrides), self.assertRaises(ResolutionError):
                self._run(pins, executor, backend, policy, vector, **overrides)
            self.assertEqual(executor.calls, [])
            self.assertFalse(pins.active)

    def test_custody_policy_uuid_expiry_and_pin_failures_return_nothing(self):
        for mode in ('bind', 'obj_row', 'edge_row', 'exit', 'uuid', 'version', 'expire', 'revoke'):
            row = {
                'e1_source_system': SOURCE, 'e1_rel_type_id': '11', 'e1_id': '1',
                'e1_dst_type': '2', 'e1_dst_id': '1', 'n1_type_id': '2', 'n1_id': '1',
            }
            pins, executor, backend, policy, vector = self._setup(traverse_rows=[row])
            if mode == 'bind':
                policy.deny_bind = True
            elif mode == 'obj_row':
                policy.deny_row_on = OBJECT_TABLE
            elif mode == 'edge_row':
                policy.deny_row_on = EDGE_TABLE
            elif mode == 'exit':
                pins.fail_exit = True
            elif mode == 'uuid':
                executor.uuids[EDGE_TABLE] = 'replaced-uuid'
            elif mode == 'version':
                vector = PinVector(
                    'auth', 'manifest', 'native-graph-1', 'a' * 64,
                    {OBJECT_TABLE: (OBJ_UUID, 99), EDGE_TABLE: (EDGE_UUID, 3)},
                )
            elif mode == 'expire':
                backend.fail_second_validate = True
            elif mode == 'revoke':
                backend.fail_second_auth = True
            with self.subTest(mode=mode), self.assertRaises((PermissionError, ResolutionError)):
                self._run(pins, executor, backend, policy, vector)
            self.assertFalse(pins.active)


if __name__ == '__main__':
    unittest.main()
