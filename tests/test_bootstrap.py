# SPDX-License-Identifier: MIT OR Apache-2.0
"""Fast non-Spark unit tests for ashlar.bootstrap and ashlar_host.graph_sql.bootstrap_sql_plan."""
import hashlib
import unittest

from ashlar.apply import Change, EntityKey, EntityState, empty_state, plan_apply
from ashlar.bootstrap import BootstrapError, plan_bootstrap
from ashlar_host.graph_sql import bootstrap_sql_plan

CLOCK = '2026-10-08T17:00:00+00:00'
TABLES = {
    'object_current': 'cat.sch.object_current',
    'edge_current': 'cat.sch.edge_current',
    'tombstone': 'cat.sch.tombstone',
    'whole_source_history': 'cat.sch.whole_source_history',
}


def _admit(change):
    if change.feed != 'native-feed' or change.state.key.source != 'whole-fixture':
        raise PermissionError('Source authority mismatch')
    if change.state.schema_revision != 'fixture-schema-1':
        raise PermissionError('Unsupported fixture revision')


def _digest(label):
    return hashlib.sha256(label.encode('utf-8')).hexdigest()


def _history_state():
    """Build the native-history-3 ApplyState: create v1, replace v2, delete v3."""
    key = EntityKey('whole-fixture', 'object', 1, 1)
    c1 = Change('native-feed', 'epoch-1', 'hist-1-1', _digest('1'), 'create',
                EntityState(key, 1, 'fixture-schema-1', '{"23":"old"}', '{}', None))
    c2 = Change('native-feed', 'epoch-1', 'hist-1-2', _digest('2'), 'replace',
                EntityState(key, 2, 'fixture-schema-1', '{"23":"new"}', '{}', None))
    c3 = Change('native-feed', 'epoch-1', 'hist-1-3', _digest('3'), 'delete',
                EntityState(key, 3, 'fixture-schema-1', '{"23":"new"}', '{}', None))
    state = empty_state()
    for ch in (c1, c2, c3):
        state = plan_apply(state, [ch], schema_policy=_admit)
    return state


class BootstrapPlanTest(unittest.TestCase):
    def test_bootstrap_older_than_published_progress_refused(self):
        prior = _history_state()
        snapshot = {
            'source_progress': {'native-feed': {'epoch': 'epoch-1', 'position': '2'}},
            'object_current': [],
            'edge_current': [],
            'tombstone': [],
        }
        with self.assertRaises(BootstrapError) as ctx:
            plan_bootstrap(
                prior,
                snapshot,
                prior_progress={'native-feed': {'epoch': 'epoch-1', 'position': '3'}},
                prior_retention={'native-feed': {'epoch': 'epoch-1', 'earliest_after': '0'}},
                schema_policy=_admit,
            )
        self.assertEqual(ctx.exception.code, 'RECOVERY_REQUIRED')

    def test_same_position_reload_preserves_earliest_after_floor(self):
        prior = _history_state()
        same_pos_snapshot = {
            'source_progress': {'native-feed': {'epoch': 'epoch-1', 'position': '3'}},
            'object_current': [],
            'edge_current': [],
            'tombstone': [],
        }
        same_res = plan_bootstrap(
            prior,
            same_pos_snapshot,
            prior_progress={'native-feed': {'epoch': 'epoch-1', 'position': '3'}},
            prior_retention={'native-feed': {'epoch': 'epoch-1', 'earliest_after': '0'}},
            schema_policy=_admit,
        )
        self.assertEqual(dict(same_res.feed_retention['native-feed']), {'epoch': 'epoch-1', 'earliest_after': '0'})

        # Forward-jumping reload skips intermediate events, so it advances earliest_after.
        forward_snapshot = dict(
            same_pos_snapshot,
            source_progress={'native-feed': {'epoch': 'epoch-1', 'position': '5'}},
        )
        fwd_res = plan_bootstrap(
            prior,
            forward_snapshot,
            prior_progress={'native-feed': {'epoch': 'epoch-1', 'position': '3'}},
            prior_retention={'native-feed': {'epoch': 'epoch-1', 'earliest_after': '0'}},
            schema_policy=_admit,
        )
        self.assertEqual(dict(fwd_res.feed_retention['native-feed']), {'epoch': 'epoch-1', 'earliest_after': '5'})

    def test_bootstrap_tombstone_upgrade_uses_single_atomic_merge_without_delete(self):
        prior = _history_state()
        snapshot = {
            'source_progress': {'native-feed': {'epoch': 'epoch-2', 'position': '1'}},
            'object_current': [],
            'edge_current': [],
            'tombstone': [{
                'source_system': 'whole-fixture',
                'entity_kind': 'object',
                'type_id': 1,
                'id': 1,
                'entity_version': 4,
                'source_feed': 'native-feed',
                'source_epoch': 'epoch-2',
                'source_delivery_id': 'ep2-1-4',
            }],
        }
        result, steps = bootstrap_sql_plan(
            prior,
            snapshot,
            TABLES,
            prior_progress={'native-feed': {'epoch': 'epoch-1', 'position': '3'}},
            prior_retention={'native-feed': {'epoch': 'epoch-1', 'earliest_after': '1'}},
            materialized_at=CLOCK,
            schema_policy=_admit,
            declared_new_epochs={'native-feed': ('epoch-1', 'epoch-2')},
        )
        self.assertEqual(result.state.tombstones[EntityKey('whole-fixture', 'object', 1, 1)].state.version, 4)
        tomb_steps = [s for s in steps if 'tombstone' in s['statement']]
        self.assertEqual(len(tomb_steps), 1)
        stmt = tomb_steps[0]['statement']
        self.assertIn('MERGE INTO', stmt)
        self.assertIn('WHEN MATCHED AND s.entity_version>t.entity_version THEN UPDATE SET', stmt)
        self.assertIn('WHEN NOT MATCHED THEN INSERT', stmt)
        self.assertNotIn('DELETE', stmt)

    def test_bootstrap_older_than_earliest_after_refused(self):
        prior = empty_state()
        snapshot = {
            'source_progress': {'native-feed': {'epoch': 'epoch-1', 'position': '1'}},
            'object_current': [],
            'edge_current': [],
            'tombstone': [],
        }
        with self.assertRaises(BootstrapError) as ctx:
            plan_bootstrap(
                prior,
                snapshot,
                prior_progress={'native-feed': {'epoch': 'epoch-1', 'position': '1'}},
                prior_retention={'native-feed': {'epoch': 'epoch-1', 'earliest_after': '2'}},
                schema_policy=_admit,
            )
        self.assertEqual(ctx.exception.code, 'RECOVERY_REQUIRED')
        self.assertIn('lower bound', str(ctx.exception))

    def test_epoch_mismatch_refused_without_declared_new_epoch(self):
        prior = _history_state()
        snapshot = {
            'source_progress': {'native-feed': {'epoch': 'epoch-2', 'position': '1'}},
            'object_current': [{
                'source_system': 'whole-fixture',
                'type_id': 1,
                'id': 2,
                'entity_version': 1,
                'schema_revision': 'fixture-schema-1',
                'props_json': '{"23":"fresh"}',
                'retained_json': '{}',
                'logical_key_json': '[]',
                'source_feed': 'native-feed',
                'source_epoch': 'epoch-2',
                'source_delivery_id': 'ep2-2-1',
            }],
            'edge_current': [],
            'tombstone': [],
        }
        with self.assertRaises(BootstrapError) as ctx:
            plan_bootstrap(
                prior,
                snapshot,
                prior_progress={'native-feed': {'epoch': 'epoch-1', 'position': '3'}},
                prior_retention={'native-feed': {'epoch': 'epoch-1', 'earliest_after': '1'}},
                schema_policy=_admit,
            )
        self.assertEqual(ctx.exception.code, 'RECOVERY_REQUIRED')

    def test_declared_new_epoch_succeeds_for_new_ids_and_keeps_tombstones_forever(self):
        prior = _history_state()
        snapshot = {
            'source_progress': {'native-feed': {'epoch': 'epoch-2', 'position': '1'}},
            'object_current': [{
                'source_system': 'whole-fixture',
                'type_id': 1,
                'id': 2,
                'entity_version': 1,
                'schema_revision': 'fixture-schema-1',
                'props_json': '{"23":"fresh"}',
                'retained_json': '{}',
                'logical_key_json': '[]',
                'source_feed': 'native-feed',
                'source_epoch': 'epoch-2',
                'source_delivery_id': 'ep2-2-1',
            }],
            'edge_current': [],
            'tombstone': [],
        }
        result, steps = bootstrap_sql_plan(
            prior,
            snapshot,
            TABLES,
            prior_progress={'native-feed': {'epoch': 'epoch-1', 'position': '3'}},
            prior_retention={'native-feed': {'epoch': 'epoch-1', 'earliest_after': '2'}},
            materialized_at=CLOCK,
            schema_policy=_admit,
            declared_new_epochs={'native-feed': ('epoch-1', 'epoch-2')},
        )
        # Deleted (1, 1) tombstone stays kept without expiry.
        deleted_key = EntityKey('whole-fixture', 'object', 1, 1)
        new_key = EntityKey('whole-fixture', 'object', 1, 2)
        self.assertIn(deleted_key, result.state.tombstones)
        self.assertEqual(result.state.tombstones[deleted_key].state.version, 3)
        self.assertIn(new_key, result.state.current)
        self.assertEqual(dict(result.source_progress['native-feed']), {'epoch': 'epoch-2', 'position': '1'})
        self.assertEqual(dict(result.feed_retention['native-feed']), {'epoch': 'epoch-2', 'earliest_after': '1'})
        self.assertTrue(steps)
        # Never deletes tombstones or touches whole_source_history.
        self.assertFalse(any('tombstone' in s['statement'] for s in steps))
        self.assertFalse(any('whole_source_history' in s['statement'] for s in steps))

    def test_declared_new_epoch_still_forbids_resurrecting_deleted_id(self):
        prior = _history_state()
        snapshot = {
            'source_progress': {'native-feed': {'epoch': 'epoch-2', 'position': '1'}},
            'object_current': [{
                'source_system': 'whole-fixture',
                'type_id': 1,
                'id': 1,
                'entity_version': 4,
                'schema_revision': 'fixture-schema-1',
                'props_json': '{"23":"resurrected"}',
                'retained_json': '{}',
                'logical_key_json': '[]',
                'source_feed': 'native-feed',
                'source_epoch': 'epoch-2',
                'source_delivery_id': 'ep2-1-4',
            }],
            'edge_current': [],
            'tombstone': [],
        }
        with self.assertRaises(BootstrapError) as ctx:
            plan_bootstrap(
                prior,
                snapshot,
                prior_progress={'native-feed': {'epoch': 'epoch-1', 'position': '3'}},
                prior_retention={'native-feed': {'epoch': 'epoch-1', 'earliest_after': '2'}},
                schema_policy=_admit,
                declared_new_epochs={'native-feed': ('epoch-1', 'epoch-2')},
            )
        self.assertEqual(ctx.exception.code, 'RECOVERY_REQUIRED')
        self.assertIn('resurrect tombstoned', str(ctx.exception))

    def test_dangling_endpoint_in_bootstrap_refused(self):
        snapshot = {
            'source_progress': {'native-feed': {'epoch': 'epoch-1', 'position': '1'}},
            'object_current': [],
            'edge_current': [{
                'source_system': 'whole-fixture',
                'rel_type_id': 11,
                'id': 1,
                'source_type': 1,
                'source_id': 1,
                'target_type': 2,
                'target_id': 1,
                'entity_version': 1,
                'schema_revision': 'fixture-schema-1',
                'props_json': '{}',
                'retained_json': '{}',
                'source_feed': 'native-feed',
                'source_epoch': 'epoch-1',
                'source_delivery_id': 'edge-1-1',
            }],
            'tombstone': [],
        }
        with self.assertRaises(BootstrapError) as ctx:
            plan_bootstrap(empty_state(), snapshot, prior_progress={}, schema_policy=_admit)
        self.assertEqual(ctx.exception.code, 'ENDPOINT_INVALID')


if __name__ == '__main__':
    unittest.main()
