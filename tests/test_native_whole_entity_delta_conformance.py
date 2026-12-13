# SPDX-License-Identifier: MIT OR Apache-2.0
"""Real local Delta checks for the native whole-entity profile, not TP-001.

One session and installation exercise product planning, manifest commit/resolution
and singleton reads. The fixture policy owns only these temporary local files;
it grants no catalog, cloud, source ACK or concurrent-writer guarantees.
"""
import base64
from collections import Counter
from contextlib import contextmanager
import hashlib
import json
from pathlib import Path

import pytest

from ashlar.apply import ApplyError, empty_state
from ashlar.manifest import DeltaManifestStore, FIELDS, bind_manifest_pins, manifest_pin_vector
from ashlar.native import NativeBackend, SQLResult, quote_table_identifier
from ashlar.singleton import read_singleton
from ashlar.source import jsonl_batches, records_digest
from ashlar_host.graph_sql import graph_sql_plan
from ashlar_host.schema_rows import fixture_columns

pytestmark = pytest.mark.spark
ROOT = Path(__file__).resolve().parents[1]
CLOCK = '2026-10-08T17:00:00+00:00'


def bag(rows):
    return Counter(json.dumps(row, sort_keys=True, separators=(',', ':')) for row in rows)


def assert_bag(actual, expected):
    assert bag(actual) == bag(expected)


class SparkExecutor:
    def __init__(self, spark):
        self.spark = spark

    def query(self, sql, parameters):
        frame = self.spark.sql(sql, args=parameters)
        return SQLResult([row.asDict(recursive=True) for row in frame.collect()],
                         tuple((f.name, f.dataType.simpleString().upper()) for f in frame.schema))


class LocalFixtureCustody:
    """Admission of exact invented files in a single-process, owned installation."""
    def __init__(self, spark, root, tables, expected, batches):
        self.spark, self.root, self.tables = spark, root, tables
        self.expected, self.batches = expected, batches
        self.context = object()
        self.rows = {}
        self.active = None
        self.uuids = {t: spark.sql('DESCRIBE DETAIL ' + quote_table_identifier(t)).first().id
                      for t in tables.values()}

    def check_context(self, context):
        assert context is self.context

    def files(self):
        return {str(p.relative_to(self.root)): hashlib.sha256(p.read_bytes()).hexdigest()
                for p in self.root.rglob('*') if p.is_file()}

    def heads(self):
        return {t: self.spark.sql('DESCRIBE HISTORY ' + quote_table_identifier(t) + ' LIMIT 1').first().version
                for t in self.tables.values()}

    def check_snapshot(self, ordinal, versions):
        current, tombstones, history = [], [], []
        for role, table in self.tables.items():
            rows = self.spark.sql('SELECT * FROM ' + quote_table_identifier(table)
                                  + ' VERSION AS OF ' + str(versions[table])).collect()
            for row in rows:
                r = row.asDict()
                if role in ('object_current', 'edge_current'):
                    kind = 'object' if role == 'object_current' else 'edge'
                    typed = 'type_id' if kind == 'object' else 'rel_type_id'
                    endpoints = None if kind == 'object' else [r[k] for k in
                        ('source_type', 'source_id', 'target_type', 'target_id')]
                    current.append([kind, r[typed], r['id'], r['entity_version'],
                                    r['props_json'], r['retained_json'], endpoints])
                    assert r['source_system'] == 'whole-fixture'
                    assert r['schema_revision'] == 'fixture-schema-1'
                    assert r['source_feed'] == 'native-feed' and r['source_epoch'] == 'epoch-1'
                    identity = {'source_system': 'whole-fixture', typed: r[typed], 'id': r['id']}
                    assert r['lookup_hash'] == hashlib.sha256(json.dumps(identity, separators=(',', ':')).encode()).hexdigest()
                elif role == 'tombstone':
                    tombstones.append([r['entity_kind'], r['type_id'], r['id'], r['entity_version']])
                else:
                    history.append(r['delivery_id'])
                    original = next(event for b in self.batches[:ordinal + 1]
                                    for event in b.records if event.delivery_id == r['delivery_id'])
                    assert base64.b64decode(r['raw_base64']) == original.raw
                    assert r['digest'] == hashlib.sha256(original.raw).hexdigest()
                    assert r['feed'] == 'native-feed' and r['epoch'] == 'epoch-1'
                    event = json.loads(original.raw)
                    change = json.loads(r['change_json'])
                    assert change['operation'] == event['operation']
                    assert change['delivery_id'] == event['delivery_id']
                    assert change['raw_digest'] == original.sha256
                    assert change['feed'] == 'native-feed' and change['epoch'] == 'epoch-1'
                    assert change['state'] == {
                        'key': {'source': 'whole-fixture', 'kind': event['entity_kind'],
                                'type_id': int(event['type_id']), 'id': int(event['id'])},
                        'version': int(event['entity_version']), 'schema_revision': 'fixture-schema-1',
                        'props_json': event['props_json'], 'retained_json': event['retained_json'],
                        'endpoints': None if event['entity_kind'] == 'object' else [
                            {'source': 'whole-fixture', 'kind': 'object',
                             'type_id': int(e['type_id']), 'id': int(e['id'])} for e in event['endpoints']]}

        expected = self.expected[ordinal]
        assert_bag(current, expected['current'])
        assert_bag(tombstones, expected['tombstones'])
        assert_bag(history, expected['history'])

    @contextmanager
    def writer(self, table, uuid, context):
        self.check_context(context)
        assert self.spark.sql('DESCRIBE DETAIL ' + quote_table_identifier(table)).first().id == uuid
        yield

    def admit(self, row, context):
        self.check_context(context)
        assert row == self.rows[row['publication_id']]
        ordinal = int(row['publication_id'][-1]) - 1
        self.check_snapshot(ordinal, json.loads(row['table_versions_json']))
        assert json.loads(row['source_progress_json']) == self.expected[ordinal]['progress']

    @contextmanager
    def hold(self, vector, *, context):
        self.check_context(context)
        assert self.active is None
        assert vector == self.vector(vector.scope_id)
        before = self.files()
        self.active = vector
        try:
            yield
            assert self.files() == before
        finally:
            self.active = None

    def vector(self, publication_id):
        return manifest_pin_vector(self.rows[publication_id], self.uuids, authority='owned-local-fixture')

    def authorize(self, context, publication_id, tables):
        self.check_context(context)
        assert self.active == self.vector(publication_id)
        assert set(tables) == set(self.tables.values())

    def validate_descriptor(self, descriptor, context):
        self.check_context(context)
        assert dict(descriptor.raw) == self.rows[descriptor.publication_id]
        assert self.active == self.vector(descriptor.publication_id)

    def validate_snapshot(self, table, uuid, version, columns):
        assert self.active.targets[table] == (uuid, version)
        # Full file-byte inventory is held and checked at both interval ends.
        # The publication was compared to the independent bags before admission.
        for uri in self.spark.sql('SELECT * FROM ' + quote_table_identifier(table)
                                  + ' VERSION AS OF ' + str(version)).inputFiles():
            assert Path(uri.removeprefix('file:')).is_file()

    def bind_descriptor(self, descriptor, vector, context):
        self.check_context(context)
        bind_manifest_pins(descriptor, vector, self.uuids, authority='owned-local-fixture')

    def authorize_row(self, descriptor, table, row, context):
        self.check_context(context)
        assert self.active == self.vector(descriptor.publication_id)


@pytest.fixture(scope='module')
def native(tmp_path_factory):
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession
    root = tmp_path_factory.mktemp('native-whole-entity')
    builder = (SparkSession.builder.master('local[1]').appName('Ashlar native whole-entity conformance')
               .config('spark.driver.memory', '512m').config('spark.ui.enabled', 'false')
               .config('spark.sql.shuffle.partitions', '1')
               .config('spark.databricks.delta.snapshotPartitions', '1')
               .config('spark.sql.session.timeZone', 'UTC')
               .config('spark.sql.legacy.parameterSubstitution.constantsOnly', 'true')
               .config('spark.sql.warehouse.dir', str(root / 'warehouse'))
               .config('spark.sql.extensions', 'io.delta.sql.DeltaSparkSessionExtension')
               .config('spark.sql.catalog.spark_catalog', 'org.apache.spark.sql.delta.catalog.DeltaCatalog'))
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    try:
        yield spark, root
    finally:
        spark.stop()


def test_native_apply_manifest_visibility_replay_and_pinned_singleton(native):
    spark, root = native
    fixture = json.loads((ROOT / 'tests/fixtures/native-whole-entity-conformance.json').read_text())
    batches = tuple(jsonl_batches((ROOT / fixture['source']).read_bytes().splitlines(keepends=True),
                                 feed='native-feed', epoch='epoch-1'))
    namespace = 'native_' + root.name.replace('-', '_')
    spark.sql('CREATE DATABASE ' + namespace).collect()
    columns = fixture_columns(ROOT)
    tables = {role: 'spark_catalog.' + namespace + '.' + role for role in columns}
    manifest = 'spark_catalog.' + namespace + '.manifest'
    for role, schema in dict(columns, manifest=tuple((f, 'TIMESTAMP' if f == 'recorded_at' else 'STRING') for f in FIELDS)).items():
        table = manifest if role == 'manifest' else tables[role]
        spark.sql('CREATE TABLE ' + quote_table_identifier(table) + ' ('
                  + ','.join(name + ' ' + kind for name, kind in schema) + ") USING DELTA LOCATION '"
                  + str(root / role) + "'").collect()
    owner = LocalFixtureCustody(spark, root, tables, fixture['snapshots'], batches)
    executor = SparkExecutor(spark)
    manifest_uuid = spark.sql('DESCRIBE DETAIL ' + quote_table_identifier(manifest)).first().id
    store = DeltaManifestStore(executor, owner, manifest, manifest_uuid)
    schemas = {tables[r]: columns[r] for r in columns}
    backend = NativeBackend(executor, owner, manifest, manifest_uuid, schemas)

    def admit(change):
        if change.state.schema_revision != 'fixture-schema-1':
            raise PermissionError('Unsupported fixture revision')
        assert change.state.key.source == 'whole-fixture'

    def lookup(publication_id, identity):
        return read_singleton(executor, backend, owner, owner.vector(publication_id), owner,
            publication_id=publication_id, table=tables['object_current'], kind='object',
            source='whole-fixture', type_id=1, entity_id=identity, context=owner.context,
            supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={'whole-fixture': ['fixture-schema-1']})

    def commit(row, *, fail_before_commit=False):
        if fail_before_commit:
            raise RuntimeError('beforeCommit')
        return store.commit(row, context=owner.context)

    state = empty_state()
    for ordinal, batch in enumerate(batches):
        after, steps = graph_sql_plan(state, batch, tables, materialized_at=CLOCK, schema_policy=admit)
        for step in steps:
            spark.sql(step['statement'], args=step['parameters']).collect()
        versions = owner.heads()
        owner.check_snapshot(ordinal, versions)
        row = dict(publication_id='native-' + str(ordinal + 1), profile_version='ashlar-delta/0.3',
            table_versions_json=json.dumps(versions),
            source_progress_json=json.dumps({'native-feed': {'epoch': 'epoch-1', 'cursor': batch.cursor_after}}),
            schema_revisions_json='{"whole-fixture":"fixture-schema-1"}',
            validation_report_json='{"complete":true}', recorded_at='1791478800000000')
        owner.rows[row['publication_id']] = row
        if ordinal == 1:
            # Inject before the real manifest commit, after all data-table effects.
            with pytest.raises(RuntimeError, match='beforeCommit'):
                commit(row, fail_before_commit=True)
            assert backend.descriptors('native-2') == []
            assert lookup('native-1', 2)['props_json'] == '{"23":"second"}'
            assert lookup('native-1', 1)['entity_version'] == '1'
        commit(row)
        if ordinal == 0:
            assert lookup(row['publication_id'], 3)['props_json'] == '{"23":"isolated"}'
        # Exact source replay produces no native statement and no version advance.
        replay, repeated_steps = graph_sql_plan(after, batch, tables, materialized_at=CLOCK, schema_policy=admit)
        assert replay == after and repeated_steps == []
        assert owner.heads() == versions
        state = after

    assert lookup('native-2', 99) is None
    assert lookup('native-2', 2) is None
    assert lookup('native-2', 1)['props_json'] == '{"23":"updated","24":null}'
    assert lookup('native-1', 1)['props_json'] == '{"23":"first"}'
    # Refused native input must not issue a write or change any Delta head.
    before = owner.heads()
    def rejected_batch(event):
        raw = (json.dumps(event, separators=(',', ':')) + '\n').encode()
        lines = [(json.dumps({'kind': 'begin', 'batch_id': 'refused'}) + '\n').encode(), raw,
                 (json.dumps({'kind': 'commit', 'batch_id': 'refused', 'record_count': 1,
                              'records_sha256': records_digest([raw])}) + '\n').encode()]
        return next(jsonl_batches(lines, feed='native-feed', epoch='epoch-1'))

    original_event = json.loads(batches[0].records[0].raw)
    invalid_events = [
        (dict(original_event, delivery_id='stale', operation='replace'), ApplyError),
        (dict(original_event, delivery_id='conflict', operation='replace', entity_version='2'), ApplyError),
        (dict(original_event, delivery_id='recreate', id='2', entity_version='3'), ApplyError),
        (dict(original_event, delivery_id='unsupported', schema_revision='unknown'), PermissionError),
        (dict(original_event, delivery_id='absent', id='99', operation='replace'), ApplyError),
        (dict(original_event, delivery_id='dangling', entity_kind='edge', type_id='2', id='99',
              endpoints=[{'type_id': '1', 'id': '1'}, {'type_id': '1', 'id': '99'}]), ApplyError),
        (dict(original_event, delivery_id='delete-carrier', operation='delete', entity_version='3'), ApplyError),
    ]
    for event, error in invalid_events:
        with pytest.raises(error):
            graph_sql_plan(state, rejected_batch(event), tables, materialized_at=CLOCK, schema_policy=admit)
    assert owner.heads() == before
    # A wrong independently authored expected value is detected by the same check.
    original = owner.expected[1]['current'][0][4]
    owner.expected[1]['current'][0][4] = '{"23":"deliberately wrong"}'
    try:
        with pytest.raises(AssertionError):
            owner.check_snapshot(1, before)
    finally:
        owner.expected[1]['current'][0][4] = original
    spark.sql('DROP DATABASE ' + namespace + ' CASCADE').collect()
