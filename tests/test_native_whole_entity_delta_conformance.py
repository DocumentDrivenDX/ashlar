# SPDX-License-Identifier: MIT OR Apache-2.0
"""Real local Delta checks for the native whole-entity profile, not TP-001.

One session and installation exercise product planning, manifest commit/resolution
and singleton reads. The fixture policy owns only these temporary local files;
it grants no catalog, cloud, source ACK or concurrent-writer guarantees.
whole_source_history is a host table and is not defined in 01-baseline.sql.
"""
import base64
from collections import Counter
from contextlib import contextmanager
import datetime
import hashlib
import json
from pathlib import Path
import re

import pytest

from ashlar.apply import ApplyError, empty_state
from ashlar.manifest import (
    DeltaManifestStore, FIELDS, ManifestError, bind_manifest_pins, manifest_pin_vector)
from ashlar.native import NativeBackend, SQLResult, quote_table_identifier
from ashlar.singleton import read_singleton
from ashlar.source import jsonl_batches, records_digest
from ashlar_host.graph_sql import graph_sql_plan
from ashlar_host.schema_rows import fixture_columns

pytestmark = pytest.mark.spark
ROOT = Path(__file__).resolve().parents[1]
CLOCK = '2026-10-08T17:00:00+00:00'
PUBLISHED_US = int(datetime.datetime.fromisoformat(CLOCK).timestamp() * 1_000_000)
BASELINE_TABLES = (
    ('object_current', 'object_current'),
    ('edge_current', 'edge_current'),
    ('tombstone', 'tombstone'),
    ('manifest', 'publication_manifest'),
)


def bag(rows):
    return Counter(json.dumps(row, sort_keys=True, separators=(',', ':')) for row in rows)


def assert_bag(actual, expected):
    assert bag(actual) == bag(expected)


def baseline_table(sql, table):
    match = re.search(
        r'CREATE TABLE ' + re.escape(table) + r' \((.*?)\)\s*USING DELTA(.*?);', sql, re.S)
    if match is None:
        raise AssertionError('baseline has no ' + table)
    body, tail = match.group(1), re.sub(r'--[^\n]*', '', match.group(2)).strip()
    columns = []
    for part in body.split(','):
        part = part.strip()
        if not part:
            continue
        parsed = re.match(r'(\w+)\s+(STRING|BIGINT|TIMESTAMP|BOOLEAN)(\s+NOT NULL)?$', part)
        if parsed is None:
            raise AssertionError('unparsed baseline column ' + part)
        columns.append((parsed.group(1), parsed.group(2), parsed.group(3) is not None))
    clustered = re.search(r'CLUSTER BY \(([^)]*)\)', tail)
    cluster = tuple(name.strip() for name in clustered.group(1).split(',')) if clustered else ()
    properties = dict(re.findall(r"'([^']+)'\s*=\s*'([^']*)'", tail))
    return body, tail, tuple(columns), cluster, properties


def create_sql(qualified, body, tail, location, properties):
    clustered = re.search(r'CLUSTER BY \([^)]*\)', tail)
    parts = []
    if clustered:
        parts.append(clustered.group(0))
    parts.append("LOCATION '" + location + "'")
    if properties:
        parts.append('TBLPROPERTIES (' + ','.join(
            "'" + key + "'='" + value + "'" for key, value in properties.items()) + ')')
    return 'CREATE TABLE ' + qualified + ' (' + body + ') USING DELTA ' + ' '.join(parts)


def column_names(value):
    if value is None:
        return ()
    if isinstance(value, str):
        text = value.strip()
        if text.startswith('[') and text.endswith(']'):
            text = text[1:-1]
        return tuple(part.strip().strip('"').strip("'") for part in text.split(',') if part.strip())
    return tuple(value)


# Proved by one failed CREATE on object_current: local Delta 4.4.1 raises
# DELTA_UNKNOWN_CONFIGURATION for these baseline properties. NOT NULL, CLUSTER BY
# and delta.dataSkippingStatsColumns are accepted.
LOCAL_DELTA_REFUSED_PROPERTIES = ('delta.parquet.compression.codec', 'delta.targetFileSize')


def create_baseline_table(spark, qualified, sql, table, location, *, prove_refusals):
    """Create one baseline table, omitting only properties local Delta refuses."""
    body, tail, columns, cluster, properties = baseline_table(sql, table)
    accepted = dict(properties)
    refused = {}
    quoted = quote_table_identifier(qualified)
    while True:
        if not prove_refusals:
            for name in LOCAL_DELTA_REFUSED_PROPERTIES:
                if name in accepted:
                    refused[name] = accepted.pop(name)
        statement = create_sql(quoted, body, tail, location, accepted)
        assert 'NOT NULL' in statement
        if cluster:
            assert 'CLUSTER BY' in statement
        if accepted:
            assert 'TBLPROPERTIES' in statement
        try:
            spark.sql(statement).collect()
            break
        except Exception as exc:
            found = re.search(r'Unknown configuration was specified: (\S+)', str(exc))
            if not prove_refusals or found is None or found.group(1) not in accepted:
                raise
            name = found.group(1)
            refused[name] = accepted.pop(name)
    expected_refused = {name: properties[name] for name in LOCAL_DELTA_REFUSED_PROPERTIES if name in properties}
    assert refused == expected_refused, refused
    fields = {field.name: field.nullable for field in spark.sql(
        'SELECT * FROM ' + quote_table_identifier(qualified) + ' LIMIT 0').schema}
    assert list(fields) == [name for name, _, _ in columns]
    for name, _, required in columns:
        assert fields[name] == (not required), (table, name, fields[name], required)
    detail = spark.sql('DESCRIBE DETAIL ' + quote_table_identifier(qualified)).first().asDict()
    assert column_names(detail.get('clusteringColumns')) == cluster, detail.get('clusteringColumns')
    raw = detail.get('properties') or {}
    if not isinstance(raw, dict):
        raw = dict(raw)
    for key, value in accepted.items():
        assert raw.get(key) == value, (key, raw.get(key), raw)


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
        self.snapshotted = set()
        self.refuse_admission = False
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

    def _cursor_json(self, batch):
        return json.dumps({'profile': batch.profile, 'offset': batch.cursor_after}, separators=(',', ':'))

    def check_snapshot(self, ordinal, versions):
        written = {record.delivery_id: (batch, json.loads(record.raw))
                   for batch in self.batches[:ordinal + 1] for record in batch.records}
        current, tombstones, history = [], [], []
        for role, table in self.tables.items():
            projection = '*'
            if role in ('object_current', 'edge_current'):
                projection = '*, cast(unix_micros(published_at) AS BIGINT) AS published_us'
            rows = self.spark.sql('SELECT ' + projection + ' FROM ' + quote_table_identifier(table)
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
                    assert r['lookup_hash'] == hashlib.sha256(json.dumps(
                        identity, ensure_ascii=False, separators=(',', ':')).encode()).hexdigest()
                    batch, event = written[r['source_delivery_id']]
                    assert event['id'] == str(r['id'])
                    assert r['apply_batch_id'] == batch.batch_id
                    assert r['source_cursor_json'] == self._cursor_json(batch)
                    assert r['published_us'] == PUBLISHED_US
                    if kind == 'object':
                        assert r['logical_key_json'] == '[]'
                elif role == 'tombstone':
                    tombstones.append([r['entity_kind'], r['type_id'], r['id'], r['entity_version']])
                    batch, event = written[r['source_delivery_id']]
                    assert event['operation'] == 'delete'
                    assert event['entity_kind'] == r['entity_kind'] and event['id'] == str(r['id'])
                    assert r['source_system'] == 'whole-fixture'
                    assert r['source_feed'] == batch.feed == 'native-feed'
                    assert r['source_epoch'] == batch.epoch == 'epoch-1'
                    assert r['source_cursor_json'] == self._cursor_json(batch)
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
        """Product admission hook used by DeltaManifestStore.commit.

        A non-None return refuses the publication before the manifest insert.
        The snapshot is compared once per publication; the closing admit still
        checks the same manifest row and source progress.
        """
        self.check_context(context)
        assert row == self.rows[row['publication_id']]
        if self.refuse_admission:
            self.refuse_admission = False
            return False
        ordinal = int(row['publication_id'][-1]) - 1
        if row['publication_id'] not in self.snapshotted:
            self.check_snapshot(ordinal, json.loads(row['table_versions_json']))
            self.snapshotted.add(row['publication_id'])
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
               .config('spark.sql.ansi.enabled', 'true')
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
    assert spark.conf.get('spark.sql.ansi.enabled') == 'true'
    with pytest.raises(AssertionError):
        assert_bag(
            [['object', 1, 1, 2, '{"23":"updated","24":null}', '{"future":18446744073709551615}', None]],
            [['object', 1, 1, 2, '{"23":"deliberately wrong"}', '{"future":18446744073709551615}', None]])
    fixture = json.loads((ROOT / 'tests/fixtures/native-whole-entity-conformance.json').read_text())
    batches = tuple(jsonl_batches((ROOT / fixture['source']).read_bytes().splitlines(keepends=True),
                                 feed='native-feed', epoch='epoch-1'))
    namespace = 'native_' + root.name.replace('-', '_')
    spark.sql('CREATE DATABASE ' + namespace).collect()
    columns = fixture_columns(ROOT)
    tables = {role: 'spark_catalog.' + namespace + '.' + role for role in columns}
    manifest = 'spark_catalog.' + namespace + '.manifest'
    baseline = (ROOT / 'sql/ashlar-delta-v03/01-baseline.sql').read_text()
    for role, source_name in BASELINE_TABLES:
        qualified = manifest if role == 'manifest' else tables[role]
        create_baseline_table(spark, qualified, baseline, source_name, str(root / role),
                              prove_refusals=(role == 'object_current'))
    # Host evidence table. 01-baseline.sql does not define it, so it has no NOT NULL,
    # clustering or table properties to apply.
    history_table = tables['whole_source_history']
    spark.sql('CREATE TABLE ' + quote_table_identifier(history_table) + ' ('
              + ','.join(name + ' ' + kind for name, kind in columns['whole_source_history'])
              + ") USING DELTA LOCATION '" + str(root / 'whole_source_history') + "'").collect()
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

    def lookup(publication_id, kind, type_id, identity):
        return read_singleton(executor, backend, owner, owner.vector(publication_id), owner,
            publication_id=publication_id,
            table=tables['object_current' if kind == 'object' else 'edge_current'],
            kind=kind, source='whole-fixture', type_id=type_id, entity_id=identity,
            context=owner.context, supported_profiles=['ashlar-delta/0.3'],
            supported_revisions={'whole-fixture': ['fixture-schema-1']})

    def manifest_version():
        return spark.sql('DESCRIBE HISTORY ' + quote_table_identifier(manifest) + ' LIMIT 1').first().version

    state = empty_state()
    for ordinal, batch in enumerate(batches):
        after, steps = graph_sql_plan(state, batch, tables, materialized_at=CLOCK, schema_policy=admit)
        for step in steps:
            spark.sql(step['statement'], args=step['parameters']).collect()
        versions = owner.heads()
        row = dict(publication_id='native-' + str(ordinal + 1), profile_version='ashlar-delta/0.3',
            table_versions_json=json.dumps(versions),
            source_progress_json=json.dumps({'native-feed': {'epoch': 'epoch-1', 'cursor': batch.cursor_after}}),
            schema_revisions_json='{"whole-fixture":"fixture-schema-1"}',
            validation_report_json='{"complete":true}', recorded_at='1791478800000000')
        owner.rows[row['publication_id']] = row
        if ordinal == 1:
            # Refuse inside DeltaManifestStore.commit, after writer and identity checks.
            held = manifest_version()
            owner.refuse_admission = True
            with pytest.raises(ManifestError, match='Publication admission incomplete'):
                store.commit(row, context=owner.context)
            assert owner.refuse_admission is False
            assert manifest_version() == held
            assert backend.descriptors('native-2') == []
            earlier = lookup('native-1', 'object', 1, 2)
            assert earlier['props_json'] == '{"23":"second"}' and earlier['entity_version'] == '1'
        assert store.commit(row, context=owner.context) == row
        if ordinal == 0:
            assert lookup('native-1', 'object', 1, 3)['props_json'] == '{"23":"isolated"}'
            edge = lookup('native-1', 'edge', 2, 1)
            assert edge['entity_version'] == '1' and edge['props_json'] == '{}'
            assert [edge[name] for name in ('source_type', 'source_id', 'target_type', 'target_id')] == [
                '1', '1', '1', '2']
        # Exact source replay produces no native statement.
        replay, repeated_steps = graph_sql_plan(after, batch, tables, materialized_at=CLOCK, schema_policy=admit)
        assert replay == after and repeated_steps == []
        state = after

    assert lookup('native-2', 'object', 1, 2) is None
    assert lookup('native-2', 'object', 1, 1)['props_json'] == '{"23":"updated","24":null}'
    assert lookup('native-1', 'object', 1, 1)['props_json'] == '{"23":"first"}'
    # Refused plans raise before graph_sql_plan returns statements, so nothing is executed.

    def rejected_batch(event):
        raw = (json.dumps(event, separators=(',', ':')) + '\n').encode()
        lines = [(json.dumps({'kind': 'begin', 'batch_id': 'refused'}) + '\n').encode(), raw,
                 (json.dumps({'kind': 'commit', 'batch_id': 'refused', 'record_count': 1,
                              'records_sha256': records_digest([raw])}) + '\n').encode()]
        return next(jsonl_batches(lines, feed='native-feed', epoch='epoch-1'))

    original_event = json.loads(batches[0].records[0].raw)
    # Version 0 is not in history, so it reaches the stale-version check.
    # The original delivery_id with different props reaches the delivery-conflict check.
    invalid_events = [
        (dict(original_event, delivery_id='stale', operation='replace', entity_version='0'),
         ApplyError, 'Stale or conflicting entity version'),
        (dict(original_event, delivery_id='conflict', operation='replace', entity_version='2'),
         ApplyError, 'Entity version has a different original delivery'),
        (dict(original_event, props_json='{"23":"changed"}'),
         ApplyError, 'Source delivery conflict'),
        (dict(original_event, delivery_id='recreate', id='2', entity_version='3'),
         ApplyError, 'Create cannot overwrite or resurrect an existing identity'),
        (dict(original_event, delivery_id='unsupported', schema_revision='unknown'),
         PermissionError, 'Unsupported fixture revision'),
        (dict(original_event, delivery_id='absent', id='99', operation='replace'),
         ApplyError, 'Replace requires a live entity'),
        (dict(original_event, delivery_id='dangling', entity_kind='edge', type_id='2', id='99',
              endpoints=[{'type_id': '1', 'id': '1'}, {'type_id': '1', 'id': '99'}]),
         ApplyError, 'Dangling typed endpoint at completed transaction'),
        (dict(original_event, delivery_id='delete-carrier', operation='delete', entity_version='3'),
         ApplyError, 'Delete carrier differs from exact prior state'),
    ]
    for event, error, message in invalid_events:
        with pytest.raises(error, match=message):
            graph_sql_plan(state, rejected_batch(event), tables, materialized_at=CLOCK, schema_policy=admit)
    spark.sql('DROP DATABASE ' + namespace + ' CASCADE').collect()
