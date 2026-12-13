# SPDX-License-Identifier: MIT OR Apache-2.0
"""Real local Delta conformance checks driven from consumer-conformance.json.

One module-scoped SparkSession and one local Delta installation exercise native
whole-entity planning, replay, interrupted-publication recovery, source-gap
refusal, two independent feeds, manifest commit/resolution, and pinned singleton
reads. Each scenario uses an explicit source_system and feed namespace.
The fixture policy owns only these temporary local files; it grants no catalog,
cloud, source ACK or concurrent-writer guarantees.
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
from ashlar.attempt_store import DeltaAttemptStore
from ashlar.bootstrap import BootstrapError
from ashlar.durable_publisher import DurablePublisher
from ashlar.history_read import read_changes, read_history
from ashlar.manifest import (
    DeltaManifestStore, ManifestError, bind_manifest_pins, manifest_pin_vector)
from ashlar.native import NativeBackend, SQLResult, quote_table_identifier
from ashlar.outbox import OutboxError, OutboxTransaction, apply_outbox_transactions
from ashlar.publisher import publish_batch
from ashlar.read_api import (
    InjectedReadPolicy,
    ReadContext,
    StoreUnavailableError,
    execute_read,
)
from ashlar.recovery import RecoveryError, recover_whole_entity_state
from ashlar.singleton import read_singleton
from ashlar.source import jsonl_batches, records_digest
from ashlar.staging import batch_row
from ashlar.traverse import read_traverse
from ashlar_host.graph_sql import bootstrap_sql_plan, graph_sql_plan
from ashlar_host.schema_rows import fixture_columns

pytestmark = pytest.mark.spark
ROOT = Path(__file__).resolve().parents[1]
CORPUS_PATH = ROOT / 'docs/helix/03-test/fixtures/consumer-conformance.json'
CLOCK = '2026-10-08T17:00:00+00:00'
PUBLISHED_US = int(datetime.datetime.fromisoformat(CLOCK).timestamp() * 1_000_000)
BASELINE_TABLES = (
    ('object_current', 'object_current'),
    ('edge_current', 'edge_current'),
    ('tombstone', 'tombstone'),
    ('manifest', 'publication_manifest'),
)
ATTEMPT_COLUMNS = (
    ('stream', 'STRING'),
    ('batch_id', 'STRING'),
    ('phase', 'STRING'),
    ('request_digest', 'STRING'),
    ('payload_json', 'STRING'),
    ('payload_digest', 'STRING'),
)
EXCEPTIONS = {
    'ApplyError': ApplyError,
    'ManifestError': ManifestError,
    'OutboxError': OutboxError,
    'PermissionError': PermissionError,
    'RecoveryError': RecoveryError,
}


def load_corpus():
    return json.loads(CORPUS_PATH.read_text())


def case_by_id(cases, case_id):
    return next(item for item in cases if item['id'] == case_id)


def bag(rows):
    return Counter(json.dumps(row, sort_keys=True, separators=(',', ':')) for row in rows)


def assert_bag(actual, expected):
    assert bag(actual) == bag(expected)


def batch_lines(batch_id, events):
    encoded = [(json.dumps(event, separators=(',', ':')) + '\n').encode() for event in events]
    begin = (json.dumps({'kind': 'begin', 'batch_id': batch_id}, separators=(',', ':')) + '\n').encode()
    commit = (json.dumps({
        'kind': 'commit',
        'batch_id': batch_id,
        'record_count': len(encoded),
        'records_sha256': records_digest(encoded),
    }, separators=(',', ':')) + '\n').encode()
    return [begin, *encoded, commit]


def make_batch(feed, epoch, batch_id, events, *, cursor_before='0'):
    return next(jsonl_batches(batch_lines(batch_id, events), feed=feed, epoch=epoch, cursor_before=cursor_before))


def expected_current_rows(snapshot):
    rows = []
    for item in snapshot['object_current']:
        rows.append([
            'object', item['source_system'], item['type_id'], item['id'],
            item['entity_version'], item['props_json'], item['retained_json'], None,
        ])
    for item in snapshot['edge_current']:
        rows.append([
            'edge', item['source_system'], item['rel_type_id'], item['id'],
            item['entity_version'], item['props_json'], item['retained_json'],
            [item['source_type'], item['source_id'], item['target_type'], item['target_id']],
        ])
    return rows


def expected_tombstone_rows(snapshot):
    return [
        [item['source_system'], item['entity_kind'], item['type_id'], item['id'], item['entity_version']]
        for item in snapshot['tombstone']
    ]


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


def read_snapshot_bags(spark, tables, versions, *, sources=None, feeds=None):
    current, tombstones, history = [], [], []
    for role, table in tables.items():
        rows = spark.sql('SELECT * FROM ' + quote_table_identifier(table)
                         + ' VERSION AS OF ' + str(versions[table])).collect()
        for row in rows:
            r = row.asDict()
            if role in ('object_current', 'edge_current'):
                if sources is not None and r['source_system'] not in sources:
                    continue
                kind = 'object' if role == 'object_current' else 'edge'
                typed = 'type_id' if kind == 'object' else 'rel_type_id'
                endpoints = None if kind == 'object' else [
                    r[k] for k in ('source_type', 'source_id', 'target_type', 'target_id')
                ]
                current.append([
                    kind, r['source_system'], r[typed], r['id'],
                    r['entity_version'], r['props_json'], r['retained_json'], endpoints,
                ])
            elif role == 'tombstone':
                if sources is not None and r['source_system'] not in sources:
                    continue
                tombstones.append([
                    r['source_system'], r['entity_kind'], r['type_id'], r['id'], r['entity_version'],
                ])
            else:
                if feeds is not None and r['feed'] not in feeds:
                    continue
                history.append(r['delivery_id'])
    return current, tombstones, history


class SparkExecutor:
    def __init__(self, spark):
        self.spark = spark
        self.calls = []

    def query(self, sql, parameters):
        self.calls.append((sql, dict(parameters)))
        frame = self.spark.sql(sql, args=parameters)
        return SQLResult([row.asDict(recursive=True) for row in frame.collect()],
                         tuple((f.name, f.dataType.simpleString().upper()) for f in frame.schema))


class LocalFixtureCustody:
    """Admission of exact invented files in a single-process, owned installation."""
    def __init__(self, spark, root, tables):
        self.spark, self.root, self.tables = spark, root, tables
        self.expected_by_pub = {}
        self.batches_by_pub = {}
        self.context = object()
        self.rows = {}
        self.active = None
        self.snapshotted = set()
        self.refuse_admission = False
        self._input_files = {}
        self.uuids = {t: spark.sql('DESCRIBE DETAIL ' + quote_table_identifier(t)).first().id
                      for t in tables.values()}

    def check_context(self, context):
        if context is not self.context:
            raise PermissionError('Denied')

    def files(self):
        return {str(p.relative_to(self.root)): hashlib.sha256(p.read_bytes()).hexdigest()
                for p in self.root.rglob('*') if p.is_file()}

    def heads(self):
        return {t: self.spark.sql('DESCRIBE HISTORY ' + quote_table_identifier(t) + ' LIMIT 1').first().version
                for t in self.tables.values()}

    def _cursor_json(self, batch):
        return json.dumps({'profile': batch.profile, 'offset': batch.cursor_after}, separators=(',', ':'))

    def check_snapshot(self, publication_id, versions):
        batches = self.batches_by_pub[publication_id]
        written = {record.delivery_id: (batch, json.loads(record.raw))
                   for batch in batches for record in batch.records}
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
                    current.append([kind, r['source_system'], r[typed], r['id'], r['entity_version'],
                                    r['props_json'], r['retained_json'], endpoints])
                    batch, event = written[r['source_delivery_id']]
                    assert r['source_system'] == event['source_system']
                    assert r['schema_revision'] == event['schema_revision']
                    assert r['source_feed'] == batch.feed and r['source_epoch'] == batch.epoch
                    identity = {'source_system': r['source_system'], typed: r[typed], 'id': r['id']}
                    assert r['lookup_hash'] == hashlib.sha256(json.dumps(
                        identity, ensure_ascii=False, separators=(',', ':')).encode()).hexdigest()
                    assert event['id'] == str(r['id'])
                    assert r['apply_batch_id'] == batch.batch_id
                    assert r['source_cursor_json'] == self._cursor_json(batch)
                    assert r['published_us'] == PUBLISHED_US
                    if kind == 'object':
                        assert r['logical_key_json'] == '[]'
                elif role == 'tombstone':
                    tombstones.append([r['source_system'], r['entity_kind'], r['type_id'], r['id'], r['entity_version']])
                    batch, event = written[r['source_delivery_id']]
                    assert event['operation'] == 'delete'
                    assert event['entity_kind'] == r['entity_kind'] and event['id'] == str(r['id'])
                    assert r['source_system'] == event['source_system']
                    assert r['source_feed'] == batch.feed and r['source_epoch'] == batch.epoch
                    assert r['source_cursor_json'] == self._cursor_json(batch)
                else:
                    history.append(r['delivery_id'])
                    original = next(event for b in batches
                                    for event in b.records if event.delivery_id == r['delivery_id'])
                    batch, event = written[r['delivery_id']]
                    assert base64.b64decode(r['raw_base64']) == original.raw
                    assert r['digest'] == hashlib.sha256(original.raw).hexdigest()
                    assert r['feed'] == batch.feed and r['epoch'] == batch.epoch
                    change = json.loads(r['change_json'])
                    assert change['operation'] == event['operation']
                    assert change['delivery_id'] == event['delivery_id']
                    assert change['raw_digest'] == original.sha256
                    assert change['feed'] == batch.feed and change['epoch'] == batch.epoch
                    assert change['state'] == {
                        'key': {'source': event['source_system'], 'kind': event['entity_kind'],
                                'type_id': int(event['type_id']), 'id': int(event['id'])},
                        'version': int(event['entity_version']), 'schema_revision': event['schema_revision'],
                        'props_json': event['props_json'], 'retained_json': event['retained_json'],
                        'endpoints': None if event['entity_kind'] == 'object' else [
                            {'source': event['source_system'], 'kind': 'object',
                             'type_id': int(e['type_id']), 'id': int(e['id'])} for e in event['endpoints']]}

        expected = self.expected_by_pub[publication_id]
        assert_bag(current, expected_current_rows(expected))
        assert_bag(tombstones, expected_tombstone_rows(expected))
        expected_history = [
            item['delivery_id'] if isinstance(item, dict) else item
            for item in expected['whole_source_history']
        ]
        assert_bag(history, expected_history)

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
        pub_id = row['publication_id']
        if pub_id in self.expected_by_pub and pub_id not in self.snapshotted:
            self.check_snapshot(pub_id, json.loads(row['table_versions_json']))
            self.snapshotted.add(pub_id)
        if pub_id in self.expected_by_pub and 'source_progress' in self.expected_by_pub[pub_id]:
            assert json.loads(row['source_progress_json']) == self.expected_by_pub[pub_id]['source_progress']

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
        key = (table, version)
        files = self._input_files.get(key)
        if files is None:
            files = tuple(self.spark.sql(
                'SELECT * FROM ' + quote_table_identifier(table)
                + ' VERSION AS OF ' + str(version)).inputFiles())
            self._input_files[key] = files
        for uri in files:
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
               .config('spark.sql.adaptive.enabled', 'false')
               .config('spark.databricks.delta.snapshotPartitions', '1')
               .config('spark.databricks.delta.properties.defaults.checkpointInterval', '100')
               .config('spark.sql.session.timeZone', 'UTC')
               .config('spark.sql.ansi.enabled', 'true')
               .config('spark.sql.legacy.parameterSubstitution.constantsOnly', 'true')
               .config('spark.sql.warehouse.dir', str(root / 'warehouse'))
               .config('spark.sql.extensions', 'io.delta.sql.DeltaSparkSessionExtension')
               .config('spark.sql.catalog.spark_catalog', 'org.apache.spark.sql.delta.catalog.DeltaCatalog'))
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    try:
        namespace = 'native_conformance'
        install_root = root / 'installation'
        install_root.mkdir(parents=True, exist_ok=True)
        spark.sql('CREATE DATABASE ' + namespace).collect()
        columns = fixture_columns(ROOT)
        tables = {role: 'spark_catalog.' + namespace + '.' + role for role in columns}
        manifest = 'spark_catalog.' + namespace + '.manifest'
        attempts = 'spark_catalog.' + namespace + '.attempts'
        baseline = (ROOT / 'sql/ashlar-delta-v03/01-baseline.sql').read_text()
        for role, source_name in BASELINE_TABLES:
            qualified = manifest if role == 'manifest' else tables[role]
            create_baseline_table(spark, qualified, baseline, source_name, str(install_root / role),
                                  prove_refusals=(role == 'object_current'))
        # Host evidence table. 01-baseline.sql does not define it, so it has no NOT NULL,
        # clustering or table properties to apply.
        history_table = tables['whole_source_history']
        spark.sql('CREATE TABLE ' + quote_table_identifier(history_table) + ' ('
                  + ','.join(col + ' ' + kind for col, kind in columns['whole_source_history'])
                  + ") USING DELTA LOCATION '" + str(install_root / 'whole_source_history') + "'").collect()
        spark.sql('CREATE TABLE ' + quote_table_identifier(attempts) + ' ('
                  + ','.join(col + ' ' + kind + ' NOT NULL' for col, kind in ATTEMPT_COLUMNS)
                  + ") USING DELTA LOCATION '" + str(install_root / 'attempts') + "'").collect()
        owner = LocalFixtureCustody(spark, install_root, tables)
        executor = SparkExecutor(spark)
        manifest_uuid = spark.sql('DESCRIBE DETAIL ' + quote_table_identifier(manifest)).first().id
        attempts_uuid = spark.sql('DESCRIBE DETAIL ' + quote_table_identifier(attempts)).first().id
        store = DeltaManifestStore(executor, owner, manifest, manifest_uuid)
        attempt_store = DeltaAttemptStore(executor, owner, attempts, attempts_uuid)
        schemas = {tables[r]: columns[r] for r in columns}
        backend = NativeBackend(executor, owner, manifest, manifest_uuid, schemas)
        yield {
            'spark': spark,
            'tables': tables,
            'manifest': manifest,
            'attempts': attempts,
            'owner': owner,
            'executor': executor,
            'store': store,
            'attempt_store': attempt_store,
            'backend': backend,
        }
        spark.sql('DROP DATABASE ' + namespace + ' CASCADE').collect()
    finally:
        spark.stop()


def test_native_apply_manifest_visibility_replay_and_pinned_singleton(native):
    spark = native['spark']
    tables, manifest = native['tables'], native['manifest']
    owner, executor = native['owner'], native['executor']
    store, backend = native['store'], native['backend']
    assert spark.conf.get('spark.sql.ansi.enabled') == 'true'
    with pytest.raises(AssertionError):
        assert_bag(
            [['object', 'whole-fixture', 1, 1, 2, '{"23":"updated","24":null}', '{"future":18446744073709551615}', None]],
            [['object', 'whole-fixture', 1, 1, 2, '{"23":"deliberately wrong"}', '{"future":18446744073709551615}', None]])

    corpus = load_corpus()
    pub_cases = {c['id']: c for c in corpus['publicationCases']}
    read_cases = {c['id']: c for c in corpus['readCases']}
    batches = tuple(jsonl_batches((ROOT / corpus['sourceFixture']).read_bytes().splitlines(keepends=True),
                                 feed='native-feed', epoch='epoch-1'))
    owner.expected_by_pub.update({
        'native-1': corpus['publications']['native-1'],
        'native-2': corpus['publications']['native-2'],
    })
    owner.batches_by_pub.update({'native-1': batches[:1], 'native-2': batches[:2]})

    def admit(change):
        if change.feed != 'native-feed' or change.state.key.source != 'whole-fixture':
            raise PermissionError('Source authority mismatch')
        if change.state.schema_revision not in corpus['supportedRevisions']['whole-fixture']:
            raise PermissionError('Unsupported fixture revision')

    def lookup(publication_id, kind, type_id, identity, *, context=None):
        return read_singleton(executor, backend, owner, owner.vector(publication_id), owner,
            publication_id=publication_id,
            table=tables['object_current' if kind == 'object' else 'edge_current'],
            kind=kind, source='whole-fixture', type_id=type_id, entity_id=identity,
            context=owner.context if context is None else context,
            supported_profiles=[corpus['tableProfile']],
            supported_revisions={'whole-fixture': corpus['supportedRevisions']['whole-fixture']})

    def manifest_version():
        return spark.sql('DESCRIBE HISTORY ' + quote_table_identifier(manifest) + ' LIMIT 1').first().version

    interruption_case = pub_cases['PUB-interruption']
    state = empty_state()
    for ordinal, batch in enumerate(batches):
        pub_id = 'native-' + str(ordinal + 1)
        after, steps = graph_sql_plan(state, batch, tables, materialized_at=CLOCK, schema_policy=admit)
        for step in steps:
            spark.sql(step['statement'], args=step['parameters']).collect()
        versions = owner.heads()
        row = dict(publication_id=pub_id, profile_version=corpus['tableProfile'],
            table_versions_json=json.dumps(versions),
            source_progress_json=json.dumps({'native-feed': {'epoch': 'epoch-1', 'cursor': batch.cursor_after}}),
            schema_revisions_json='{"whole-fixture":"fixture-schema-1"}',
            validation_report_json='{"complete":true}', recorded_at='1791478800000000')
        owner.rows[pub_id] = row
        if pub_id == interruption_case['actions'][0]['publication_id']:
            # PUB-interruption: refuse inside DeltaManifestStore.commit before manifest INSERT.
            held = manifest_version()
            owner.refuse_admission = True
            err = interruption_case['expected']['error']
            with pytest.raises(EXCEPTIONS[err['exception']], match=err['match']):
                store.commit(row, context=owner.context)
            assert owner.refuse_admission is False
            assert manifest_version() == held
            assert backend.descriptors(pub_id) == []
            earlier = lookup(interruption_case['expected']['visiblePublication'], 'object', 1, 2)
            assert earlier['props_json'] == '{"23":"second"}' and earlier['entity_version'] == '1'
        assert store.commit(row, context=owner.context) == row
        if ordinal == 0:
            edge = lookup('native-1', 'edge', 2, 1)
            assert edge['entity_version'] == '1' and edge['props_json'] == '{}'
            assert [edge[name] for name in ('source_type', 'source_id', 'target_type', 'target_id')] == [
                '1', '1', '1', '2']
            # CONTRACT-001 ENDPOINT_INVALID on node deletion with surviving incident edges.
            dangling_node_delete = {
                'kind': 'event',
                'source_profile': 'ashlar-whole-entity/0.1',
                'source_system': 'whole-fixture',
                'schema_revision': 'fixture-schema-1',
                'delivery_id': 'delete-node-with-edges',
                'entity_kind': 'object',
                'type_id': '1',
                'id': '2',
                'entity_version': '2',
                'operation': 'delete',
                'props_json': '{"23":"second"}',
                'retained_json': '{}',
            }
            heads_at_1 = owner.heads()
            with pytest.raises(ApplyError, match='Dangling typed endpoint at completed transaction'):
                graph_sql_plan(
                    after,
                    make_batch('native-feed', 'epoch-1', 'refused-delete-node-with-edges', [dangling_node_delete]),
                    tables, materialized_at=CLOCK, schema_policy=admit,
                )
            assert owner.heads() == heads_at_1
        # Exact source replay produces no native statement.
        replay, repeated_steps = graph_sql_plan(after, batch, tables, materialized_at=CLOCK, schema_policy=admit)
        assert replay == after and repeated_steps == []
        state = after

    # Pinned snapshot isolation across publications.
    assert lookup('native-2', 'object', 1, 2) is None
    assert lookup('native-2', 'object', 1, 1)['props_json'] == '{"23":"updated","24":null}'
    assert lookup('native-1', 'object', 1, 1)['props_json'] == '{"23":"first"}'

    # Executable read cases from consumer-conformance.json: READ-isolated, READ-empty, READ-denied
    # via both read_singleton and the accepted CONTRACT-002 execute_read boundary.
    supported_revisions = {'whole-fixture': corpus['supportedRevisions']['whole-fixture']}

    isolated = read_cases['READ-isolated']
    iso_id = isolated['request']['args']['identity']
    iso_row = lookup(isolated['publication'], iso_id['entity_kind'], iso_id['type_id'], iso_id['id'])
    for field, value in isolated['expected']['row'].items():
        assert iso_row[field] == value
    iso_req = isolated['request']
    iso_api = execute_read(
        executor, backend, owner, owner.vector(isolated['publication']),
        _policy_from_setup(owner, isolated.get('setup', {})),
        publication_id=isolated['publication'], tables=tables,
        operation=iso_req['operation'], args=iso_req['args'],
        limit=iso_req['limit'], work_limit=iso_req['workLimit'],
        wait_ms=iso_req['waitMs'], minimum_progress=iso_req['minimumProgress'],
        context=_read_context_from_request(iso_req, owner.context),
        supported_profiles=[corpus['tableProfile']], supported_revisions=supported_revisions,
    )
    assert (iso_api.status, iso_api.code, iso_api.complete, iso_api.publication_id) == (
        'ok', None, True, isolated['expected']['publication_id'],
    )
    assert _plain(iso_api.source_progress) == isolated['expected']['source_progress']
    assert _plain(iso_api.rows) == [{
        'source_system': 'whole-fixture',
        'type_id': 1,
        'id': 3,
        'entity_version': 1,
        'props_json': '{"23":"isolated"}',
        'retained_json': '{}',
    }]

    empty_case = read_cases['READ-empty']
    empty_id = empty_case['request']['args']['identity']
    assert lookup(empty_case['publication'], empty_id['entity_kind'], empty_id['type_id'], empty_id['id']) is None
    empty_req = empty_case['request']
    empty_api = execute_read(
        executor, backend, owner, owner.vector(empty_case['publication']),
        _policy_from_setup(owner, empty_case.get('setup', {})),
        publication_id=empty_case['publication'], tables=tables,
        operation=empty_req['operation'], args=empty_req['args'],
        limit=empty_req['limit'], work_limit=empty_req['workLimit'],
        wait_ms=empty_req['waitMs'], minimum_progress=empty_req['minimumProgress'],
        context=_read_context_from_request(empty_req, owner.context),
        supported_profiles=[corpus['tableProfile']], supported_revisions=supported_revisions,
    )
    assert (empty_api.status, empty_api.code, empty_api.complete, empty_api.rows, empty_api.publication_id) == (
        'ok', None, True, (), empty_case['expected']['publication_id'],
    )
    assert _plain(empty_api.source_progress) == empty_case['expected']['source_progress']

    denied = read_cases['READ-denied']
    denied_id = denied['request']['args']['identity']
    denied_err = denied['expected']['error']
    calls_before = len(executor.calls)
    with pytest.raises(EXCEPTIONS[denied_err['exception']], match=denied_err['match']):
        lookup(denied['publication'], denied_id['entity_kind'], denied_id['type_id'], denied_id['id'],
               context=object())
    assert len(executor.calls) == calls_before
    denied_req = denied['request']
    denied_api = execute_read(
        executor, backend, owner, owner.vector(denied['publication']),
        _policy_from_setup(owner, denied['setup']),
        publication_id=denied['publication'], tables=tables,
        operation=denied_req['operation'], args=denied_req['args'],
        limit=denied_req['limit'], work_limit=denied_req['workLimit'],
        wait_ms=denied_req['waitMs'], minimum_progress=denied_req['minimumProgress'],
        context=_read_context_from_request(denied_req, owner.context),
        supported_profiles=[corpus['tableProfile']], supported_revisions=supported_revisions,
    )
    assert (denied_api.status, denied_api.code, denied_api.complete, denied_api.rows, denied_api.publication_id) == (
        'denied', denied_err['code'], False, (), None,
    )
    assert _plain(denied_api.source_progress) == denied['expected']['source_progress']
    assert len(executor.calls) == calls_before

    # Executable refusal & delete-replay cases from consumer-conformance.json against native-2.
    refusal_ids = (
        'PUB-stale',
        'PUB-version-conflict',
        'PUB-delivery-conflict',
        'PUB-replace-absent',
        'PUB-delete-carrier',
        'PUB-delete-replay',
        'PUB-recreation',
        'PUB-revision',
        'PUB-endpoint',
        'PUB-authority',
    )
    batches_by_id = {b.batch_id: b for b in batches}
    heads_before = owner.heads()
    manifest_before = manifest_version()
    for case_id in refusal_ids:
        case = pub_cases[case_id]
        assert case['initialPublication'] == 'native-2'
        err = case['expected']['error']
        for action in case['actions']:
            if action['action'] == 'replay':
                replayed, replay_steps = graph_sql_plan(
                    state, batches_by_id[action['batch_id']], tables,
                    materialized_at=CLOCK, schema_policy=admit)
                assert replayed == state
                assert len(replay_steps) == case['expected']['replayStatements']
            else:
                batch = make_batch(action['feed'], action['epoch'], action['batch_id'], action['events'])
                with pytest.raises(EXCEPTIONS[err['exception']], match=err['match']):
                    graph_sql_plan(state, batch, tables, materialized_at=CLOCK, schema_policy=admit)
    # Also confirm replace after delete refuses on tombstoned object (1, 2).
    replace_after_delete = dict(pub_cases['PUB-recreation']['actions'][0]['events'][0], operation='replace')
    with pytest.raises(ApplyError, match='Replace requires a live entity'):
        graph_sql_plan(state, make_batch('native-feed', 'epoch-1', 'replace-tombstoned', [replace_after_delete]),
                       tables, materialized_at=CLOCK, schema_policy=admit)
    # US-004-AC4: unsupported revision followed by a supported dependent change refuses the whole batch.
    rev_event = pub_cases['PUB-revision']['actions'][0]['events'][0]
    dependent_supported = {
        'kind': 'event',
        'source_profile': 'ashlar-whole-entity/0.1',
        'source_system': 'whole-fixture',
        'schema_revision': 'fixture-schema-1',
        'delivery_id': 'dependent-after-unsupported',
        'entity_kind': 'object',
        'type_id': '1',
        'id': '3',
        'entity_version': '2',
        'operation': 'replace',
        'props_json': '{"23":"must-not-apply"}',
        'retained_json': '{}',
    }
    with pytest.raises(PermissionError, match='Unsupported fixture revision'):
        graph_sql_plan(
            state,
            make_batch('native-feed', 'epoch-1', 'refused-rev-with-dependent', [rev_event, dependent_supported]),
            tables, materialized_at=CLOCK, schema_policy=admit,
        )
    assert owner.heads() == heads_before
    assert manifest_version() == manifest_before


def test_native_replay_and_idempotence(native):
    """PUB-replay: replaying committed batches emits zero SQL and leaves Delta versions unchanged."""
    spark = native['spark']
    tables, manifest = native['tables'], native['manifest']
    owner, executor = native['owner'], native['executor']
    store, backend = native['store'], native['backend']
    corpus = load_corpus()
    case = case_by_id(corpus['publicationCases'], 'PUB-replay')

    def admit(change):
        if change.state.schema_revision not in corpus['supportedRevisions']['replay-fixture']:
            raise PermissionError('Unsupported fixture revision')

    state = empty_state()
    cursor = '0'
    applied_batches = {}
    last_batch = None
    for action in case['actions']:
        if action['action'] == 'batch':
            batch = make_batch(action['feed'], action['epoch'], action['batch_id'],
                               action['events'], cursor_before=cursor)
            cursor = batch.cursor_after
            applied_batches[action['batch_id']] = batch
            last_batch = batch
            state, steps = graph_sql_plan(state, batch, tables, materialized_at=CLOCK, schema_policy=admit)
            for step in steps:
                spark.sql(step['statement'], args=step['parameters']).collect()

    row2 = dict(publication_id='replay-pub-2', profile_version=corpus['tableProfile'],
        table_versions_json=json.dumps(owner.heads()),
        source_progress_json=json.dumps({last_batch.feed: {'epoch': last_batch.epoch, 'cursor': last_batch.cursor_after}}),
        schema_revisions_json='{"replay-fixture":"fixture-schema-1"}',
        validation_report_json='{"complete":true}', recorded_at='1791478800000000')
    owner.rows['replay-pub-2'] = row2
    assert store.commit(row2, context=owner.context) == row2

    heads_after_commit = owner.heads()
    manifest_rows_before = [
        r.asDict() for r in spark.sql(
            'SELECT publication_id, profile_version, table_versions_json, source_progress_json, '
            'schema_revisions_json, validation_report_json, cast(unix_micros(recorded_at) AS STRING) AS recorded_at '
            'FROM ' + quote_table_identifier(manifest) + ' ORDER BY publication_id').collect()
    ]

    for action in case['actions']:
        if action['action'] == 'replay':
            batch = applied_batches[action['batch_id']]
            replayed, steps = graph_sql_plan(state, batch, tables, materialized_at=CLOCK, schema_policy=admit)
            assert replayed == state
            assert len(steps) == case['expected']['replayStatements']
    # Idempotent manifest commit replay preserves exact manifest rows (zero inserted/updated rows).
    assert store.commit(row2, context=owner.context) == row2

    assert owner.heads() == heads_after_commit
    manifest_rows_after = [
        r.asDict() for r in spark.sql(
            'SELECT publication_id, profile_version, table_versions_json, source_progress_json, '
            'schema_revisions_json, validation_report_json, cast(unix_micros(recorded_at) AS STRING) AS recorded_at '
            'FROM ' + quote_table_identifier(manifest) + ' ORDER BY publication_id').collect()
    ]
    assert manifest_rows_after == manifest_rows_before

    current, tombstones, history = read_snapshot_bags(
        spark, tables, json.loads(row2['table_versions_json']),
        sources={'replay-fixture'}, feeds={'replay-feed'})
    assert_bag(current, expected_current_rows(case['expected']['state']))
    assert_bag(tombstones, expected_tombstone_rows(case['expected']['state']))
    assert_bag(history, case['expected']['state']['whole_source_history'])

    row = read_singleton(executor, backend, owner, owner.vector('replay-pub-2'), owner,
        publication_id='replay-pub-2', table=tables['object_current'], kind='object',
        source='replay-fixture', type_id=1, entity_id=1, context=owner.context,
        supported_profiles=[corpus['tableProfile']],
        supported_revisions={'replay-fixture': corpus['supportedRevisions']['replay-fixture']})
    assert row['entity_version'] == '2' and row['props_json'] == '{"23":"new"}'


def test_native_interrupted_publication_recovery(native):
    """PUB-recovery: recover interrupted manifest commit via DeltaAttemptStore + DurablePublisher."""
    spark = native['spark']
    tables, manifest = native['tables'], native['manifest']
    owner, executor = native['owner'], native['executor']
    store, attempt_store, backend = native['store'], native['attempt_store'], native['backend']
    corpus = load_corpus()
    case = case_by_id(corpus['publicationCases'], 'PUB-recovery')

    def admit(change):
        if change.state.schema_revision not in corpus['supportedRevisions']['recovery-fixture']:
            raise PermissionError('Unsupported fixture revision')

    def lookup(publication_id):
        return read_singleton(executor, backend, owner, owner.vector(publication_id), owner,
            publication_id=publication_id, table=tables['object_current'], kind='object',
            source='recovery-fixture', type_id=1, entity_id=1, context=owner.context,
            supported_profiles=[corpus['tableProfile']],
            supported_revisions={'recovery-fixture': corpus['supportedRevisions']['recovery-fixture']})

    # Build both contiguous batches from PUB-recovery actions.
    a1, a2 = case['actions'][0], case['actions'][1]
    batch1 = make_batch(a1['feed'], a1['epoch'], a1['batch_id'], a1['events'], cursor_before='0')
    batch2 = make_batch(a2['feed'], a2['epoch'], a2['batch_id'], a2['events'], cursor_before=batch1.cursor_after)
    batches_by_id = {batch1.batch_id: batch1, batch2.batch_id: batch2}
    pub_ids = {batch1.batch_id: 'rec-pub-1', batch2.batch_id: a2['publication_id']}

    class LocalEffects:
        def __init__(self, initial_state):
            self.state = initial_state
            self.fail_commit_for = None
            self.counts = Counter()
            self.acks = []

        @contextmanager
        def writer(self, stream, context):
            owner.check_context(context)
            yield

        def apply(self, stream, request, context):
            self.counts[(request['batch_id'], 'apply')] += 1
            batch = batches_by_id[request['batch_id']]
            self.state, steps = graph_sql_plan(self.state, batch, tables, materialized_at=CLOCK, schema_policy=admit)
            for step in steps:
                spark.sql(step['statement'], args=step['parameters']).collect()
            pub_id = pub_ids[batch.batch_id]
            row = dict(publication_id=pub_id, profile_version=corpus['tableProfile'],
                table_versions_json=json.dumps(owner.heads()),
                source_progress_json=json.dumps({batch.feed: {'epoch': batch.epoch, 'cursor': batch.cursor_after}}),
                schema_revisions_json=request['schema_revisions_json'],
                validation_report_json=json.dumps({'complete': True, 'request_digest': request['request_digest']}),
                recorded_at='1791478800000000')
            owner.rows[pub_id] = row
            return json.dumps(row, sort_keys=True, separators=(',', ':'))

        def recover_apply(self, stream, request, context):
            raise AssertionError('recover_apply should not run when already committing')

        def validate(self, stream, request, result, context):
            owner.check_context(context)
            return None

        def commit(self, stream, request, result, context):
            self.counts[(request['batch_id'], 'commit')] += 1
            if self.fail_commit_for == request['batch_id']:
                raise RuntimeError('Simulated crash before manifest insert')
            row = json.loads(result)
            committed = store.commit(row, context=context)
            return json.dumps(committed, sort_keys=True, separators=(',', ':'))

        def recover_commit(self, stream, request, result, context):
            self.counts[(request['batch_id'], 'recover_commit')] += 1
            row = json.loads(result)
            committed = store.commit(row, context=context)
            return json.dumps(committed, sort_keys=True, separators=(',', ':'))

        def acknowledge(self, stream, request, descriptor, context):
            self.counts[(request['batch_id'], 'acknowledge')] += 1
            self.acks.append((request['batch_id'], json.loads(descriptor)['publication_id']))
            return None

    revisions_json = '{"recovery-fixture":"fixture-schema-1"}'
    # Publish batch 1 cleanly to establish the prior committed publication rec-pub-1.
    state1, steps1 = graph_sql_plan(empty_state(), batch1, tables, materialized_at=CLOCK, schema_policy=admit)
    for step in steps1:
        spark.sql(step['statement'], args=step['parameters']).collect()
    row1 = dict(publication_id='rec-pub-1', profile_version=corpus['tableProfile'],
        table_versions_json=json.dumps(owner.heads()),
        source_progress_json=json.dumps({batch1.feed: {'epoch': batch1.epoch, 'cursor': batch1.cursor_after}}),
        schema_revisions_json=revisions_json,
        validation_report_json='{"complete":true}', recorded_at='1791478800000000')
    owner.rows['rec-pub-1'] = row1
    assert store.commit(row1, context=owner.context) == row1

    effects = LocalEffects(state1)
    # Interrupt batch 2 after data writes and committing phase, before manifest insert.
    manifest_ver_before = spark.sql(
        'DESCRIBE HISTORY ' + quote_table_identifier(manifest) + ' LIMIT 1').first().version
    effects.fail_commit_for = batch2.batch_id
    with pytest.raises(RuntimeError, match='Simulated crash before manifest insert'):
        publish_batch(DurablePublisher(attempt_store, effects), 'recovery-stream', batch2,
                      predecessor='rec-pub-1', schema_revisions_json=revisions_json, context=owner.context)

    # While interrupted: manifest is unchanged, rec-pub-2 is absent, rec-pub-1 remains visible, no ACK.
    assert spark.sql('DESCRIBE HISTORY ' + quote_table_identifier(manifest) + ' LIMIT 1').first().version == manifest_ver_before
    assert backend.descriptors(a2['publication_id']) == []
    assert lookup('rec-pub-1')['props_json'] == '{"23":"old"}'
    assert effects.counts[(batch2.batch_id, 'acknowledge')] == 0

    # Recover with a fresh DurablePublisher instance reading the Delta attempt table.
    effects.fail_commit_for = None
    descriptor_json = publish_batch(
        DurablePublisher(attempt_store, effects), 'recovery-stream', batch2,
        predecessor='rec-pub-1', schema_revisions_json=revisions_json, context=owner.context)
    committed = json.loads(descriptor_json)
    assert committed['publication_id'] == a2['publication_id']
    assert effects.counts[(batch2.batch_id, 'apply')] == case['expected']['applyCount']
    assert effects.counts[(batch2.batch_id, 'recover_commit')] == case['expected']['recoverCommitCount']
    assert effects.counts[(batch2.batch_id, 'acknowledge')] == case['expected']['acknowledgeCount']

    current, tombstones, history = read_snapshot_bags(
        spark, tables, json.loads(committed['table_versions_json']),
        sources={'recovery-fixture'}, feeds={'recovery-feed'})
    assert_bag(current, expected_current_rows(case['expected']['state']))
    assert_bag(tombstones, expected_tombstone_rows(case['expected']['state']))
    assert_bag(history, case['expected']['state']['whole_source_history'])
    assert lookup(a2['publication_id'])['props_json'] == '{"23":"new"}'


def test_native_source_gap_refused(native):
    """PUB-gap: a missing contiguous source batch refuses without advancing Delta state or progress."""
    spark = native['spark']
    tables, manifest = native['tables'], native['manifest']
    owner, executor = native['owner'], native['executor']
    store, backend = native['store'], native['backend']
    corpus = load_corpus()
    case = case_by_id(corpus['publicationCases'], 'PUB-gap')

    def admit(change):
        if change.state.schema_revision not in corpus['supportedRevisions']['gap-fixture']:
            raise PermissionError('Unsupported fixture revision')

    first_action, gap_action = case['actions']
    stream_lines = (
        batch_lines(first_action['batch_id'], first_action['events'])
        + batch_lines(gap_action['skipped_batch']['batch_id'], gap_action['skipped_batch']['events'])
        + batch_lines(gap_action['submitted_batch']['batch_id'], gap_action['submitted_batch']['events'])
    )
    b1, _b2_skipped, b3_after_gap = tuple(jsonl_batches(
        stream_lines, feed=first_action['feed'], epoch=first_action['epoch']))

    state, steps = graph_sql_plan(empty_state(), b1, tables, materialized_at=CLOCK, schema_policy=admit)
    for step in steps:
        spark.sql(step['statement'], args=step['parameters']).collect()
    row1 = dict(publication_id='gap-pub-1', profile_version=corpus['tableProfile'],
        table_versions_json=json.dumps(owner.heads()),
        source_progress_json=json.dumps({b1.feed: {'epoch': b1.epoch, 'cursor': b1.cursor_after}}),
        schema_revisions_json='{"gap-fixture":"fixture-schema-1"}',
        validation_report_json='{"complete":true}', recorded_at='1791478800000000')
    owner.rows['gap-pub-1'] = row1
    assert store.commit(row1, context=owner.context) == row1

    heads_before = owner.heads()
    manifest_before = spark.sql(
        'DESCRIBE HISTORY ' + quote_table_identifier(manifest) + ' LIMIT 1').first().version

    # Submitting batch 3 directly after batch 1 (skipping batch 2) refuses on JSONL byte-cursor gap.
    err = case['expected']['error']
    with pytest.raises(EXCEPTIONS[err['exception']], match=err['match']):
        recover_whole_entity_state(
            [batch_row(b3_after_gap)],
            prior=state,
            feed=b1.feed,
            epoch=b1.epoch,
            cursor_before=b1.cursor_after,
            cursor_after=b3_after_gap.cursor_after,
            schema_policy=admit,
        )

    # Submitting outbox position 2->3 directly after position 1 refuses on outbox group-position gap.
    outbox_batch3 = make_batch(gap_action['feed'], gap_action['epoch'],
                               gap_action['submitted_batch']['batch_id'],
                               gap_action['submitted_batch']['events'], cursor_before='0')
    raw3 = outbox_batch3.begin + b''.join(r.raw for r in outbox_batch3.records) + outbox_batch3.commit
    tx3 = OutboxTransaction('ashlar-postgresql-outbox/0.1', gap_action['feed'], gap_action['epoch'],
                            '2', '3', hashlib.sha256(raw3).hexdigest(), outbox_batch3)
    outbox_err = case['expected']['outboxError']
    with pytest.raises(EXCEPTIONS[outbox_err['exception']], match=outbox_err['match']):
        apply_outbox_transactions([tx3], prior=state, feed=gap_action['feed'], epoch=gap_action['epoch'],
                                  after='1', expected_position='3', schema_policy=admit)

    assert owner.heads() == heads_before
    assert spark.sql('DESCRIBE HISTORY ' + quote_table_identifier(manifest) + ' LIMIT 1').first().version == manifest_before
    current, tombstones, history = read_snapshot_bags(
        spark, tables, json.loads(row1['table_versions_json']),
        sources={'gap-fixture'}, feeds={'gap-feed'})
    assert_bag(current, expected_current_rows(case['expected']['state']))
    assert_bag(tombstones, expected_tombstone_rows(case['expected']['state']))
    assert_bag(history, case['expected']['state']['whole_source_history'])
    singleton = read_singleton(executor, backend, owner, owner.vector('gap-pub-1'), owner,
        publication_id='gap-pub-1', table=tables['object_current'], kind='object',
        source='gap-fixture', type_id=1, entity_id=1, context=owner.context,
        supported_profiles=[corpus['tableProfile']],
        supported_revisions={'gap-fixture': corpus['supportedRevisions']['gap-fixture']})
    assert singleton['entity_version'] == '1' and singleton['props_json'] == '{"23":"first"}'


def test_native_two_independent_feeds(native):
    """PUB-independent-feeds: two feeds with overlapping local IDs keep distinct entities and progress."""
    spark = native['spark']
    tables = native['tables']
    owner, executor = native['owner'], native['executor']
    store, backend = native['store'], native['backend']
    corpus = load_corpus()
    case = case_by_id(corpus['publicationCases'], 'PUB-independent-feeds')

    feed_authority = {
        'feed-a': ('source-a', 'rev-a-1'),
        'feed-b': ('source-b', 'rev-b-1'),
    }

    def admit(change):
        allowed = feed_authority.get(change.feed)
        if allowed is None or change.state.key.source != allowed[0]:
            raise PermissionError('Source authority mismatch')
        if change.state.schema_revision != allowed[1]:
            raise PermissionError('Unsupported fixture revision')

    state = empty_state()
    progress = {}
    revisions = {}
    for action in case['actions']:
        batch = make_batch(action['feed'], action['epoch'], action['batch_id'], action['events'])
        state, steps = graph_sql_plan(state, batch, tables, materialized_at=CLOCK, schema_policy=admit)
        for step in steps:
            spark.sql(step['statement'], args=step['parameters']).collect()
        progress[batch.feed] = {'epoch': batch.epoch, 'cursor': batch.cursor_after}
        source_name, schema_rev = feed_authority[batch.feed]
        revisions[source_name] = schema_rev

    final_row = dict(publication_id='feeds-pub-2', profile_version=corpus['tableProfile'],
        table_versions_json=json.dumps(owner.heads()),
        source_progress_json=json.dumps(progress),
        schema_revisions_json=json.dumps(revisions),
        validation_report_json='{"complete":true}', recorded_at='1791478800000000')
    owner.rows['feeds-pub-2'] = final_row
    assert store.commit(final_row, context=owner.context) == final_row

    final_progress = json.loads(final_row['source_progress_json'])
    assert {feed: entry['epoch'] for feed, entry in final_progress.items()} == case['expected']['feeds']
    assert json.loads(final_row['schema_revisions_json']) == case['expected']['schema_revisions']

    current, tombstones, history = read_snapshot_bags(
        spark, tables, json.loads(final_row['table_versions_json']),
        sources={'source-a', 'source-b'}, feeds={'feed-a', 'feed-b'})
    assert_bag(current, expected_current_rows(case['expected']['state']))
    assert_bag(tombstones, expected_tombstone_rows(case['expected']['state']))
    assert_bag(history, case['expected']['state']['whole_source_history'])

    supported_revisions = {src: [rev] for src, rev in case['expected']['schema_revisions'].items()}
    row_a = read_singleton(executor, backend, owner, owner.vector('feeds-pub-2'), owner,
        publication_id='feeds-pub-2', table=tables['object_current'], kind='object',
        source='source-a', type_id=1, entity_id=1, context=owner.context,
        supported_profiles=[corpus['tableProfile']], supported_revisions=supported_revisions)
    row_b = read_singleton(executor, backend, owner, owner.vector('feeds-pub-2'), owner,
        publication_id='feeds-pub-2', table=tables['object_current'], kind='object',
        source='source-b', type_id=1, entity_id=1, context=owner.context,
        supported_profiles=[corpus['tableProfile']], supported_revisions=supported_revisions)
    assert row_a['props_json'] == '{"23":"from-a"}' and row_a['source_feed'] == 'feed-a'
    assert row_b['props_json'] == '{"23":"from-b"}' and row_b['source_feed'] == 'feed-b'


def _plain(value):
    if isinstance(value, (tuple, list)):
        return [_plain(item) for item in value]
    if hasattr(value, 'items'):
        return {k: _plain(v) for k, v in value.items()}
    return value


def _events_from_publication(pub):
    events = []
    for obj in pub['object_current']:
        events.append({
            'kind': 'event',
            'source_profile': 'ashlar-whole-entity/0.1',
            'source_system': obj['source_system'],
            'schema_revision': obj['schema_revision'],
            'delivery_id': obj['source_delivery_id'],
            'entity_kind': 'object',
            'type_id': str(obj['type_id']),
            'id': str(obj['id']),
            'entity_version': str(obj['entity_version']),
            'operation': 'create',
            'props_json': obj['props_json'],
            'retained_json': obj['retained_json'],
        })
    for edge in pub['edge_current']:
        events.append({
            'kind': 'event',
            'source_profile': 'ashlar-whole-entity/0.1',
            'source_system': edge['source_system'],
            'schema_revision': edge['schema_revision'],
            'delivery_id': edge['source_delivery_id'],
            'entity_kind': 'edge',
            'type_id': str(edge['rel_type_id']),
            'id': str(edge['id']),
            'entity_version': str(edge['entity_version']),
            'operation': 'create',
            'props_json': edge['props_json'],
            'retained_json': edge['retained_json'],
            'endpoints': [
                {'type_id': str(edge['source_type']), 'id': str(edge['source_id'])},
                {'type_id': str(edge['target_type']), 'id': str(edge['target_id'])},
            ],
        })
    return events


def test_native_bounded_traversal(native, tmp_path):
    """READ-isolated-out, READ-two-hop, READ-parallel, READ-cycle on real local Delta."""
    spark = native['spark']
    corpus = load_corpus()
    pub = corpus['publications']['graph']
    pub_id = pub['publication_id']
    read_cases = {c['id']: c for c in corpus['readCases']}

    namespace = 'native_graph_conformance'
    install_root = tmp_path / 'graph-installation'
    install_root.mkdir(parents=True, exist_ok=True)
    spark.sql('CREATE DATABASE ' + namespace).collect()
    try:
        columns = fixture_columns(ROOT)
        tables = {role: 'spark_catalog.' + namespace + '.' + role for role in columns}
        manifest = 'spark_catalog.' + namespace + '.manifest'
        baseline = (ROOT / 'sql/ashlar-delta-v03/01-baseline.sql').read_text()
        for role, source_name in BASELINE_TABLES:
            qualified = manifest if role == 'manifest' else tables[role]
            create_baseline_table(spark, qualified, baseline, source_name,
                                  str(install_root / role), prove_refusals=False)
        history_table = tables['whole_source_history']
        spark.sql(
            'CREATE TABLE ' + quote_table_identifier(history_table) + ' ('
            + ','.join(col + ' ' + kind for col, kind in columns['whole_source_history'])
            + ") USING DELTA LOCATION '" + str(install_root / 'whole_source_history') + "'"
        ).collect()

        owner = LocalFixtureCustody(spark, install_root, tables)
        executor = SparkExecutor(spark)
        manifest_uuid = spark.sql('DESCRIBE DETAIL ' + quote_table_identifier(manifest)).first().id
        store = DeltaManifestStore(executor, owner, manifest, manifest_uuid)
        schemas = {tables[r]: columns[r] for r in columns}
        backend = NativeBackend(executor, owner, manifest, manifest_uuid, schemas)

        def admit(change):
            if change.feed != 'native-feed' or change.state.key.source != 'whole-fixture':
                raise PermissionError('Source authority mismatch')
            if change.state.schema_revision not in corpus['supportedRevisions']['whole-fixture']:
                raise PermissionError('Unsupported fixture revision')

        events = _events_from_publication(pub)
        batch = make_batch('native-feed', 'epoch-1', 'graph-1', events)
        state, steps = graph_sql_plan(empty_state(), batch, tables, materialized_at=CLOCK, schema_policy=admit)
        for step in steps:
            spark.sql(step['statement'], args=step['parameters']).collect()

        row = dict(
            publication_id=pub_id,
            profile_version=pub['profile_version'],
            table_versions_json=json.dumps(owner.heads()),
            source_progress_json=json.dumps(pub['source_progress']),
            schema_revisions_json=json.dumps(pub['schema_revisions']),
            validation_report_json='{"complete":true}',
            recorded_at=pub['recorded_at'],
        )
        owner.expected_by_pub[pub_id] = pub
        owner.batches_by_pub[pub_id] = (batch,)
        owner.rows[pub_id] = row
        assert store.commit(row, context=owner.context) == row

        supported_revisions = {'whole-fixture': corpus['supportedRevisions']['whole-fixture']}

        def traverse(target_pub, start, trav_steps, mode, *, limit=100, work_limit=1000, context=None):
            return read_traverse(
                executor, backend, owner, owner.vector(target_pub), owner,
                publication_id=target_pub,
                object_table=tables['object_current'],
                edge_table=tables['edge_current'],
                source=start['source_system'],
                start_type_id=start['type_id'],
                start_id=start['id'],
                steps=trav_steps,
                mode=mode,
                limit=limit,
                work_limit=work_limit,
                context=owner.context if context is None else context,
                supported_profiles=[corpus['tableProfile']],
                supported_revisions=supported_revisions,
            )

        # Drive all four conformance traversal cases directly from consumer-conformance.json.
        for case_id in ('READ-isolated-out', 'READ-two-hop', 'READ-parallel', 'READ-cycle'):
            case = read_cases[case_id]
            assert case['publication'] == 'graph'
            req = case['request']
            result = traverse(
                pub_id,
                req['args']['start'],
                req['args']['steps'],
                req['args']['mode'],
                limit=req['limit'],
                work_limit=req['workLimit'],
            )
            expected = case['expected']
            assert result.status == expected['status'], case_id
            assert result.code == expected.get('code'), case_id
            assert result.complete is expected['complete'], case_id
            assert result.publication_id == expected['publication_id'], case_id
            assert _plain(result.source_progress) == expected['source_progress'], case_id
            assert _plain(result.rows) == expected['rows'], case_id

        # READ-cycle in edge-sequence (paths) mode returns both depth-2 cyclic paths.
        cycle_req = read_cases['READ-cycle']['request']
        cycle_paths = traverse(
            pub_id, cycle_req['args']['start'], cycle_req['args']['steps'], 'paths',
            limit=cycle_req['limit'], work_limit=cycle_req['workLimit'],
        )
        assert cycle_paths.status == 'ok' and cycle_paths.complete is True
        a1_id = {'source_system': 'whole-fixture', 'entity_kind': 'object', 'type_id': 1, 'id': 1}
        b1_id = {'source_system': 'whole-fixture', 'entity_kind': 'object', 'type_id': 2, 'id': 1}
        assert _plain(cycle_paths.rows) == [
            {
                'nodes': [a1_id, b1_id, a1_id],
                'edges': [
                    {'source_system': 'whole-fixture', 'entity_kind': 'edge', 'type_id': 11, 'id': 1},
                    {'source_system': 'whole-fixture', 'entity_kind': 'edge', 'type_id': 13, 'id': 5},
                ],
            },
            {
                'nodes': [a1_id, b1_id, a1_id],
                'edges': [
                    {'source_system': 'whole-fixture', 'entity_kind': 'edge', 'type_id': 11, 'id': 2},
                    {'source_system': 'whole-fixture', 'entity_kind': 'edge', 'type_id': 13, 'id': 5},
                ],
            },
        ]

        # Incoming two-hop traversal from C1 (3, 1) reverses direction cleanly.
        c1 = {'source_system': 'whole-fixture', 'entity_kind': 'object', 'type_id': 3, 'id': 1}
        in_steps = [{'rel_type_id': 12, 'direction': 'in'}, {'rel_type_id': 11, 'direction': 'in'}]
        in_nodes = traverse(pub_id, c1, in_steps, 'nodes')
        assert in_nodes.status == 'ok' and in_nodes.complete is True
        assert _plain(in_nodes.rows) == [a1_id]
        in_paths = traverse(pub_id, c1, in_steps, 'paths')
        assert [[(e['type_id'], e['id']) for e in p['edges']] for p in in_paths.rows] == [
            [(12, 3), (11, 1)],
            [(12, 3), (11, 2)],
        ]

        # Absent start node returns ok/empty; unauthorized context refuses before SQL.
        absent = {'source_system': 'whole-fixture', 'entity_kind': 'object', 'type_id': 1, 'id': 999}
        absent_res = traverse(pub_id, absent, [{'rel_type_id': 11, 'direction': 'out'}], 'nodes')
        assert absent_res.status == 'ok' and absent_res.complete is True and absent_res.rows == ()

        a1 = read_cases['READ-two-hop']['request']['args']['start']
        two_hop_steps = read_cases['READ-two-hop']['request']['args']['steps']
        calls_before = len(executor.calls)
        with pytest.raises(PermissionError, match='Denied'):
            traverse(pub_id, a1, two_hop_steps, 'nodes', context=object())
        assert len(executor.calls) == calls_before

        # Result and work caps return explicit incomplete outcomes.
        capped = traverse(pub_id, a1, two_hop_steps, 'nodes', limit=1)
        assert capped.status == 'incomplete' and capped.code == 'RESULT_LIMIT' and capped.complete is False
        assert _plain(capped.rows) == [read_cases['READ-two-hop']['expected']['rows'][0]]

        work_capped = traverse(pub_id, a1, two_hop_steps, 'nodes', work_limit=1)
        assert work_capped.status == 'incomplete' and work_capped.code == 'WORK_LIMIT'
        assert work_capped.complete is False and work_capped.rows == ()

        # US-003-AC1 exclusion: publish unrelated A2 (1,2) -> B2 (2,2) -> C3 (3,3) into Delta
        # and assert READ-two-hop / READ-parallel from A1 exclude C3 while A2 reaches C3.
        unrelated_events = [
            {
                'kind': 'event',
                'source_profile': 'ashlar-whole-entity/0.1',
                'source_system': 'whole-fixture',
                'schema_revision': 'fixture-schema-1',
                'delivery_id': 'graph-a2-1',
                'entity_kind': 'object',
                'type_id': '1',
                'id': '2',
                'entity_version': '1',
                'operation': 'create',
                'props_json': '{"23":"other"}',
                'retained_json': '{}',
            },
            {
                'kind': 'event',
                'source_profile': 'ashlar-whole-entity/0.1',
                'source_system': 'whole-fixture',
                'schema_revision': 'fixture-schema-1',
                'delivery_id': 'graph-b2-1',
                'entity_kind': 'object',
                'type_id': '2',
                'id': '2',
                'entity_version': '1',
                'operation': 'create',
                'props_json': '{"23":"other-bridge"}',
                'retained_json': '{}',
            },
            {
                'kind': 'event',
                'source_profile': 'ashlar-whole-entity/0.1',
                'source_system': 'whole-fixture',
                'schema_revision': 'fixture-schema-1',
                'delivery_id': 'graph-c3-1',
                'entity_kind': 'object',
                'type_id': '3',
                'id': '3',
                'entity_version': '1',
                'operation': 'create',
                'props_json': '{"23":"z"}',
                'retained_json': '{}',
            },
            {
                'kind': 'event',
                'source_profile': 'ashlar-whole-entity/0.1',
                'source_system': 'whole-fixture',
                'schema_revision': 'fixture-schema-1',
                'delivery_id': 'graph-e6-1',
                'entity_kind': 'edge',
                'type_id': '11',
                'id': '6',
                'entity_version': '1',
                'operation': 'create',
                'props_json': '{}',
                'retained_json': '{}',
                'endpoints': [{'type_id': '1', 'id': '2'}, {'type_id': '2', 'id': '2'}],
            },
            {
                'kind': 'event',
                'source_profile': 'ashlar-whole-entity/0.1',
                'source_system': 'whole-fixture',
                'schema_revision': 'fixture-schema-1',
                'delivery_id': 'graph-e7-1',
                'entity_kind': 'edge',
                'type_id': '12',
                'id': '7',
                'entity_version': '1',
                'operation': 'create',
                'props_json': '{}',
                'retained_json': '{}',
                'endpoints': [{'type_id': '2', 'id': '2'}, {'type_id': '3', 'id': '3'}],
            },
        ]
        batch2 = make_batch('native-feed', 'epoch-1', 'graph-2', unrelated_events, cursor_before=batch.cursor_after)
        state2, steps2 = graph_sql_plan(state, batch2, tables, materialized_at=CLOCK, schema_policy=admit)
        for step in steps2:
            spark.sql(step['statement'], args=step['parameters']).collect()
        pub2_id = 'native-graph-2'
        row2 = dict(
            publication_id=pub2_id,
            profile_version=pub['profile_version'],
            table_versions_json=json.dumps(owner.heads()),
            source_progress_json=json.dumps({'native-feed': {'epoch': 'epoch-1', 'position': '3'}}),
            schema_revisions_json=json.dumps(pub['schema_revisions']),
            validation_report_json='{"complete":true}',
            recorded_at=pub['recorded_at'],
        )
        owner.rows[pub2_id] = row2
        assert store.commit(row2, context=owner.context) == row2

        a2 = {'source_system': 'whole-fixture', 'entity_kind': 'object', 'type_id': 1, 'id': 2}
        a2_res = traverse(pub2_id, a2, two_hop_steps, 'nodes')
        assert a2_res.status == 'ok' and a2_res.complete is True
        assert _plain(a2_res.rows) == [
            {'source_system': 'whole-fixture', 'entity_kind': 'object', 'type_id': 3, 'id': 3},
        ]
        a1_with_unrelated = traverse(pub2_id, a1, two_hop_steps, 'nodes')
        assert _plain(a1_with_unrelated.rows) == read_cases['READ-two-hop']['expected']['rows']
        a1_paths_with_unrelated = traverse(pub2_id, a1, two_hop_steps, 'paths')
        assert _plain(a1_paths_with_unrelated.rows) == read_cases['READ-parallel']['expected']['rows']

        # Deleted terminal node (C2 + incident edge 12/4) and deleted start node (A2 + incident edge 11/6),
        # plus pinned snapshot isolation against native-graph-1 and native-graph-2.
        delete_events = [
            {
                'kind': 'event',
                'source_profile': 'ashlar-whole-entity/0.1',
                'source_system': 'whole-fixture',
                'schema_revision': 'fixture-schema-1',
                'delivery_id': 'graph-e4-2',
                'entity_kind': 'edge',
                'type_id': '12',
                'id': '4',
                'entity_version': '2',
                'operation': 'delete',
                'props_json': '{}',
                'retained_json': '{}',
                'endpoints': [{'type_id': '2', 'id': '1'}, {'type_id': '3', 'id': '2'}],
            },
            {
                'kind': 'event',
                'source_profile': 'ashlar-whole-entity/0.1',
                'source_system': 'whole-fixture',
                'schema_revision': 'fixture-schema-1',
                'delivery_id': 'graph-c2-2',
                'entity_kind': 'object',
                'type_id': '3',
                'id': '2',
                'entity_version': '2',
                'operation': 'delete',
                'props_json': '{"23":"y"}',
                'retained_json': '{}',
            },
            {
                'kind': 'event',
                'source_profile': 'ashlar-whole-entity/0.1',
                'source_system': 'whole-fixture',
                'schema_revision': 'fixture-schema-1',
                'delivery_id': 'graph-e6-2',
                'entity_kind': 'edge',
                'type_id': '11',
                'id': '6',
                'entity_version': '2',
                'operation': 'delete',
                'props_json': '{}',
                'retained_json': '{}',
                'endpoints': [{'type_id': '1', 'id': '2'}, {'type_id': '2', 'id': '2'}],
            },
            {
                'kind': 'event',
                'source_profile': 'ashlar-whole-entity/0.1',
                'source_system': 'whole-fixture',
                'schema_revision': 'fixture-schema-1',
                'delivery_id': 'graph-a2-2',
                'entity_kind': 'object',
                'type_id': '1',
                'id': '2',
                'entity_version': '2',
                'operation': 'delete',
                'props_json': '{"23":"other"}',
                'retained_json': '{}',
            },
        ]
        batch3 = make_batch('native-feed', 'epoch-1', 'graph-3', delete_events, cursor_before=batch2.cursor_after)
        _state3, steps3 = graph_sql_plan(state2, batch3, tables, materialized_at=CLOCK, schema_policy=admit)
        for step in steps3:
            spark.sql(step['statement'], args=step['parameters']).collect()
        pub3_id = 'native-graph-3'
        row3 = dict(
            publication_id=pub3_id,
            profile_version=pub['profile_version'],
            table_versions_json=json.dumps(owner.heads()),
            source_progress_json=json.dumps({'native-feed': {'epoch': 'epoch-1', 'position': '4'}}),
            schema_revisions_json=json.dumps(pub['schema_revisions']),
            validation_report_json='{"complete":true}',
            recorded_at=pub['recorded_at'],
        )
        owner.rows[pub3_id] = row3
        assert store.commit(row3, context=owner.context) == row3

        # Deleted terminal node C2 is absent from both nodes and paths modes.
        after_terminal_delete = traverse(pub3_id, a1, two_hop_steps, 'nodes')
        assert _plain(after_terminal_delete.rows) == [
            {'source_system': 'whole-fixture', 'entity_kind': 'object', 'type_id': 3, 'id': 1},
        ]
        after_terminal_delete_paths = traverse(pub3_id, a1, two_hop_steps, 'paths')
        assert [[(e['type_id'], e['id']) for e in p['edges']] for p in after_terminal_delete_paths.rows] == [
            [(11, 1), (12, 3)],
            [(11, 2), (12, 3)],
        ]

        # Deleted start node A2 returns ok/empty on native-graph-3.
        deleted_start_res = traverse(pub3_id, a2, two_hop_steps, 'nodes')
        assert deleted_start_res.status == 'ok' and deleted_start_res.complete is True
        assert deleted_start_res.rows == ()

        # Pinned reads on earlier publications remain isolated.
        pinned_pub1 = traverse(pub_id, a1, two_hop_steps, 'nodes')
        assert _plain(pinned_pub1.rows) == read_cases['READ-two-hop']['expected']['rows']
        pinned_pub2 = traverse(pub2_id, a2, two_hop_steps, 'nodes')
        assert _plain(pinned_pub2.rows) == [
            {'source_system': 'whole-fixture', 'entity_kind': 'object', 'type_id': 3, 'id': 3},
        ]
    finally:
        spark.sql('DROP DATABASE IF EXISTS ' + namespace + ' CASCADE').collect()


def _event_from_history_entry(entry):
    ident = entry['identity']
    event = {
        'kind': 'event',
        'source_profile': 'ashlar-whole-entity/0.1',
        'source_system': ident['source_system'],
        'schema_revision': entry['schema_revision'],
        'delivery_id': entry['delivery_id'],
        'entity_kind': ident['entity_kind'],
        'type_id': str(ident['type_id']),
        'id': str(ident['id']),
        'entity_version': str(entry['entity_version']),
        'operation': entry['operation'],
        'props_json': entry['props_json'],
        'retained_json': entry['retained_json'],
    }
    if ident['entity_kind'] == 'edge':
        event['endpoints'] = [
            {'type_id': str(ep['type_id']), 'id': str(ep['id'])}
            for ep in entry['endpoints']
        ]
    return event


def test_native_history_changes_and_stale_bootstrap(native, tmp_path):
    """READ-history, READ-changes, READ-expired and PUB-bootstrap-stale on real local Delta."""
    spark = native['spark']
    corpus = load_corpus()
    pub = corpus['publications']['history']
    pub_id = pub['publication_id']
    pub_cases = {c['id']: c for c in corpus['publicationCases']}
    read_cases = {c['id']: c for c in corpus['readCases']}

    namespace = 'native_history_conformance'
    install_root = tmp_path / 'history-installation'
    install_root.mkdir(parents=True, exist_ok=True)
    spark.sql('CREATE DATABASE ' + namespace).collect()
    try:
        columns = fixture_columns(ROOT)
        tables = {role: 'spark_catalog.' + namespace + '.' + role for role in columns}
        manifest = 'spark_catalog.' + namespace + '.manifest'
        baseline = (ROOT / 'sql/ashlar-delta-v03/01-baseline.sql').read_text()
        for role, source_name in BASELINE_TABLES:
            qualified = manifest if role == 'manifest' else tables[role]
            create_baseline_table(spark, qualified, baseline, source_name,
                                  str(install_root / role), prove_refusals=False)
        history_table = tables['whole_source_history']
        spark.sql(
            'CREATE TABLE ' + quote_table_identifier(history_table) + ' ('
            + ','.join(col + ' ' + kind for col, kind in columns['whole_source_history'])
            + ") USING DELTA LOCATION '" + str(install_root / 'whole_source_history') + "'"
        ).collect()

        owner = LocalFixtureCustody(spark, install_root, tables)
        executor = SparkExecutor(spark)
        manifest_uuid = spark.sql('DESCRIBE DETAIL ' + quote_table_identifier(manifest)).first().id
        store = DeltaManifestStore(executor, owner, manifest, manifest_uuid)
        schemas = {tables[r]: columns[r] for r in columns}
        backend = NativeBackend(executor, owner, manifest, manifest_uuid, schemas)

        def admit(change):
            if change.feed != 'native-feed' or change.state.key.source != 'whole-fixture':
                raise PermissionError('Source authority mismatch')
            if change.state.schema_revision not in corpus['supportedRevisions']['whole-fixture']:
                raise PermissionError('Unsupported fixture revision')

        # Build the native-history-3 publication from its three contiguous lifecycle events
        # (create v1 at pos 1, replace v2 at pos 2, delete v3 at pos 3).
        state = empty_state()
        cursor = '0'
        applied_batches = []
        for ordinal, entry in enumerate(pub['whole_source_history'], start=1):
            batch = make_batch(
                entry['feed'], entry['epoch'], 'hist-batch-' + str(ordinal),
                [_event_from_history_entry(entry)], cursor_before=cursor,
            )
            cursor = batch.cursor_after
            applied_batches.append(batch)
            state, steps = graph_sql_plan(
                state, batch, tables, materialized_at=CLOCK,
                schema_policy=admit, source_position=entry['position'],
            )
            for step in steps:
                spark.sql(step['statement'], args=step['parameters']).collect()

        retention_zero = {'native-feed': {'epoch': 'epoch-1', 'earliest_after': '0'}}
        row = dict(
            publication_id=pub_id,
            profile_version=pub['profile_version'],
            table_versions_json=json.dumps(owner.heads()),
            source_progress_json=json.dumps(pub['source_progress']),
            schema_revisions_json=json.dumps(pub['schema_revisions']),
            validation_report_json=json.dumps({'complete': True, 'feed_retention': retention_zero}),
            recorded_at=pub['recorded_at'],
        )
        owner.expected_by_pub[pub_id] = pub
        owner.batches_by_pub[pub_id] = tuple(applied_batches)
        owner.rows[pub_id] = row
        assert store.commit(row, context=owner.context) == row

        supported_revisions = {'whole-fixture': corpus['supportedRevisions']['whole-fixture']}

        class _PolicyWrapper:
            def __init__(self, *, earliest_after=None):
                self.earliest_after = earliest_after
                self.authorized = []

            def bind_descriptor(self, descriptor, vector, context):
                return owner.bind_descriptor(descriptor, vector, context)

            def authorize_row(self, descriptor, table, rec, context):
                owner.authorize_row(descriptor, table, rec, context)
                self.authorized.append((table, dict(rec) if rec is not None else None))

            def feed_earliest_after(self, descriptor, feed, epoch, context):
                return self.earliest_after

        # 1. READ-history directly from consumer-conformance.json.
        hist_case = read_cases['READ-history']
        assert hist_case['publication'] == 'history'
        hist_req = hist_case['request']
        hist_ident = hist_req['args']['identity']
        hist_policy = _PolicyWrapper()
        hist_res = read_history(
            executor, backend, owner, owner.vector(pub_id), hist_policy,
            publication_id=pub_id,
            history_table=history_table,
            source=hist_ident['source_system'],
            kind=hist_ident['entity_kind'],
            type_id=hist_ident['type_id'],
            entity_id=hist_ident['id'],
            entity_version=hist_req['args']['entity_version'],
            limit=hist_req['limit'],
            work_limit=hist_req['workLimit'],
            context=owner.context,
            supported_profiles=[corpus['tableProfile']],
            supported_revisions=supported_revisions,
        )
        hist_expected = hist_case['expected']
        assert hist_res.status == hist_expected['status']
        assert hist_res.code == hist_expected.get('code')
        assert hist_res.complete is hist_expected['complete']
        assert hist_res.publication_id == hist_expected['publication_id']
        assert _plain(hist_res.source_progress) == hist_expected['source_progress']
        assert _plain(hist_res.rows) == hist_expected['rows']
        assert len(hist_policy.authorized) == 1

        # 2. READ-changes directly from consumer-conformance.json.
        changes_case = read_cases['READ-changes']
        assert changes_case['publication'] == 'history'
        changes_req = changes_case['request']
        changes_policy = _PolicyWrapper()
        changes_res = read_changes(
            executor, backend, owner, owner.vector(pub_id), changes_policy,
            publication_id=pub_id,
            history_table=history_table,
            feed=changes_req['args']['feed'],
            epoch=changes_req['args']['epoch'],
            after=changes_req['args']['after'],
            limit=changes_req['limit'],
            work_limit=changes_req['workLimit'],
            context=owner.context,
            supported_profiles=[corpus['tableProfile']],
            supported_revisions=supported_revisions,
        )
        changes_expected = changes_case['expected']
        assert changes_res.status == changes_expected['status']
        assert changes_res.code == changes_expected.get('code')
        assert changes_res.complete is changes_expected['complete']
        assert changes_res.publication_id == changes_expected['publication_id']
        assert _plain(changes_res.source_progress) == changes_expected['source_progress']
        assert _plain(changes_res.rows) == changes_expected['rows']
        assert len(changes_policy.authorized) == 2

        # 3. READ-expired directly from consumer-conformance.json (setup override without
        # mutating native-history-3).
        expired_case = read_cases['READ-expired']
        assert expired_case['publication'] == 'history'
        expired_req = expired_case['request']
        expired_res = read_changes(
            executor, backend, owner, owner.vector(pub_id),
            _PolicyWrapper(earliest_after=expired_case['setup']['earliestAfter']),
            publication_id=pub_id,
            history_table=history_table,
            feed=expired_req['args']['feed'],
            epoch=expired_req['args']['epoch'],
            after=expired_req['args']['after'],
            limit=expired_req['limit'],
            work_limit=expired_req['workLimit'],
            context=owner.context,
            supported_profiles=[corpus['tableProfile']],
            supported_revisions=supported_revisions,
        )
        expired_expected = expired_case['expected']
        assert expired_res.status == expired_expected['status']
        assert expired_res.code == expired_expected['code']
        assert expired_res.complete is expired_expected['complete']
        assert expired_res.publication_id == expired_expected['publication_id']
        assert _plain(expired_res.source_progress) == expired_expected['source_progress']
        assert _plain(expired_res.rows) == expired_expected['rows']

        # Also prove manifest-recorded per-feed earliest_after='1' enforces HISTORY_EXPIRED
        # directly on Delta without any policy override.
        bounded_pub_id = 'native-history-3-bounded'
        retention_one = {'native-feed': {'epoch': 'epoch-1', 'earliest_after': '1'}}
        bounded_row = dict(
            row,
            publication_id=bounded_pub_id,
            validation_report_json=json.dumps({'complete': True, 'feed_retention': retention_one}),
        )
        owner.rows[bounded_pub_id] = bounded_row
        assert store.commit(bounded_row, context=owner.context) == bounded_row

        manifest_expired = read_changes(
            executor, backend, owner, owner.vector(bounded_pub_id), _PolicyWrapper(),
            publication_id=bounded_pub_id, history_table=history_table,
            feed='native-feed', epoch='epoch-1', after='0',
            context=owner.context, supported_profiles=[corpus['tableProfile']],
            supported_revisions=supported_revisions,
        )
        assert (manifest_expired.status, manifest_expired.code, manifest_expired.complete, manifest_expired.rows) == (
            'recovery_required', 'HISTORY_EXPIRED', False, (),
        )

        # 4. PUB-bootstrap-stale directly from consumer-conformance.json.
        stale_case = pub_cases['PUB-bootstrap-stale']
        assert stale_case['initialPublication'] == 'history'
        stale_snapshot = stale_case['actions'][0]['snapshot']
        with pytest.raises(BootstrapError) as exc_info:
            bootstrap_sql_plan(
                state,
                stale_snapshot,
                tables,
                prior_progress=pub['source_progress'],
                prior_retention=retention_one,
                materialized_at=CLOCK,
                schema_policy=admit,
            )
        assert exc_info.value.code == stale_case['expected']['error']['code']
        current_bag, tomb_bag, hist_bag = read_snapshot_bags(
            spark, tables, json.loads(row['table_versions_json']),
            sources={'whole-fixture'}, feeds={'native-feed'},
        )
        assert_bag(current_bag, expected_current_rows(pub))
        assert_bag(tomb_bag, expected_tombstone_rows(pub))
        assert_bag(hist_bag, [e['delivery_id'] for e in pub['whole_source_history']])

        # 5. Pinned-version isolation on Delta: append batch 4 (position '4', object (1, 4) v1)
        # after native-history-3, then verify reads pinned to native-history-3 ignore the newer
        # Delta version while reads pinned to native-history-4 observe position '4'.
        post_pin_event = {
            'kind': 'event',
            'source_profile': 'ashlar-whole-entity/0.1',
            'source_system': 'whole-fixture',
            'schema_revision': 'fixture-schema-1',
            'delivery_id': 'hist-4-1',
            'entity_kind': 'object',
            'type_id': '1',
            'id': '4',
            'entity_version': '1',
            'operation': 'create',
            'props_json': '{"23":"post-pin"}',
            'retained_json': '{}',
        }
        batch4 = make_batch('native-feed', 'epoch-1', 'hist-batch-4', [post_pin_event], cursor_before=cursor)
        state4, steps4 = graph_sql_plan(
            state, batch4, tables, materialized_at=CLOCK,
            schema_policy=admit, source_position='4',
        )
        for step in steps4:
            spark.sql(step['statement'], args=step['parameters']).collect()
        pub4_id = 'native-history-4'
        row4 = dict(
            publication_id=pub4_id,
            profile_version=pub['profile_version'],
            table_versions_json=json.dumps(owner.heads()),
            source_progress_json=json.dumps({'native-feed': {'epoch': 'epoch-1', 'position': '4'}}),
            schema_revisions_json=json.dumps(pub['schema_revisions']),
            validation_report_json=json.dumps({'complete': True, 'feed_retention': retention_zero}),
            recorded_at=pub['recorded_at'],
        )
        owner.rows[pub4_id] = row4
        assert store.commit(row4, context=owner.context) == row4

        # Pinned to native-history-3: object (1, 4) v1 is absent and changes stop at position '3'.
        pinned_hist_absent = read_history(
            executor, backend, owner, owner.vector(pub_id), _PolicyWrapper(),
            publication_id=pub_id, history_table=history_table,
            source='whole-fixture', kind='object', type_id=1, entity_id=4, entity_version=1,
            context=owner.context, supported_profiles=[corpus['tableProfile']],
            supported_revisions=supported_revisions,
        )
        assert (pinned_hist_absent.status, pinned_hist_absent.complete, pinned_hist_absent.rows) == ('ok', True, ())
        pinned_changes = read_changes(
            executor, backend, owner, owner.vector(pub_id), _PolicyWrapper(),
            publication_id=pub_id, history_table=history_table,
            feed='native-feed', epoch='epoch-1', after='1',
            context=owner.context, supported_profiles=[corpus['tableProfile']],
            supported_revisions=supported_revisions,
        )
        assert _plain(pinned_changes.rows) == changes_expected['rows']

        # Pinned to native-history-4: object (1, 4) v1 and position '4' are visible.
        pub4_hist = read_history(
            executor, backend, owner, owner.vector(pub4_id), _PolicyWrapper(),
            publication_id=pub4_id, history_table=history_table,
            source='whole-fixture', kind='object', type_id=1, entity_id=4, entity_version=1,
            context=owner.context, supported_profiles=[corpus['tableProfile']],
            supported_revisions=supported_revisions,
        )
        assert pub4_hist.status == 'ok' and len(pub4_hist.rows) == 1 and pub4_hist.rows[0]['position'] == '4'
        pub4_changes = read_changes(
            executor, backend, owner, owner.vector(pub4_id), _PolicyWrapper(),
            publication_id=pub4_id, history_table=history_table,
            feed='native-feed', epoch='epoch-1', after='1',
            context=owner.context, supported_profiles=[corpus['tableProfile']],
            supported_revisions=supported_revisions,
        )
        assert [r['position'] for r in pub4_changes.rows] == ['2', '3', '4']

        # 6. Confirm undeclared epoch change and resurrection of tombstoned (1, 1) both refuse
        # with RECOVERY_REQUIRED before executing the valid declared new epoch ('epoch-2') reload.
        new_epoch_snapshot = {
            'source_progress': {'native-feed': {'epoch': 'epoch-2', 'position': '1'}},
            'object_current': [{
                'source_system': 'whole-fixture',
                'type_id': 1,
                'id': 2,
                'entity_version': 1,
                'schema_revision': 'fixture-schema-1',
                'props_json': '{"23":"reloaded"}',
                'retained_json': '{}',
                'logical_key_json': '[]',
                'source_feed': 'native-feed',
                'source_epoch': 'epoch-2',
                'source_delivery_id': 'ep2-2-1',
            }],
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
        with pytest.raises(BootstrapError) as undeclared_exc:
            bootstrap_sql_plan(
                state4, new_epoch_snapshot, tables,
                prior_progress={'native-feed': {'epoch': 'epoch-1', 'position': '4'}},
                prior_retention=retention_one,
                materialized_at=CLOCK,
                schema_policy=admit,
                batch_id='bootstrap-undeclared-ep2',
            )
        assert undeclared_exc.value.code == 'RECOVERY_REQUIRED'

        resurrect_snapshot = {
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
                'source_delivery_id': 'ep2-resurrect-1-4',
            }],
            'edge_current': [],
            'tombstone': [],
        }
        with pytest.raises(BootstrapError) as resurrect_exc:
            bootstrap_sql_plan(
                state4, resurrect_snapshot, tables,
                prior_progress={'native-feed': {'epoch': 'epoch-1', 'position': '4'}},
                prior_retention=retention_one,
                materialized_at=CLOCK,
                schema_policy=admit,
                declared_new_epochs={'native-feed': ('epoch-1', 'epoch-2')},
                batch_id='bootstrap-resurrect-ep2',
            )
        assert resurrect_exc.value.code == 'RECOVERY_REQUIRED'

        boot_result, boot_steps = bootstrap_sql_plan(
            state4, new_epoch_snapshot, tables,
            prior_progress={'native-feed': {'epoch': 'epoch-1', 'position': '4'}},
            prior_retention=retention_one,
            materialized_at=CLOCK,
            schema_policy=admit,
            declared_new_epochs={'native-feed': ('epoch-1', 'epoch-2')},
            batch_id='bootstrap-ep2',
        )
        for step in boot_steps:
            spark.sql(step['statement'], args=step['parameters']).collect()
        boot_pub_id = 'native-history-epoch2-1'
        boot_row = dict(
            publication_id=boot_pub_id,
            profile_version=pub['profile_version'],
            table_versions_json=json.dumps(owner.heads()),
            source_progress_json=json.dumps(_plain(boot_result.source_progress)),
            schema_revisions_json=json.dumps(pub['schema_revisions']),
            validation_report_json=json.dumps({
                'complete': True,
                'feed_retention': _plain(boot_result.feed_retention),
            }),
            recorded_at=pub['recorded_at'],
        )
        owner.rows[boot_pub_id] = boot_row
        assert store.commit(boot_row, context=owner.context) == boot_row

        reloaded_obj = read_singleton(
            executor, backend, owner, owner.vector(boot_pub_id), owner,
            publication_id=boot_pub_id, table=tables['object_current'], kind='object',
            source='whole-fixture', type_id=1, entity_id=2, context=owner.context,
            supported_profiles=[corpus['tableProfile']],
            supported_revisions=supported_revisions,
        )
        assert reloaded_obj['entity_version'] == '1' and reloaded_obj['props_json'] == '{"23":"reloaded"}'
        # Deleted (1, 1) remains absent from current and atomically upgraded to v4 in tombstone.
        assert read_singleton(
            executor, backend, owner, owner.vector(boot_pub_id), owner,
            publication_id=boot_pub_id, table=tables['object_current'], kind='object',
            source='whole-fixture', type_id=1, entity_id=1, context=owner.context,
            supported_profiles=[corpus['tableProfile']],
            supported_revisions=supported_revisions,
        ) is None
        _cur_after, tombs_after, _hist_after = read_snapshot_bags(
            spark, tables, json.loads(boot_row['table_versions_json']),
            sources={'whole-fixture'}, feeds={'native-feed'},
        )
        assert_bag(tombs_after, [['whole-fixture', 'object', 1, 1, 4]])
    finally:
        spark.sql('DROP DATABASE IF EXISTS ' + namespace + ' CASCADE').collect()


@contextmanager
def _graph_installation(spark, tmp_path, namespace, corpus):
    """Create an isolated local Delta installation seeded with the `graph` publication."""
    pub = corpus['publications']['graph']
    pub_id = pub['publication_id']
    install_root = tmp_path / namespace
    install_root.mkdir(parents=True, exist_ok=True)
    spark.sql('CREATE DATABASE ' + namespace).collect()
    try:
        columns = fixture_columns(ROOT)
        tables = {role: 'spark_catalog.' + namespace + '.' + role for role in columns}
        manifest = 'spark_catalog.' + namespace + '.manifest'
        baseline = (ROOT / 'sql/ashlar-delta-v03/01-baseline.sql').read_text()
        for role, source_name in BASELINE_TABLES:
            qualified = manifest if role == 'manifest' else tables[role]
            create_baseline_table(spark, qualified, baseline, source_name,
                                  str(install_root / role), prove_refusals=False)
        history_table = tables['whole_source_history']
        spark.sql(
            'CREATE TABLE ' + quote_table_identifier(history_table) + ' ('
            + ','.join(col + ' ' + kind for col, kind in columns['whole_source_history'])
            + ") USING DELTA LOCATION '" + str(install_root / 'whole_source_history') + "'"
        ).collect()

        owner = LocalFixtureCustody(spark, install_root, tables)
        executor = SparkExecutor(spark)
        manifest_uuid = spark.sql('DESCRIBE DETAIL ' + quote_table_identifier(manifest)).first().id
        store = DeltaManifestStore(executor, owner, manifest, manifest_uuid)
        schemas = {tables[r]: columns[r] for r in columns}
        backend = NativeBackend(executor, owner, manifest, manifest_uuid, schemas)

        def admit(change):
            if change.feed != 'native-feed' or change.state.key.source != 'whole-fixture':
                raise PermissionError('Source authority mismatch')
            if change.state.schema_revision not in corpus['supportedRevisions']['whole-fixture']:
                raise PermissionError('Unsupported fixture revision')

        events = _events_from_publication(pub)
        batch = make_batch('native-feed', 'epoch-1', 'graph-1', events)
        state, steps = graph_sql_plan(empty_state(), batch, tables, materialized_at=CLOCK, schema_policy=admit)
        for step in steps:
            spark.sql(step['statement'], args=step['parameters']).collect()

        row = dict(
            publication_id=pub_id,
            profile_version=pub['profile_version'],
            table_versions_json=json.dumps(owner.heads()),
            source_progress_json=json.dumps(pub['source_progress']),
            schema_revisions_json=json.dumps(pub['schema_revisions']),
            validation_report_json='{"complete":true}',
            recorded_at=pub['recorded_at'],
        )
        owner.expected_by_pub[pub_id] = pub
        owner.batches_by_pub[pub_id] = (batch,)
        owner.rows[pub_id] = row
        assert store.commit(row, context=owner.context) == row

        yield {
            'pub': pub,
            'pub_id': pub_id,
            'tables': tables,
            'owner': owner,
            'executor': executor,
            'store': store,
            'backend': backend,
            'state': state,
            'batch': batch,
            'admit': admit,
            'supported_revisions': {'whole-fixture': corpus['supportedRevisions']['whole-fixture']},
        }
    finally:
        spark.sql('DROP DATABASE IF EXISTS ' + namespace + ' CASCADE').collect()


def _assert_read_case_result(result, expected, case_id):
    assert result.status == expected['status'], case_id
    assert result.code == expected.get('code'), case_id
    assert result.complete is expected['complete'], case_id
    assert result.publication_id == expected.get('publication_id'), case_id
    assert _plain(result.source_progress) == expected['source_progress'], case_id
    assert _plain(result.rows) == expected['rows'], case_id


def _policy_from_setup(
    owner, setup, *, policy_revision='policy1', cursor_secret=None, earliest_after_by_feed=None,
):
    return InjectedReadPolicy(
        bind_descriptor_fn=owner.bind_descriptor,
        authorize_row_fn=owner.authorize_row,
        delegation_supported=setup.get('delegationSupported', True),
        operation_allowed=setup.get('operationAllowed', True),
        policy_revision=policy_revision,
        hidden_identities=setup.get('hiddenIdentities', ()),
        hidden_properties=setup.get('hiddenProperties', ()),
        continuation_supported=setup.get('continuationSupported', False),
        cursor_secret=cursor_secret,
        earliest_after_by_feed=earliest_after_by_feed,
    )


def _read_context_from_request(req, custody_context):
    ctx = req['context']
    return ReadContext(
        principal=ctx['principal'],
        policy_revision=ctx['policyRevision'],
        custody_context=custody_context,
    )


def test_native_list_count_and_work_cap(native, tmp_path):
    """READ-list-cap, READ-count, READ-related-count, READ-work-cap on real local Delta."""
    spark = native['spark']
    corpus = load_corpus()
    read_cases = {c['id']: c for c in corpus['readCases']}

    with _graph_installation(spark, tmp_path, 'native_list_count_conformance', corpus) as env:
        pub_id = env['pub_id']
        owner, executor, backend = env['owner'], env['executor'], env['backend']
        tables, store = env['tables'], env['store']
        supported_revisions = env['supported_revisions']

        for case_id in ('READ-list-cap', 'READ-count', 'READ-related-count', 'READ-work-cap'):
            case = read_cases[case_id]
            assert case['publication'] == 'graph'
            req = case['request']
            policy = _policy_from_setup(owner, case.get('setup', {}))
            result = execute_read(
                executor, backend, owner, owner.vector(pub_id), policy,
                publication_id=pub_id,
                tables=tables,
                operation=req['operation'],
                args=req['args'],
                limit=req['limit'],
                work_limit=req['workLimit'],
                wait_ms=req['waitMs'],
                minimum_progress=req['minimumProgress'],
                context=_read_context_from_request(req, owner.context),
                supported_profiles=[corpus['tableProfile']],
                supported_revisions=supported_revisions,
            )
            _assert_read_case_result(result, case['expected'], case_id)
            if case_id == 'READ-list-cap':
                assert result.cursor is None

        ctx = ReadContext('reader', 'policy1', custody_context=owner.context)

        # Publish a second publication adding missing/null/string objects on Delta, then verify
        # missing/null/string group ordering on pub2 while pub1 remains pinned and isolated.
        extra_events = [
            {
                'kind': 'event',
                'source_profile': 'ashlar-whole-entity/0.1',
                'source_system': 'whole-fixture',
                'schema_revision': 'fixture-schema-1',
                'delivery_id': 'graph-a4-missing',
                'entity_kind': 'object',
                'type_id': '1',
                'id': '4',
                'entity_version': '1',
                'operation': 'create',
                'props_json': '{}',
                'retained_json': '{}',
            },
            {
                'kind': 'event',
                'source_profile': 'ashlar-whole-entity/0.1',
                'source_system': 'whole-fixture',
                'schema_revision': 'fixture-schema-1',
                'delivery_id': 'graph-a5-null',
                'entity_kind': 'object',
                'type_id': '1',
                'id': '5',
                'entity_version': '1',
                'operation': 'create',
                'props_json': '{"23":null}',
                'retained_json': '{}',
            },
        ]
        batch2 = make_batch('native-feed', 'epoch-1', 'graph-count-2', extra_events, cursor_before=env['batch'].cursor_after)
        _state2, steps2 = graph_sql_plan(env['state'], batch2, tables, materialized_at=CLOCK, schema_policy=env['admit'])
        for step in steps2:
            spark.sql(step['statement'], args=step['parameters']).collect()
        pub2_id = 'native-graph-count-2'
        row2 = dict(
            publication_id=pub2_id,
            profile_version=env['pub']['profile_version'],
            table_versions_json=json.dumps(owner.heads()),
            source_progress_json=json.dumps({'native-feed': {'epoch': 'epoch-1', 'position': '3'}}),
            schema_revisions_json=json.dumps(env['pub']['schema_revisions']),
            validation_report_json='{"complete":true}',
            recorded_at=env['pub']['recorded_at'],
        )
        owner.rows[pub2_id] = row2
        assert store.commit(row2, context=owner.context) == row2

        pub2_count = execute_read(
            executor, backend, owner, owner.vector(pub2_id), _policy_from_setup(owner, {}),
            publication_id=pub2_id, tables=tables, operation='count',
            args={'source_system': 'whole-fixture', 'type_id': 1, 'groupProperty': '23'},
            limit=100, work_limit=1000, wait_ms=0, minimum_progress={},
            context=ctx, supported_profiles=[corpus['tableProfile']],
            supported_revisions=supported_revisions,
        )
        assert pub2_count.status == 'ok' and pub2_count.complete is True
        assert _plain(pub2_count.rows) == [
            {'missing': True, 'count': 1},
            {'group': None, 'count': 1},
            {'group': 'alpha', 'count': 2},
        ]

        # Pinned read on pub1 remains completely isolated from pub2's Delta appends.
        pinned_pub1_count = execute_read(
            executor, backend, owner, owner.vector(pub_id), _policy_from_setup(owner, {}),
            publication_id=pub_id, tables=tables, operation='count',
            args={'source_system': 'whole-fixture', 'type_id': 1, 'groupProperty': '23'},
            limit=100, work_limit=1000, wait_ms=0, minimum_progress={},
            context=ctx, supported_profiles=[corpus['tableProfile']],
            supported_revisions=supported_revisions,
        )
        assert _plain(pinned_pub1_count.rows) == read_cases['READ-count']['expected']['rows']

        # Equals is type-strict on real Delta: the string "alpha" and JSON null match,
        # while an int and the string "null" do not. List WORK_LIMIT and count
        # RESULT_LIMIT pagination use a signed cursor; a flipped MAC is CURSOR_INVALID.
        filtered_alpha = execute_read(
            executor, backend, owner, owner.vector(pub2_id), _policy_from_setup(owner, {}),
            publication_id=pub2_id, tables=tables, operation='list',
            args={'source_system': 'whole-fixture', 'type_id': 1, 'equals': {'23': 'alpha'}},
            limit=100, work_limit=1000, wait_ms=0, minimum_progress={},
            context=ctx, supported_profiles=[corpus['tableProfile']],
            supported_revisions=supported_revisions,
        )
        assert (filtered_alpha.status, filtered_alpha.complete) == ('ok', True)
        assert [r['id'] for r in filtered_alpha.rows] == [1, 3]

        filtered_null = execute_read(
            executor, backend, owner, owner.vector(pub2_id), _policy_from_setup(owner, {}),
            publication_id=pub2_id, tables=tables, operation='list',
            args={'source_system': 'whole-fixture', 'type_id': 1, 'equals': {'23': None}},
            limit=100, work_limit=1000, wait_ms=0, minimum_progress={},
            context=ctx, supported_profiles=[corpus['tableProfile']],
            supported_revisions=supported_revisions,
        )
        assert (filtered_null.status, filtered_null.complete) == ('ok', True)
        assert [r['id'] for r in filtered_null.rows] == [5]

        filtered_int = execute_read(
            executor, backend, owner, owner.vector(pub2_id), _policy_from_setup(owner, {}),
            publication_id=pub2_id, tables=tables, operation='list',
            args={'source_system': 'whole-fixture', 'type_id': 1, 'equals': {'23': 1}},
            limit=100, work_limit=1000, wait_ms=0, minimum_progress={},
            context=ctx, supported_profiles=[corpus['tableProfile']],
            supported_revisions=supported_revisions,
        )
        assert (filtered_int.status, filtered_int.complete, filtered_int.rows) == ('ok', True, ())

        filtered_null_text = execute_read(
            executor, backend, owner, owner.vector(pub2_id), _policy_from_setup(owner, {}),
            publication_id=pub2_id, tables=tables, operation='list',
            args={'source_system': 'whole-fixture', 'type_id': 1, 'equals': {'23': 'null'}},
            limit=100, work_limit=1000, wait_ms=0, minimum_progress={},
            context=ctx, supported_profiles=[corpus['tableProfile']],
            supported_revisions=supported_revisions,
        )
        assert (filtered_null_text.status, filtered_null_text.complete, filtered_null_text.rows) == ('ok', True, ())

        list_work_cap = execute_read(
            executor, backend, owner, owner.vector(pub2_id), _policy_from_setup(owner, {}),
            publication_id=pub2_id, tables=tables, operation='list',
            args={'source_system': 'whole-fixture', 'type_id': 1, 'equals': {}},
            limit=100, work_limit=1, wait_ms=0, minimum_progress={},
            context=ctx, supported_profiles=[corpus['tableProfile']],
            supported_revisions=supported_revisions,
        )
        assert (list_work_cap.status, list_work_cap.code, list_work_cap.complete, list_work_cap.rows, list_work_cap.cursor) == (
            'incomplete', 'WORK_LIMIT', False, (), None,
        )

        count_pol = _policy_from_setup(
            owner, {'continuationSupported': True}, cursor_secret=b'local-delta-count-cursor-key-32b',
        )
        count_page1 = execute_read(
            executor, backend, owner, owner.vector(pub2_id), count_pol,
            publication_id=pub2_id, tables=tables, operation='count',
            args={'source_system': 'whole-fixture', 'type_id': 1, 'groupProperty': '23'},
            limit=2, work_limit=1000, wait_ms=0, minimum_progress={},
            context=ctx, supported_profiles=[corpus['tableProfile']],
            supported_revisions=supported_revisions,
        )
        assert (count_page1.status, count_page1.code, count_page1.complete) == ('incomplete', 'RESULT_LIMIT', False)
        assert count_page1.cursor is not None
        assert _plain(count_page1.rows) == [{'missing': True, 'count': 1}, {'group': None, 'count': 1}]

        body, mac = count_page1.cursor.rsplit('.', 1)
        bad_mac = mac[:-1] + ('0' if mac[-1] != '0' else '1')
        count_tampered = execute_read(
            executor, backend, owner, owner.vector(pub2_id), count_pol,
            publication_id=pub2_id, tables=tables, operation='count',
            args={'source_system': 'whole-fixture', 'type_id': 1, 'groupProperty': '23'},
            limit=2, work_limit=1000, wait_ms=0, minimum_progress={},
            cursor=body + '.' + bad_mac, context=ctx, supported_profiles=[corpus['tableProfile']],
            supported_revisions=supported_revisions,
        )
        assert (count_tampered.status, count_tampered.code, count_tampered.complete, count_tampered.rows) == (
            'recovery_required', 'CURSOR_INVALID', False, (),
        )

        count_page2 = execute_read(
            executor, backend, owner, owner.vector(pub2_id), count_pol,
            publication_id=pub2_id, tables=tables, operation='count',
            args={'source_system': 'whole-fixture', 'type_id': 1, 'groupProperty': '23'},
            limit=2, work_limit=1000, wait_ms=0, minimum_progress={},
            cursor=count_page1.cursor, context=ctx, supported_profiles=[corpus['tableProfile']],
            supported_revisions=supported_revisions,
        )
        assert (count_page2.status, count_page2.code, count_page2.complete, count_page2.cursor) == ('ok', None, True, None)
        assert _plain(count_page2.rows) == [{'group': 'alpha', 'count': 2}]


def test_native_progress_outage_and_delegation(native, tmp_path):
    """READ-behind, READ-satisfied, READ-outage, READ-delegation on real local Delta."""
    spark = native['spark']
    corpus = load_corpus()
    read_cases = {c['id']: c for c in corpus['readCases']}

    class _OutageExecutor:
        def __init__(self, inner, *, available=True):
            self.inner = inner
            self.available = available
            self.calls = 0

        def query(self, sql, parameters):
            self.calls += 1
            if not self.available:
                raise StoreUnavailableError('Simulated local Delta store outage')
            return self.inner.query(sql, parameters)

    with _graph_installation(spark, tmp_path, 'native_progress_outage_conformance', corpus) as env:
        pub_id = env['pub_id']
        owner, executor, backend = env['owner'], env['executor'], env['backend']
        tables, store = env['tables'], env['store']
        supported_revisions = env['supported_revisions']

        # 1. READ-behind and READ-satisfied directly from consumer-conformance.json.
        for case_id in ('READ-behind', 'READ-satisfied'):
            case = read_cases[case_id]
            assert case['publication'] == 'graph'
            req = case['request']
            policy = _policy_from_setup(owner, case.get('setup', {}))
            result = execute_read(
                executor, backend, owner, owner.vector(pub_id), policy,
                publication_id=pub_id,
                tables=tables,
                operation=req['operation'],
                args=req['args'],
                limit=req['limit'],
                work_limit=req['workLimit'],
                wait_ms=req['waitMs'],
                minimum_progress=req['minimumProgress'],
                context=_read_context_from_request(req, owner.context),
                supported_profiles=[corpus['tableProfile']],
                supported_revisions=supported_revisions,
            )
            _assert_read_case_result(result, case['expected'], case_id)

        # Publish a catch-up publication at position '3' and confirm the READ-behind
        # request succeeds when retried against the caught-up publication.
        catchup_pub_id = 'native-graph-pos-3'
        catchup_row = dict(
            owner.rows[pub_id],
            publication_id=catchup_pub_id,
            source_progress_json=json.dumps({'native-feed': {'epoch': 'epoch-1', 'position': '3'}}),
        )
        owner.rows[catchup_pub_id] = catchup_row
        assert store.commit(catchup_row, context=owner.context) == catchup_row

        behind_req = read_cases['READ-behind']['request']
        caught_up = execute_read(
            executor, backend, owner, owner.vector(catchup_pub_id), _policy_from_setup(owner, {}),
            publication_id=catchup_pub_id, tables=tables,
            operation=behind_req['operation'], args=behind_req['args'],
            limit=behind_req['limit'], work_limit=behind_req['workLimit'],
            wait_ms=behind_req['waitMs'], minimum_progress=behind_req['minimumProgress'],
            context=_read_context_from_request(behind_req, owner.context),
            supported_profiles=[corpus['tableProfile']],
            supported_revisions=supported_revisions,
        )
        assert caught_up.status == 'ok' and caught_up.complete is True
        assert _plain(caught_up.rows) == read_cases['READ-satisfied']['expected']['rows']
        assert _plain(caught_up.source_progress) == {'native-feed': {'epoch': 'epoch-1', 'position': '3'}}

        # 2. READ-outage directly from consumer-conformance.json.
        outage_case = read_cases['READ-outage']
        assert outage_case['setup']['storeAvailable'] is False
        outage_req = outage_case['request']
        outage_exec = _OutageExecutor(executor, available=False)
        outage_backend = NativeBackend(
            outage_exec, owner, backend.manifest_table, backend.manifest_uuid, backend.schemas,
        )
        outage_res = execute_read(
            outage_exec, outage_backend, owner, owner.vector(pub_id), _policy_from_setup(owner, {}),
            publication_id=pub_id, tables=tables,
            operation=outage_req['operation'], args=outage_req['args'],
            limit=outage_req['limit'], work_limit=outage_req['workLimit'],
            wait_ms=outage_req['waitMs'], minimum_progress=outage_req['minimumProgress'],
            context=_read_context_from_request(outage_req, owner.context),
            supported_profiles=[corpus['tableProfile']],
            supported_revisions=supported_revisions,
        )
        _assert_read_case_result(outage_res, outage_case['expected'], 'READ-outage')

        # 3. READ-delegation directly from consumer-conformance.json (zero SQL executed).
        deleg_case = read_cases['READ-delegation']
        assert deleg_case['setup']['delegationSupported'] is False
        deleg_req = deleg_case['request']
        calls_before = len(executor.calls)
        deleg_res = execute_read(
            executor, backend, owner, owner.vector(pub_id),
            _policy_from_setup(owner, deleg_case['setup']),
            publication_id=pub_id, tables=tables,
            operation=deleg_req['operation'], args=deleg_req['args'],
            limit=deleg_req['limit'], work_limit=deleg_req['workLimit'],
            wait_ms=deleg_req['waitMs'], minimum_progress=deleg_req['minimumProgress'],
            context=_read_context_from_request(deleg_req, owner.context),
            supported_profiles=[corpus['tableProfile']],
            supported_revisions=supported_revisions,
        )
        _assert_read_case_result(deleg_res, deleg_case['expected'], 'READ-delegation')
        assert len(executor.calls) == calls_before

        # 4. CONTRACT-002 PROGRESS_INCOMPARABLE (unknown feed and mismatched epoch) and
        # INVALID_REQUEST (invalid bound and unknown operation, zero SQL) on real local Delta.
        for bad_prog in (
            {'other-feed': {'epoch': 'epoch-1', 'position': '1'}},
            {'native-feed': {'epoch': 'epoch-99', 'position': '1'}},
        ):
            incomp = execute_read(
                executor, backend, owner, owner.vector(pub_id), _policy_from_setup(owner, {}),
                publication_id=pub_id, tables=tables,
                operation=behind_req['operation'], args=behind_req['args'],
                limit=behind_req['limit'], work_limit=behind_req['workLimit'],
                wait_ms=behind_req['waitMs'], minimum_progress=bad_prog,
                context=_read_context_from_request(behind_req, owner.context),
                supported_profiles=[corpus['tableProfile']],
                supported_revisions=supported_revisions,
            )
            assert (incomp.status, incomp.code, incomp.complete, incomp.rows, incomp.publication_id) == (
                'recovery_required', 'PROGRESS_INCOMPARABLE', False, (), pub_id,
            )
            assert _plain(incomp.source_progress) == {'native-feed': {'epoch': 'epoch-1', 'position': '2'}}

        calls_before_invalid = len(executor.calls)
        bad_bound = execute_read(
            executor, backend, owner, owner.vector(pub_id), _policy_from_setup(owner, {}),
            publication_id=pub_id, tables=tables,
            operation=behind_req['operation'], args=behind_req['args'],
            limit=0, work_limit=1000, wait_ms=0, minimum_progress={},
            context=_read_context_from_request(behind_req, owner.context),
            supported_profiles=[corpus['tableProfile']],
            supported_revisions=supported_revisions,
        )
        bad_op = execute_read(
            executor, backend, owner, owner.vector(pub_id), _policy_from_setup(owner, {}),
            publication_id=pub_id, tables=tables,
            operation='unknown-op', args={},
            limit=10, work_limit=100, wait_ms=0, minimum_progress={},
            context=_read_context_from_request(behind_req, owner.context),
            supported_profiles=[corpus['tableProfile']],
            supported_revisions=supported_revisions,
        )
        for bad in (bad_bound, bad_op):
            assert (bad.status, bad.code, bad.complete, bad.rows, bad.publication_id) == (
                'unsupported', 'INVALID_REQUEST', False, (), None,
            )
            assert _plain(bad.source_progress) == {}
        assert len(executor.calls) == calls_before_invalid


def test_native_policy_and_cursor_invalidation(native, tmp_path):
    """READ-policy-* and READ-cursor-policy on real local Delta via injected ReadPolicy port.

    Exercises local injected row/property/cursor policy enforcement only; claims no
    Databricks Unity Catalog security or end-user delegation.
    """
    spark = native['spark']
    corpus = load_corpus()
    read_cases = {c['id']: c for c in corpus['readCases']}

    with _graph_installation(spark, tmp_path, 'native_policy_conformance', corpus) as env:
        pub_id = env['pub_id']
        owner, executor, backend = env['owner'], env['executor'], env['backend']
        tables = env['tables']
        supported_revisions = env['supported_revisions']

        policy_case_ids = (
            'READ-policy-lookup',
            'READ-policy-list',
            'READ-policy-traverse',
            'READ-policy-count',
            'READ-policy-property',
        )
        for case_id in policy_case_ids:
            case = read_cases[case_id]
            assert case['publication'] == 'graph'
            req = case['request']
            policy = _policy_from_setup(owner, case.get('setup', {}))
            calls_before = len(executor.calls)
            result = execute_read(
                executor, backend, owner, owner.vector(pub_id), policy,
                publication_id=pub_id,
                tables=tables,
                operation=req['operation'],
                args=req['args'],
                limit=req['limit'],
                work_limit=req['workLimit'],
                wait_ms=req['waitMs'],
                minimum_progress=req['minimumProgress'],
                cursor=req.get('cursor'),
                context=_read_context_from_request(req, owner.context),
                supported_profiles=[corpus['tableProfile']],
                supported_revisions=supported_revisions,
            )
            _assert_read_case_result(result, case['expected'], case_id)
            if case_id == 'READ-policy-property':
                assert len(executor.calls) == calls_before

        # READ-cursor-policy on real Delta: mint a real HMAC-signed cursor under old-policy,
        # prove page 2 completes under old-policy, then change the actual effective policy
        # (new policy_revision and hidden identity rule) and verify CURSOR_INVALID.
        cursor_case = read_cases['READ-cursor-policy']
        cursor_req = cursor_case['request']
        cursor_setup = cursor_case['setup']['cursorContext']
        cursor_secret = b'local-delta-policy-secret-key-32b'
        old_policy = _policy_from_setup(
            owner,
            {'continuationSupported': True},
            policy_revision=cursor_setup['policyRevision'],
            cursor_secret=cursor_secret,
        )
        new_policy = _policy_from_setup(
            owner,
            {
                'continuationSupported': True,
                'hiddenIdentities': [
                    {'source_system': 'whole-fixture', 'entity_kind': 'object', 'type_id': 1, 'id': 1}
                ],
            },
            policy_revision=cursor_req['context']['policyRevision'],
            cursor_secret=cursor_secret,
        )
        old_ctx = ReadContext(
            cursor_setup['principal'],
            cursor_setup['policyRevision'],
            custody_context=owner.context,
        )
        new_ctx = _read_context_from_request(cursor_req, owner.context)
        page1 = execute_read(
            executor, backend, owner, owner.vector(pub_id), old_policy,
            publication_id=pub_id, tables=tables,
            operation=cursor_req['operation'], args=cursor_req['args'],
            limit=1, work_limit=cursor_req['workLimit'],
            wait_ms=cursor_req['waitMs'], minimum_progress=cursor_req['minimumProgress'],
            context=old_ctx, supported_profiles=[corpus['tableProfile']],
            supported_revisions=supported_revisions,
        )
        assert page1.status == 'incomplete' and page1.code == 'RESULT_LIMIT' and page1.cursor is not None
        assert [r['id'] for r in page1.rows] == [1]

        page2_same = execute_read(
            executor, backend, owner, owner.vector(pub_id), old_policy,
            publication_id=pub_id, tables=tables,
            operation=cursor_req['operation'], args=cursor_req['args'],
            limit=1, work_limit=cursor_req['workLimit'],
            wait_ms=cursor_req['waitMs'], minimum_progress=cursor_req['minimumProgress'],
            cursor=page1.cursor, context=old_ctx,
            supported_profiles=[corpus['tableProfile']],
            supported_revisions=supported_revisions,
        )
        assert page2_same.status == 'ok' and page2_same.complete is True and page2_same.cursor is None
        assert [r['id'] for r in page2_same.rows] == [3]

        page2_changed = execute_read(
            executor, backend, owner, owner.vector(pub_id), new_policy,
            publication_id=pub_id, tables=tables,
            operation=cursor_req['operation'], args=cursor_req['args'],
            limit=cursor_req['limit'], work_limit=cursor_req['workLimit'],
            wait_ms=cursor_req['waitMs'], minimum_progress=cursor_req['minimumProgress'],
            cursor=page1.cursor, context=new_ctx,
            supported_profiles=[corpus['tableProfile']],
            supported_revisions=supported_revisions,
        )
        _assert_read_case_result(page2_changed, cursor_case['expected'], 'READ-cursor-policy')

        # Visible-only work_limit on real Delta: with (1, 1) hidden by new_policy,
        # work_limit=1 counts only the 1 visible TypeA row (1, 3) and succeeds.
        vis_work_count = execute_read(
            executor, backend, owner, owner.vector(pub_id), new_policy,
            publication_id=pub_id, tables=tables, operation='count',
            args={'source_system': 'whole-fixture', 'type_id': 1, 'groupProperty': '23'},
            limit=100, work_limit=1, wait_ms=0, minimum_progress={},
            context=new_ctx, supported_profiles=[corpus['tableProfile']],
            supported_revisions=supported_revisions,
        )
        assert (vis_work_count.status, vis_work_count.complete) == ('ok', True)
        assert _plain(vis_work_count.rows) == [{'group': 'alpha', 'count': 1}]

        # Hidden intermediate node B1 (2, 1) excludes all 2-hop paths and related-count
        # pairs touching B1 on real Delta.
        hide_b1 = _policy_from_setup(owner, {
            'hiddenIdentities': [{'source_system': 'whole-fixture', 'entity_kind': 'object', 'type_id': 2, 'id': 1}],
        })
        trav_hidden_b1 = execute_read(
            executor, backend, owner, owner.vector(pub_id), hide_b1,
            publication_id=pub_id, tables=tables, operation='traverse',
            args=read_cases['READ-two-hop']['request']['args'],
            limit=100, work_limit=1000, wait_ms=0, minimum_progress={},
            context=new_ctx, supported_profiles=[corpus['tableProfile']],
            supported_revisions=supported_revisions,
        )
        assert (trav_hidden_b1.status, trav_hidden_b1.complete, trav_hidden_b1.rows) == ('ok', True, ())

        rel_hidden_b1 = execute_read(
            executor, backend, owner, owner.vector(pub_id), hide_b1,
            publication_id=pub_id, tables=tables, operation='count',
            args=read_cases['READ-related-count']['request']['args'],
            limit=100, work_limit=1000, wait_ms=0, minimum_progress={},
            context=new_ctx, supported_profiles=[corpus['tableProfile']],
            supported_revisions=supported_revisions,
        )
        assert (rel_hidden_b1.status, rel_hidden_b1.complete, rel_hidden_b1.rows) == ('ok', True, ())

        # Edge lookup via execute_read: visible edge succeeds; edge with hidden endpoint B1 reads ok/empty.
        edge_id = {'source_system': 'whole-fixture', 'entity_kind': 'edge', 'type_id': 11, 'id': 1}
        vis_edge = execute_read(
            executor, backend, owner, owner.vector(pub_id), _policy_from_setup(owner, {}),
            publication_id=pub_id, tables=tables, operation='lookup',
            args={'identity': edge_id},
            limit=100, work_limit=1000, wait_ms=0, minimum_progress={},
            context=new_ctx, supported_profiles=[corpus['tableProfile']],
            supported_revisions=supported_revisions,
        )
        assert (vis_edge.status, vis_edge.complete) == ('ok', True)
        assert _plain(vis_edge.rows) == [{
            'source_system': 'whole-fixture', 'rel_type_id': 11, 'id': 1,
            'source_type': 1, 'source_id': 1, 'target_type': 2, 'target_id': 1,
            'entity_version': 1, 'props_json': '{}', 'retained_json': '{}',
        }]
        hidden_ep_edge = execute_read(
            executor, backend, owner, owner.vector(pub_id), hide_b1,
            publication_id=pub_id, tables=tables, operation='lookup',
            args={'identity': edge_id},
            limit=100, work_limit=1000, wait_ms=0, minimum_progress={},
            context=new_ctx, supported_profiles=[corpus['tableProfile']],
            supported_revisions=supported_revisions,
        )
        assert (hidden_ep_edge.status, hidden_ep_edge.complete, hidden_ep_edge.rows) == ('ok', True, ())

        # Property hiding: unfiltered lookup and list redact hidden property '23';
        # count and related count referencing hidden property '23' deny before SQL.
        hide_prop23 = _policy_from_setup(owner, {'hiddenProperties': ['23']})
        redacted_lookup = execute_read(
            executor, backend, owner, owner.vector(pub_id), hide_prop23,
            publication_id=pub_id, tables=tables, operation='lookup',
            args={'identity': {'source_system': 'whole-fixture', 'entity_kind': 'object', 'type_id': 1, 'id': 1}},
            limit=100, work_limit=1000, wait_ms=0, minimum_progress={},
            context=new_ctx, supported_profiles=[corpus['tableProfile']],
            supported_revisions=supported_revisions,
        )
        assert (redacted_lookup.status, redacted_lookup.complete) == ('ok', True)
        assert redacted_lookup.rows[0]['props_json'] == '{}'

        redacted_list = execute_read(
            executor, backend, owner, owner.vector(pub_id), hide_prop23,
            publication_id=pub_id, tables=tables, operation='list',
            args={'source_system': 'whole-fixture', 'type_id': 1, 'equals': {}},
            limit=100, work_limit=1000, wait_ms=0, minimum_progress={},
            context=new_ctx, supported_profiles=[corpus['tableProfile']],
            supported_revisions=supported_revisions,
        )
        assert (redacted_list.status, redacted_list.complete) == ('ok', True)
        assert [r['props_json'] for r in redacted_list.rows] == ['{}', '{}']

        calls_before_count_deny = len(executor.calls)
        for count_case_id in ('READ-count', 'READ-related-count'):
            denied_count = execute_read(
                executor, backend, owner, owner.vector(pub_id), hide_prop23,
                publication_id=pub_id, tables=tables, operation='count',
                args=read_cases[count_case_id]['request']['args'],
                limit=100, work_limit=1000, wait_ms=0, minimum_progress={},
                context=new_ctx, supported_profiles=[corpus['tableProfile']],
                supported_revisions=supported_revisions,
            )
            assert (denied_count.status, denied_count.code, denied_count.complete, denied_count.rows) == (
                'denied', 'NOT_PERMITTED', False, (),
            )
        assert len(executor.calls) == calls_before_count_deny

        # Related groupProperty is admitted on its own. Outer groupProperty 24 is
        # visible and missing on these rows; related groupProperty 23 is hidden,
        # so the count is denied before any SQL.
        calls_before_related_deny = len(executor.calls)
        related_prop_denied = execute_read(
            executor, backend, owner, owner.vector(pub_id), hide_prop23,
            publication_id=pub_id, tables=tables, operation='count',
            args={
                'source_system': 'whole-fixture',
                'type_id': 1,
                'groupProperty': '24',
                'related': {'rel_type_id': 11, 'direction': 'out', 'groupProperty': '23'},
            },
            limit=100, work_limit=1000, wait_ms=0, minimum_progress={},
            context=new_ctx, supported_profiles=[corpus['tableProfile']],
            supported_revisions=supported_revisions,
        )
        assert (
            related_prop_denied.status, related_prop_denied.code,
            related_prop_denied.complete, related_prop_denied.rows,
        ) == ('denied', 'NOT_PERMITTED', False, ())
        assert len(executor.calls) == calls_before_related_deny

        # A continuation cursor is bound to its publication id. This second manifest
        # keeps the same table versions and only lies about source progress.
        pub2_id = 'native-graph-cursor-pub-2'
        pub2_row = dict(
            owner.rows[pub_id],
            publication_id=pub2_id,
            source_progress_json=json.dumps({'native-feed': {'epoch': 'epoch-1', 'position': '3'}}),
        )
        owner.rows[pub2_id] = pub2_row
        assert env['store'].commit(pub2_row, context=owner.context) == pub2_row
        page2_changed_pub = execute_read(
            executor, backend, owner, owner.vector(pub2_id), old_policy,
            publication_id=pub2_id, tables=tables,
            operation=cursor_req['operation'], args=cursor_req['args'],
            limit=1, work_limit=cursor_req['workLimit'],
            wait_ms=cursor_req['waitMs'], minimum_progress=cursor_req['minimumProgress'],
            cursor=page1.cursor, context=old_ctx,
            supported_profiles=[corpus['tableProfile']],
            supported_revisions=supported_revisions,
        )
        assert (page2_changed_pub.status, page2_changed_pub.code, page2_changed_pub.complete, page2_changed_pub.rows) == (
            'recovery_required', 'CURSOR_INVALID', False, (),
        )
        assert page2_changed_pub.publication_id == pub2_id


def test_native_history_and_changes_policy_via_execute_read(native, tmp_path):
    """Drive history and changes through execute_read on real Delta with hidden identities/properties."""
    spark = native['spark']
    corpus = load_corpus()
    namespace = 'native_history_policy_execute_read'
    install_root = tmp_path / namespace
    install_root.mkdir(parents=True, exist_ok=True)
    spark.sql('CREATE DATABASE ' + namespace).collect()
    try:
        columns = fixture_columns(ROOT)
        tables = {role: 'spark_catalog.' + namespace + '.' + role for role in columns}
        manifest = 'spark_catalog.' + namespace + '.manifest'
        baseline = (ROOT / 'sql/ashlar-delta-v03/01-baseline.sql').read_text()
        for role, source_name in BASELINE_TABLES:
            qualified = manifest if role == 'manifest' else tables[role]
            create_baseline_table(spark, qualified, baseline, source_name,
                                  str(install_root / role), prove_refusals=False)
        history_table = tables['whole_source_history']
        spark.sql(
            'CREATE TABLE ' + quote_table_identifier(history_table) + ' ('
            + ','.join(col + ' ' + kind for col, kind in columns['whole_source_history'])
            + ") USING DELTA LOCATION '" + str(install_root / 'whole_source_history') + "'"
        ).collect()

        owner = LocalFixtureCustody(spark, install_root, tables)
        executor = SparkExecutor(spark)
        manifest_uuid = spark.sql('DESCRIBE DETAIL ' + quote_table_identifier(manifest)).first().id
        store = DeltaManifestStore(executor, owner, manifest, manifest_uuid)
        schemas = {tables[r]: columns[r] for r in columns}
        backend = NativeBackend(executor, owner, manifest, manifest_uuid, schemas)
        supported_revisions = {'whole-fixture': corpus['supportedRevisions']['whole-fixture']}

        def admit(change):
            if change.feed != 'native-feed' or change.state.key.source != 'whole-fixture':
                raise PermissionError('Source authority mismatch')
            if change.state.schema_revision not in supported_revisions['whole-fixture']:
                raise PermissionError('Unsupported fixture revision')

        staged_events = [
            ('1', {
                'kind': 'event', 'source_profile': 'ashlar-whole-entity/0.1',
                'source_system': 'whole-fixture', 'schema_revision': 'fixture-schema-1',
                'delivery_id': 'hp-1-1', 'entity_kind': 'object', 'type_id': '1', 'id': '1',
                'entity_version': '1', 'operation': 'create',
                'props_json': '{"23":"hidden-v1"}', 'retained_json': '{}',
            }),
            ('2', {
                'kind': 'event', 'source_profile': 'ashlar-whole-entity/0.1',
                'source_system': 'whole-fixture', 'schema_revision': 'fixture-schema-1',
                'delivery_id': 'hp-1-2', 'entity_kind': 'object', 'type_id': '1', 'id': '1',
                'entity_version': '2', 'operation': 'replace',
                'props_json': '{"23":"hidden-v2"}', 'retained_json': '{}',
            }),
            ('3', {
                'kind': 'event', 'source_profile': 'ashlar-whole-entity/0.1',
                'source_system': 'whole-fixture', 'schema_revision': 'fixture-schema-1',
                'delivery_id': 'hp-2-1', 'entity_kind': 'object', 'type_id': '1', 'id': '2',
                'entity_version': '1', 'operation': 'create',
                'props_json': '{"23":"secret","24":"visible"}',
                'retained_json': '{"23":"secret-retained","ok":1}',
            }),
            ('4', {
                'kind': 'event', 'source_profile': 'ashlar-whole-entity/0.1',
                'source_system': 'whole-fixture', 'schema_revision': 'fixture-schema-1',
                'delivery_id': 'hp-e-1', 'entity_kind': 'edge', 'type_id': '11', 'id': '1',
                'entity_version': '1', 'operation': 'create',
                'props_json': '{}', 'retained_json': '{}',
                'endpoints': [{'type_id': '1', 'id': '1'}, {'type_id': '1', 'id': '2'}],
            }),
        ]
        state = empty_state()
        cursor = '0'
        for pos, event in staged_events:
            batch = make_batch('native-feed', 'epoch-1', 'hp-batch-' + pos, [event], cursor_before=cursor)
            cursor = batch.cursor_after
            state, steps = graph_sql_plan(
                state, batch, tables, materialized_at=CLOCK,
                schema_policy=admit, source_position=pos,
            )
            for step in steps:
                spark.sql(step['statement'], args=step['parameters']).collect()

        pub_id = 'native-history-policy-4'
        row = dict(
            publication_id=pub_id,
            profile_version=corpus['tableProfile'],
            table_versions_json=json.dumps(owner.heads()),
            source_progress_json=json.dumps({'native-feed': {'epoch': 'epoch-1', 'position': '4'}}),
            schema_revisions_json='{"whole-fixture":"fixture-schema-1"}',
            validation_report_json=json.dumps({
                'complete': True,
                'feed_retention': {'native-feed': {'epoch': 'epoch-1', 'earliest_after': '0'}},
            }),
            recorded_at='1791478800000000',
        )
        owner.rows[pub_id] = row
        assert store.commit(row, context=owner.context) == row

        hidden_obj = {'source_system': 'whole-fixture', 'entity_kind': 'object', 'type_id': 1, 'id': 1}
        pol = _policy_from_setup(owner, {
            'hiddenIdentities': [hidden_obj],
            'hiddenProperties': ['23'],
        })
        ctx = ReadContext('reader', 'policy1', custody_context=owner.context)

        # Hidden object history reads as ok/empty.
        h_hidden = execute_read(
            executor, backend, owner, owner.vector(pub_id), pol,
            publication_id=pub_id, tables=tables, operation='history',
            args={'identity': hidden_obj, 'entity_version': 1},
            context=ctx, supported_profiles=[corpus['tableProfile']],
            supported_revisions=supported_revisions,
        )
        assert (h_hidden.status, h_hidden.complete, h_hidden.rows) == ('ok', True, ())

        # Edge history with hidden endpoint (1, 1) reads as ok/empty.
        h_edge = execute_read(
            executor, backend, owner, owner.vector(pub_id), pol,
            publication_id=pub_id, tables=tables, operation='history',
            args={
                'identity': {'source_system': 'whole-fixture', 'entity_kind': 'edge', 'type_id': 11, 'id': 1},
                'entity_version': 1,
            },
            context=ctx, supported_profiles=[corpus['tableProfile']],
            supported_revisions=supported_revisions,
        )
        assert (h_edge.status, h_edge.complete, h_edge.rows) == ('ok', True, ())

        # Visible object history redacts hidden property '23' from both props_json and retained_json.
        h_vis = execute_read(
            executor, backend, owner, owner.vector(pub_id), pol,
            publication_id=pub_id, tables=tables, operation='history',
            args={
                'identity': {'source_system': 'whole-fixture', 'entity_kind': 'object', 'type_id': 1, 'id': 2},
                'entity_version': 1,
            },
            context=ctx, supported_profiles=[corpus['tableProfile']],
            supported_revisions=supported_revisions,
        )
        assert (h_vis.status, h_vis.complete) == ('ok', True)
        assert len(h_vis.rows) == 1
        assert h_vis.rows[0]['props_json'] == '{"24":"visible"}'
        assert h_vis.rows[0]['retained_json'] == '{"ok":1}'

        # Changes omits hidden object and hidden-endpoint edge, counts only the 1 visible
        # entry toward work_limit=1, and redacts props_json and retained_json.
        ch = execute_read(
            executor, backend, owner, owner.vector(pub_id), pol,
            publication_id=pub_id, tables=tables, operation='changes',
            args={'feed': 'native-feed', 'epoch': 'epoch-1', 'after': '0'},
            limit=100, work_limit=1, context=ctx,
            supported_profiles=[corpus['tableProfile']],
            supported_revisions=supported_revisions,
        )
        assert (ch.status, ch.complete) == ('ok', True)
        assert [r['delivery_id'] for r in ch.rows] == ['hp-2-1']
        assert ch.rows[0]['props_json'] == '{"24":"visible"}'
        assert ch.rows[0]['retained_json'] == '{"ok":1}'

        # Floor 1 still returns the visible object at position 3. The hidden
        # object at position 2 is also above that floor, so a broken hide would
        # return the row instead of HISTORY_EXPIRED. Changes requested before
        # the floor expire the same way. PROGRESS_INCOMPARABLE and RESULT_LIMIT
        # below are unchanged.
        exp_pol = _policy_from_setup(
            owner,
            {'hiddenIdentities': [hidden_obj]},
            earliest_after_by_feed={('native-feed', 'epoch-1'): '1'},
        )
        h_visible_above = execute_read(
            executor, backend, owner, owner.vector(pub_id), exp_pol,
            publication_id=pub_id, tables=tables, operation='history',
            args={
                'identity': {'source_system': 'whole-fixture', 'entity_kind': 'object', 'type_id': 1, 'id': 2},
                'entity_version': 1,
            },
            context=ctx, supported_profiles=[corpus['tableProfile']],
            supported_revisions=supported_revisions,
        )
        assert (h_visible_above.status, h_visible_above.code, h_visible_above.complete) == ('ok', None, True)
        assert h_visible_above.rows[0]['delivery_id'] == 'hp-2-1'
        assert h_visible_above.rows[0]['position'] == '3'
        assert h_visible_above.rows[0]['props_json'] == '{"23":"secret","24":"visible"}'
        assert h_visible_above.rows[0]['retained_json'] == '{"23":"secret-retained","ok":1}'

        h_hidden_above = execute_read(
            executor, backend, owner, owner.vector(pub_id), exp_pol,
            publication_id=pub_id, tables=tables, operation='history',
            args={
                'identity': {'source_system': 'whole-fixture', 'entity_kind': 'object', 'type_id': 1, 'id': 1},
                'entity_version': 2,
            },
            context=ctx, supported_profiles=[corpus['tableProfile']],
            supported_revisions=supported_revisions,
        )
        assert (h_hidden_above.status, h_hidden_above.code, h_hidden_above.complete, h_hidden_above.rows) == (
            'recovery_required', 'HISTORY_EXPIRED', False, (),
        )

        ch_exp = execute_read(
            executor, backend, owner, owner.vector(pub_id), exp_pol,
            publication_id=pub_id, tables=tables, operation='changes',
            args={'feed': 'native-feed', 'epoch': 'epoch-1', 'after': '0'},
            context=ctx, supported_profiles=[corpus['tableProfile']],
            supported_revisions=supported_revisions,
        )
        assert (ch_exp.status, ch_exp.code, ch_exp.complete, ch_exp.rows) == (
            'recovery_required', 'HISTORY_EXPIRED', False, (),
        )

        ch_incomp = execute_read(
            executor, backend, owner, owner.vector(pub_id), _policy_from_setup(owner, {}),
            publication_id=pub_id, tables=tables, operation='changes',
            args={'feed': 'native-feed', 'epoch': 'epoch-99', 'after': '0'},
            context=ctx, supported_profiles=[corpus['tableProfile']],
            supported_revisions=supported_revisions,
        )
        assert (ch_incomp.status, ch_incomp.code, ch_incomp.complete, ch_incomp.rows) == (
            'recovery_required', 'PROGRESS_INCOMPARABLE', False, (),
        )

        ch_capped = execute_read(
            executor, backend, owner, owner.vector(pub_id), _policy_from_setup(owner, {}),
            publication_id=pub_id, tables=tables, operation='changes',
            args={'feed': 'native-feed', 'epoch': 'epoch-1', 'after': '0'},
            limit=1, work_limit=1000, context=ctx,
            supported_profiles=[corpus['tableProfile']],
            supported_revisions=supported_revisions,
        )
        assert (ch_capped.status, ch_capped.code, ch_capped.complete, ch_capped.cursor) == (
            'incomplete', 'RESULT_LIMIT', False, None,
        )
        assert [r['delivery_id'] for r in ch_capped.rows] == ['hp-1-1']
    finally:
        spark.sql('DROP DATABASE IF EXISTS ' + namespace + ' CASCADE').collect()
