# SPDX-License-Identifier: MIT OR Apache-2.0
import json
import os
import py_compile
import re
import tempfile
import unittest
import uuid
from itertools import product
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from ashlar.apply import empty_state
from ashlar_host.graph_sql import graph_sql_plan, TABLES
from ashlar_host.publication_planning import local_effect_plan
from ashlar_host.resources import RESOURCE_ROOT
from ashlar_host.schema_rows import local_current_columns
from ashlar_host.truss_graph_admission import TrussGraphAdmission
from ashlar_host.driver import NativeDriver
from ashlar_host.delta_custody import DeltaTarget
from ashlar_host.local_current_carrier_profile import (
    _observed_role, _protocol, SDK0102_PROFILE, apply_local_writer_settings,
    create_local_current_xxhash64_tables, create_local_current_xxhash64_sdk0102_tables,
    verify_local_current_profile,
    verify_local_writer_settings,
)
from ashlar_host.truss_note_publication import native_xxhash64,graph_expected_rows

import test_truss_typed_admission


class LocalCurrentXxhash64ProfileTests(unittest.TestCase):
    def test_protocol_uses_shared_configured_local_reader_profile(self):
        detail={'id':'6212b33d-e246-40d0-8c01-46e45dd2fd6b','format':'delta',
                'minReaderVersion':1,'minWriterVersion':7,
                'tableFeatures':['domainMetadata','clustering','invariants','appendOnly']}
        observed=_protocol(detail,detail['id'])
        self.assertEqual(observed,{
            'uuid':detail['id'],'profile':'ashlar-configured-local-delta/0.1',
            'reader_version':1,'writer_version':7,
            'features':['appendOnly','clustering','domainMetadata','invariants']})

    def test_native_long_type_uses_umf_delta_type_name(self):
        try:
            from pyspark.sql.types import LongType, StringType, TimestampType
        except ImportError:
            self.skipTest('pinned PySpark optional extra is not installed')
        data_types=(('source_system',StringType(),False),('type_id',LongType(),False),
                    ('published_at',TimestampType(),False))
        fields=[SimpleNamespace(name=name,dataType=data_type,nullable=nullable,metadata={})
                for name,data_type,nullable in data_types]
        spark = SimpleNamespace(read=SimpleNamespace(format=lambda _: SimpleNamespace(
            load=lambda _: SimpleNamespace(schema=SimpleNamespace(fields=fields)))))
        target_uuid=str(uuid.uuid4())
        detail = {'id':target_uuid,'clusteringColumns':[],'partitionColumns':[],
                  'properties':{},'minReaderVersion':'1','minWriterVersion':'7',
                  'tableFeatures':[]}
        with tempfile.TemporaryDirectory() as folder:
            path=Path(folder)/'object_current';path.mkdir()
            with patch('ashlar_host.local_current_carrier_profile._detail',return_value=detail), \
                 patch('ashlar_host.local_current_carrier_profile._protocol',return_value={}):
                target, observed = _observed_role(spark,'object_current','local.graph.object_current',
                    path,(('source_system','STRING',False),('type_id','BIGINT',False),
                    ('published_at','TIMESTAMP',False)),
                    {'clusterBy':[],'partitionBy':[],'properties':{}})
        self.assertEqual(target.uuid,target_uuid)
        self.assertEqual(observed['fields'],[['source_system','STRING',False],
            ['type_id','BIGINT',False],['published_at','TIMESTAMP',False]])
        self.assertEqual(LongType().simpleString(),'bigint')
        self.assertEqual(LongType().typeName(),'long')

    def test_explicit_profile_changes_only_selected_physical_hash_types(self):
        legacy = local_current_columns(RESOURCE_ROOT)
        selected = local_current_columns(RESOURCE_ROOT,
                                         'ashlar-delta/0.4-xxhash64')
        self.assertEqual(legacy['object_current'][0], ('source_system', 'STRING'))
        self.assertEqual(dict(legacy['object_current'])['lookup_hash'], 'STRING')
        self.assertEqual(dict(selected['object_current'])['lookup_hash'], 'BIGINT')
        self.assertEqual(dict(selected['edge_current'])['lookup_hash'], 'BIGINT')
        self.assertIn('phase', dict(selected['attempts']))
        with self.assertRaises(ValueError):
            local_current_columns(RESOURCE_ROOT, 'ashlar-delta/0.5')

    def test_typed_graph_plan_uses_native_xxhash_and_typed_identity_keys(self):
        batch, catalogs = test_truss_typed_admission.Tests().fixture(
            'decimal', 'required', {'kind': 'decimal', 'text': '1.2300'})
        admission = TrussGraphAdmission(batch, catalogs)
        tables = {role: 'local.trussgraph.' + role for role in TABLES}
        stamp='2026-10-22T00:00:00+00:00'
        after, steps = graph_sql_plan(empty_state(), batch, tables,
            materialized_at=stamp, schema_policy=admission.admit,
            native_scalar_profile='typed',
            lookup_hash_profile='spark-xxhash64-typed-key/0.1')
        merge = next(step for step in steps if step['statement'].startswith('MERGE INTO'))
        insert = next(step for step in steps if 'xxhash64(' in step['statement'])
        self.assertIn('type_id:BIGINT,id:BIGINT', merge['statement'])
        self.assertIn('t.type_id=s.type_id', merge['statement'])
        self.assertIn('xxhash64(CAST(r.source_system AS STRING),CAST(r.type_id AS BIGINT),CAST(r.id AS BIGINT)) AS lookup_hash', insert['statement'])
        self.assertTrue(all(type(row['type_id']) is int and type(row['id']) is int
                            for row in json.loads(merge['parameters']['keys'])))
        typed_tables={role:'local.trussgraph.'+role for role in
                      ('object_current','edge_current','tombstone','whole_source_history')}
        selected,elisions=local_effect_plan(steps,
            {'object_current':[],'edge_current':[]},typed_tables,
            lookup_hash_profile='spark-xxhash64-typed-key/0.1')
        self.assertEqual(sum(step['statement'].startswith('MERGE INTO') for step in selected),0)
        self.assertTrue(elisions)
        self.assertTrue(all(type(key['type_id'])is int and type(key['id'])is int
                            for item in elisions for key in item['source_keys']))
        columns=local_current_columns(RESOURCE_ROOT,'ashlar-delta/0.4-xxhash64')
        class Result:
            def __init__(self,rows):self.rows=rows
            def collect(self):return self.rows
        class Row:
            def __init__(self,value):self.value=value
            def asDict(self,recursive=True):return self.value
        class Spark:
            statements=[]
            def sql(self,statement,args):
                self.statements.append(statement)
                inputs=json.loads(args['keys'])
                hash_rows=[Row({**row,'lookup_hash':-17}) for row in inputs]
                return Result(hash_rows)
        native=Spark()
        hashes=native_xxhash64(native,admission.parsed.changes,after)
        self.assertTrue(native.statements)
        self.assertTrue(all('xxhash64(CAST(k.source_system AS STRING),CAST(k.' in statement
                            and ' AS BIGINT),CAST(k.id AS BIGINT)) AS lookup_hash' in statement
                            for statement in native.statements))
        expected=graph_expected_rows(
            {'object_current':[],'edge_current':[],'tombstone':[],'whole_source_history':[]},
            after,admission.parsed.changes,batch,columns,stamp,admission.parsed.event_bytes,
            admission.parsed.edge_order_keys,lookup_hashes=hashes)
        for role in ('object_current','edge_current'):
            for row in expected[role]:
                self.assertIs(type(row['id']),str)
                self.assertIs(type(row['lookup_hash']),str)
                self.assertIs(type(row['entity_version']),str)
                self.assertEqual(str(int(row['lookup_hash'])),row['lookup_hash'])

    def test_typed_zero_match_elision_requires_exact_typed_key_shape(self):
        table = 'local.trussgraph.object_current'
        quoted = '`local`.`trussgraph`.`object_current`'
        statement = ('MERGE INTO ' + quoted + " t USING (SELECT k.* FROM (SELECT explode(from_json(:keys,'"
            + 'ARRAY<STRUCT<source_system:STRING,type_id:BIGINT,id:BIGINT>>'
            + "')) k)) s ON t.source_system=s.source_system AND t.type_id=s.type_id AND t.id=s.id WHEN MATCHED THEN DELETE")
        step = {'statement': statement,
                'parameters': {'keys': '[{"source_system":"s","type_id":7,"id":11}]'}}
        selected, elisions = local_effect_plan([step],
            {'object_current': [], 'edge_current': []},
            {'object_current': table, 'edge_current': 'local.trussgraph.edge_current',
             'tombstone': 'local.trussgraph.tombstone',
             'whole_source_history': 'local.trussgraph.whole_source_history'},
            lookup_hash_profile='spark-xxhash64-typed-key/0.1')
        self.assertEqual(selected, [])
        self.assertEqual(elisions[0]['source_keys'], [{'source_system': 's', 'type_id': 7, 'id': 11}])
        malformed = dict(step, parameters={'keys': '[{"source_system":"s","type_id":"7","id":11}]'})
        with self.assertRaises(ValueError):
            local_effect_plan([malformed], {'object_current': [], 'edge_current': []},
                {'object_current': table, 'edge_current': 'local.trussgraph.edge_current',
                 'tombstone': 'local.trussgraph.tombstone',
                 'whole_source_history': 'local.trussgraph.whole_source_history'},
                lookup_hash_profile='spark-xxhash64-typed-key/0.1')
        typed_prior={'object_current':[{'source_system':'s','type_id':7,'id':11,
            'lookup_hash':-17}], 'edge_current':[]}
        selected,elisions=local_effect_plan([step],typed_prior,
            {'object_current':table,'edge_current':'local.trussgraph.edge_current',
             'tombstone':'local.trussgraph.tombstone','whole_source_history':'local.trussgraph.whole_source_history'},
            lookup_hash_profile='spark-xxhash64-typed-key/0.1')
        self.assertEqual(selected,[step]);self.assertEqual(elisions,[])
        for bad in ({'source_system':'s','type_id':True,'id':11},
                    {'source_system':'s','type_id':1<<63,'id':11}):
            with self.assertRaises(ValueError):
                local_effect_plan([step],{'object_current':[bad],'edge_current':[]},
                    {'object_current':table,'edge_current':'local.trussgraph.edge_current',
                     'tombstone':'local.trussgraph.tombstone','whole_source_history':'local.trussgraph.whole_source_history'},
                    lookup_hash_profile='spark-xxhash64-typed-key/0.1')

    def test_incremental_affected_planner_uses_shared_typed_zero_match_selection(self):
        from ashlar_host.managed_current_incremental import _affected_effect_plan
        table='local.trussgraph.object_current';quoted='`local`.`trussgraph`.`object_current`'
        statement=('MERGE INTO '+quoted+" t USING (SELECT k.* FROM (SELECT explode(from_json(:keys,'"
            +'ARRAY<STRUCT<source_system:STRING,type_id:BIGINT,id:BIGINT>>'
            +"')) k)) s ON t.source_system=s.source_system AND t.type_id=s.type_id AND t.id=s.id WHEN MATCHED THEN DELETE")
        step={'statement':statement,'parameters':{'keys':'[{"source_system":"s","type_id":7,"id":11}]'}}
        tables={'object_current':table,'edge_current':'local.trussgraph.edge_current',
            'tombstone':'local.trussgraph.tombstone','whole_source_history':'local.trussgraph.whole_source_history'}
        empty={'object_current':[],'edge_current':[]}
        selected,elisions=_affected_effect_plan([step],empty,tables,
            lookup_hash_profile='spark-xxhash64-typed-key/0.1')
        self.assertEqual(selected,[]);self.assertEqual(len(elisions),1)
        self.assertEqual(set(elisions[0]),{'ordinal','profile','table','sourceKeys',
            'observedAffectedRowsSha256','matchedRows'})
        self.assertEqual(elisions[0]['profile'],
            'ashlar-managed-current-incremental/0.1/affected-key-zero-match')
        native_int_prior={'object_current':[{'source_system':'s','type_id':7,'id':11}],
                          'edge_current':[]}
        selected,elisions=_affected_effect_plan([step],native_int_prior,tables,
            lookup_hash_profile='spark-xxhash64-typed-key/0.1')
        self.assertEqual(selected,[step]);self.assertEqual(elisions,[])
        from datetime import datetime,timezone
        unrelated={'source_system':'s','type_id':99,'id':99,
            'published_at':datetime(2026,11,3,6,0,9,790503,tzinfo=timezone.utc)}
        selected,elisions=_affected_effect_plan([step],
            {'object_current':[unrelated],'edge_current':[]},tables,
            lookup_hash_profile='spark-xxhash64-typed-key/0.1')
        self.assertEqual(selected,[]);self.assertEqual(len(elisions),1)
        expected_digest=__import__('hashlib').sha256(
            json.dumps([{'id':99,'published_at':'2026-11-03T06:00:09.790503+00:00',
                'source_system':'s','type_id':99}],sort_keys=True,separators=(',',':')).encode()).hexdigest()
        self.assertEqual(elisions[0]['observedAffectedRowsSha256'],expected_digest)

    def test_xxhash64_driver_refuses_other_current_truss_versions(self):
        transport=SimpleNamespace(installation_profile={
            'physical_profile':'ashlar-delta/0.4-xxhash64',
            'lookup_hash_profile':'spark-xxhash64-typed-key/0.1'})
        columns={role:(('lookup_hash','BIGINT'),) for role in
                 ('object_current','edge_current','tombstone','whole_source_history')}
        with self.assertRaises(PermissionError):
            NativeDriver(transport,None,None,{}, {}, (), columns,
                source_admission=SimpleNamespace(current_truss_version='0.0.45'),
                lookup_hash_profile='spark-xxhash64-typed-key/0.1')

    def test_umf_six_role_ddl_loop_is_closed_with_inert_spark(self):
        class Spark:
            def __init__(self):
                self.statements=[]
                self.conf=self.Conf()
            class Conf:
                value=None
                def set(self,key,value):self.value=(key,value)
                def get(self,key):return self.value[1] if self.value and self.value[0]==key else None
            def sql(self,statement):
                self.statements.append(statement)

        with tempfile.TemporaryDirectory() as temporary:
            output=Path(temporary).resolve()/'publication'
            output.mkdir()
            roles=('object_current','edge_current','tombstone','whole_source_history','attempts','manifest')
            tables={role:'local.trussgraph.'+role for role in roles}
            spark=Spark()
            observed=[]
            def inert_observation(spark,carrier_role,table,path,fields,layout,field_metadata=None):
                self.assertEqual(path.parent,output)
                self.assertTrue(fields)
                self.assertEqual(len(field_metadata),len(fields))
                path.mkdir()
                observed.append((carrier_role,table,layout))
                return DeltaTarget(table,path,'uuid-'+carrier_role),{
                    'carrier_role':carrier_role,'table':table,'path':str(path),
                    'uuid':'uuid-'+carrier_role,'fields':[list(field) for field in fields],
                    'field_metadata':[dict(item) for item in field_metadata],
                    'protocol':{},'clustering_columns':layout.get('clusterBy',[]),
                    'partition_columns':layout.get('partitionBy',[]),
                    'layout_properties':layout.get('properties',{})}
            spark=Spark()
            with patch('ashlar_host.local_current_carrier_profile._observed_role',
                       side_effect=inert_observation):
                targets,profile,columns=create_local_current_xxhash64_tables(spark,output,tables)
            self.assertEqual(len(targets),6)
            self.assertEqual(profile['profile'],'ashlar-local-current-installation-profile/0.1')
            self.assertEqual(profile['umf_revision'],'2ede4c879bea5db13794a6fa30e67c821306c17f')
            self.assertEqual(len(observed),6)
            self.assertEqual(len(spark.statements),6)
            self.assertEqual(set(profile['roles']),set(roles))
            self.assertEqual(set(columns),set(roles))
            self.assertLessEqual(len(json.dumps(profile,sort_keys=True,separators=(',',':')).encode()),65536)
            self.assertEqual(spark.conf.get('spark.sql.parquet.compression.codec'),'zstd')
            self.assertTrue(all(statement.startswith('CREATE TABLE delta.`')
                                and 'USING DELTA' in statement and ' LOCATION ' not in statement
                                for statement in spark.statements))

    def test_sdk0102_creator_uses_rust_core_and_closed_six_role_profile(self):
        try:
            import umf  # noqa: F401
        except ImportError:
            self.skipTest('pinned UMF Core 0.10.24 optional runtime is not installed')
        from ashlar_host.configured_local_delta4_publication import _valid_installation_profile_identity
        from ashlar_host.delta_custody import DeltaTarget, _retained_installation_profile
        class Conf:
            value=None
            def set(self,key,value):self.value=(key,value)
            def get(self,key):return self.value[1] if self.value and self.value[0]==key else None
        class Spark:
            def __init__(self):self.statements=[];self.conf=Conf()
            def sql(self,statement):self.statements.append(statement)
        with tempfile.TemporaryDirectory() as temporary:
            output=Path(temporary).resolve()/'sdk0102';output.mkdir()
            roles=('object_current','edge_current','tombstone','whole_source_history','attempts','manifest')
            tables={role:'local.trussgraph.'+role for role in roles}
            spark=Spark()
            def inert_observation(spark,carrier_role,table,path,fields,layout,field_metadata=None):
                path.mkdir()
                return DeltaTarget(table,path,'uuid-'+carrier_role),{
                    'carrier_role':carrier_role,'table':table,'path':str(path),
                    'uuid':'uuid-'+carrier_role,'fields':[list(field) for field in fields],
                    'field_metadata':[dict(item) for item in field_metadata],
                    'protocol':{},'clustering_columns':layout.get('clusterBy',[]),
                    'partition_columns':layout.get('partitionBy',[]),
                    'layout_properties':layout.get('properties',{})}
            with patch('ashlar_host.local_current_carrier_profile._observed_role',
                       side_effect=inert_observation):
                targets,profile,columns=create_local_current_xxhash64_sdk0102_tables(
                    spark,output,tables)
            self.assertEqual(profile['profile'],SDK0102_PROFILE)
            self.assertEqual(profile['umf_revision'],'0.10.2')
            self.assertNotIn('umf_bridge_sha256',profile)
            self.assertNotIn('umf_build_inputs_sha256',profile)
            self.assertTrue(_valid_installation_profile_identity(profile))
            self.assertEqual(_retained_installation_profile(profile,targets),profile)
            def retained_observation(_spark,carrier_role,table,path,*_args,**_kwargs):
                local_role=table.rsplit('.',1)[1]
                binding=profile['roles'][local_role]
                return DeltaTarget(table,Path(path),binding['uuid']),binding
            with patch('ashlar_host.local_current_carrier_profile._observed_role',
                       side_effect=retained_observation):
                verify_local_current_profile(spark,profile,targets,'ashlar-delta/0.4-xxhash64')
            self.assertEqual(len(targets),6)
            self.assertEqual(set(columns),set(roles))

    def test_umf_sdk_selection_dispatch_preserves_default_and_selects_sdk0102(self):
        from ashlar_host.truss_note_publication import _create_current_graph_tables
        sdk0102_candidate=object()
        with patch('ashlar_host.local_current_carrier_profile.create_local_current_xxhash64_tables',return_value='historical') as old, \
             patch('ashlar_host.local_current_carrier_profile.create_local_current_xxhash64_sdk0102_tables',return_value=sdk0102_candidate) as sdk0102:
            self.assertEqual(_create_current_graph_tables('spark','out',{},'ashlar-delta/0.4-xxhash64',None),'historical')
            self.assertIs(_create_current_graph_tables('spark','out',{},'ashlar-delta/0.4-xxhash64','0.10.2'),sdk0102_candidate)
        old.assert_called_once_with('spark','out',{})
        sdk0102.assert_called_once_with('spark','out',{})
        with self.assertRaises(ValueError):
            _create_current_graph_tables('spark','out',{},'ashlar-delta/0.4-xxhash64','0.9.0')
        with self.assertRaises(ValueError):
            _create_current_graph_tables('spark','out',{},'ashlar-delta/0.3','0.10.0')
        from ashlar_host.truss_note_publication import publish_graph_pages
        with patch('ashlar_host.truss_note_publication.publish_note_pages',return_value={'ok':True}) as publish:
            result=publish_graph_pages('spark','output',connection_factory=lambda:None,
                consumer_id='consumer',feed='feed',carrier_profile='ashlar-delta/0.4-xxhash64',
                umf_sdk_version='0.10.2')
        self.assertEqual(result,{'ok':True})
        self.assertEqual(publish.call_args.kwargs['umf_sdk_version'],'0.10.2')

    def test_writer_settings_apply_before_work_and_reopen_verification_never_repairs(self):
        class Conf:
            def __init__(self, value): self.value=value
            def set(self, key, value): self.value=value
            def get(self, key): return self.value
        spark=SimpleNamespace(conf=Conf('zstd'))
        verify_local_writer_settings(spark)
        apply_local_writer_settings(spark)
        spark.conf.value='snappy'
        with self.assertRaises(ValueError): verify_local_writer_settings(spark)
        self.assertEqual(spark.conf.value,'snappy')

    def test_publication_version_follows_selected_installation_profile(self):
        driver=object.__new__(NativeDriver)
        driver.lookup_hash_profile='spark-xxhash64-typed-key/0.1'
        driver.transport=SimpleNamespace(installation_profile={
            'physical_profile':'ashlar-delta/0.4-xxhash64',
            'lookup_hash_profile':'spark-xxhash64-typed-key/0.1'})
        self.assertEqual(driver._selected_publication_profile(),'ashlar-delta/0.4-xxhash64')
        driver.lookup_hash_profile='sha256-json-v1'
        driver.transport=SimpleNamespace(installation_profile=None)
        self.assertEqual(driver._selected_publication_profile(),'ashlar-delta/0.3')
        driver.transport=SimpleNamespace(installation_profile={
            'physical_profile':'ashlar-delta/0.4-xxhash64'})
        with self.assertRaises(PermissionError):driver._selected_publication_profile()

    def _fake_core_dist(self, direct_url_text, root=None, record_text=None, version=None):
        from ashlar_host.local_current_delta4_umf_sdk0102 import CORE_VERSION, CORE_DIST_INFO
        selected_version = CORE_VERSION if version is None else version
        if root is None:
            directory = tempfile.TemporaryDirectory()
            self.addCleanup(directory.cleanup)
            root = Path(directory.name)
        dist_info = root / CORE_DIST_INFO
        dist_info.mkdir(exist_ok=True)
        for name, content in [('direct_url.json', direct_url_text), ('RECORD', record_text)]:
            path = dist_info / name
            if content is None:
                path.unlink(missing_ok=True)
            else:
                path.write_text(content, encoding='utf-8')

        class FakeDist:
            version = selected_version

            def locate_file(self, rel):
                return root / rel

        return FakeDist()

    def test_sdk0102_provenance_refuses_malformed_or_missing_archive_info(self):
        from ashlar_host import local_current_delta4_umf_sdk0102 as mod
        key = ('linux', 'x86_64')
        expected_url = mod.CORE_WHEEL_URL[key]
        expected_sha = mod.CORE_WHEEL_SHA256[key]
        cases = (
            None,
            '[]',
            '{"url": "' + expected_url + '"}',
            json.dumps({'url': expected_url, 'archive_info': None}),
            json.dumps({'url': expected_url, 'archive_info': []}),
            json.dumps({'url': expected_url, 'archive_info': 'bad'}),
            json.dumps({'url': expected_url, 'archive_info': 123}),
            json.dumps({'url': expected_url, 'archive_info': {'extra': True}}),
            ('{"url": "' + expected_url + '", "archive_info": {"hashes": {"sha256": "'
             + '0' * 64 + '"}}, "archive_info": {}}'),
            json.dumps({'url': expected_url, 'archive_info': {}, 'dir_info': {}}),
            json.dumps({'url': expected_url, 'archive_info': {}, 'vcs_info': {}}),
            json.dumps({'url': expected_url, 'archive_info': {'hashes': {'sha256': expected_sha}},
                        'subdirectory': 'sub'}),
        )
        with patch.object(mod.sys, 'platform', 'linux'), \
             patch.object(mod.platform, 'machine', return_value='x86_64'):
            for idx, payload in enumerate(cases):
                with self.subTest(case=idx):
                    dist = self._fake_core_dist(payload)
                    with patch.object(mod.importlib.metadata, 'distribution', return_value=dist):
                        with self.assertRaises(ValueError):
                            mod.selected_platform_artifacts()

    def test_sdk0102_provenance_refuses_malformed_or_conflicting_hashes(self):
        from ashlar_host import local_current_delta4_umf_sdk0102 as mod
        key = ('linux', 'x86_64')
        expected_url = mod.CORE_WHEEL_URL[key]
        expected_sha = mod.CORE_WHEEL_SHA256[key]
        wrong_sha = '0' * 64
        cases = (
            {'url': expected_url, 'archive_info': {'hashes': 'bad'}},
            {'url': expected_url, 'archive_info': {'hashes': []}},
            {'url': expected_url, 'archive_info': {'hashes': None}},
            {'url': expected_url, 'archive_info': {'hashes': {}}},
            {'url': expected_url, 'archive_info': {'hashes': {'md5': 'abc'}}},
            {'url': expected_url, 'archive_info': {'hashes': {'sha256': None}}},
            {'url': expected_url, 'archive_info': {'hashes': {'sha256': 123}}},
            {'url': expected_url, 'archive_info': {'hashes': {'sha256': wrong_sha}}},
            {'url': expected_url, 'archive_info': {'hashes': {'sha256': expected_sha, 'md5': ''}}},
            {'url': expected_url, 'archive_info': {'hash': None}},
            {'url': expected_url, 'archive_info': {'hash': 'not-a-hash'}},
            {'url': expected_url, 'archive_info': {'hash': 'md5=' + expected_sha}},
            {'url': expected_url, 'archive_info': {'hash': 'sha256=' + wrong_sha}},
            {'url': expected_url, 'archive_info': {
                'hashes': {'sha256': expected_sha},
                'hash': 'sha256=' + wrong_sha,
            }},
            {'url': expected_url + '.tampered', 'archive_info': {'hashes': {'sha256': expected_sha}}},
        )
        with patch.object(mod.sys, 'platform', 'linux'), \
             patch.object(mod.platform, 'machine', return_value='x86_64'):
            for idx, payload in enumerate(cases):
                with self.subTest(case=idx):
                    dist = self._fake_core_dist(json.dumps(payload))
                    with patch.object(mod.importlib.metadata, 'distribution', return_value=dist):
                        with self.assertRaises(ValueError):
                            mod.selected_platform_artifacts()

    def test_sdk0102_provenance_accepts_matching_pip_archive_info(self):
        from ashlar_host import local_current_delta4_umf_sdk0102 as mod
        key = ('linux', 'x86_64')
        expected_url = mod.CORE_WHEEL_URL[key]
        expected_sha = mod.CORE_WHEEL_SHA256[key]
        expected_sdk = mod.SDK_ARCHIVE_SHA256[key]
        cases = (
            {'url': expected_url, 'archive_info': {
                'hashes': {'sha256': expected_sha},
                'hash': 'sha256=' + expected_sha,
            }},
            {'url': expected_url, 'archive_info': {'hashes': {'sha256': expected_sha}}},
            {'url': expected_url, 'archive_info': {'hash': 'sha256=' + expected_sha}},
        )
        with patch.object(mod.sys, 'platform', 'linux'), \
             patch.object(mod.platform, 'machine', return_value='x86_64'):
            for idx, payload in enumerate(cases):
                with self.subTest(case=idx):
                    dist = self._fake_core_dist(json.dumps(payload))
                    with patch.object(mod.importlib.metadata, 'distribution', return_value=dist):
                        self.assertEqual(
                            mod.selected_platform_artifacts(),
                            {'sdk_archive_sha256': expected_sdk, 'core_wheel_sha256': expected_sha},
                        )

    def test_sdk0102_provenance_uv_empty_archive_info_requires_installed_custody(self):
        import base64
        import hashlib
        from ashlar_host import local_current_delta4_umf_sdk0102 as mod
        key = ('linux', 'x86_64')
        expected_url = mod.CORE_WHEEL_URL[key]
        expected_sha = mod.CORE_WHEEL_SHA256[key]
        expected_sdk = mod.SDK_ARCHIVE_SHA256[key]
        direct_url = json.dumps({'url': expected_url, 'archive_info': {}})

        def record_row(root, rel):
            raw = (root / rel).read_bytes()
            digest = ('sha256='
                      + base64.urlsafe_b64encode(hashlib.sha256(raw).digest())
                      .rstrip(b'=').decode('ascii'))
            return (rel, digest, str(len(raw)))

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            pkg = root / 'umf'
            dist_info = root / mod.CORE_DIST_INFO
            pkg.mkdir()
            dist_info.mkdir()
            (pkg / '__init__.py').write_bytes(b'__version__ = "0.10.24"\n')
            (dist_info / 'METADATA').write_bytes(b'Name: umf-core\nVersion: 0.10.24\n')
            (dist_info / 'INSTALLER').write_bytes(b'uv\n')
            (dist_info / 'direct_url.json').write_text(direct_url, encoding='utf-8')
            wheel_entries = sorted([
                record_row(root, 'umf/__init__.py'),
                record_row(root, f'{mod.CORE_DIST_INFO}/METADATA'),
            ])
            canonical = '\n'.join(f'{r},{d},{s}' for r, d, s in wheel_entries).encode('utf-8')
            pinned_record_sha = hashlib.sha256(canonical).hexdigest()
            record_lines = [f'{r},{d},{s}' for r, d, s in wheel_entries] + [
                f'{mod.CORE_DIST_INFO}/INSTALLER,,',
                f'{mod.CORE_DIST_INFO}/direct_url.json,,',
                f'{mod.CORE_DIST_INFO}/RECORD,,',
            ]
            record_text = '\n'.join(record_lines) + '\n'
            (dist_info / 'RECORD').write_text(record_text, encoding='utf-8')

            with patch.object(mod.sys, 'platform', 'linux'), \
                 patch.object(mod.platform, 'machine', return_value='x86_64'), \
                 patch.dict(mod.CORE_WHEEL_RECORD_SHA256, {key: pinned_record_sha}), \
                 patch.object(mod, 'CORE_WHEEL_RECORD_COUNT', len(wheel_entries)):
                dist = self._fake_core_dist(direct_url, root=root, record_text=record_text)
                with patch.object(mod.importlib.metadata, 'distribution', return_value=dist):
                    self.assertEqual(
                        mod.selected_platform_artifacts(),
                        {'sdk_archive_sha256': expected_sdk, 'core_wheel_sha256': expected_sha},
                    )

                pycache = pkg / '__pycache__'
                pycache.mkdir()
                pyc = Path(py_compile.compile(str(pkg / '__init__.py'), doraise=True))
                pyc_record_text = record_text + f'{pyc.relative_to(root).as_posix()},,\n'
                dist_pyc = self._fake_core_dist(direct_url, root=root, record_text=pyc_record_text)
                with patch.object(mod.importlib.metadata, 'distribution', return_value=dist_pyc):
                    self.assertEqual(
                        mod.selected_platform_artifacts(),
                        {'sdk_archive_sha256': expected_sdk, 'core_wheel_sha256': expected_sha},
                    )
                    pyc.write_bytes(pyc.read_bytes() + b'\0')
                    with self.assertRaisesRegex(ValueError, 'installation custody differs'):
                        mod.selected_platform_artifacts()
                pyc.unlink()
                pycache.rmdir()

                dist_missing_record = self._fake_core_dist(direct_url, root=root, record_text=None)
                with patch.object(mod.importlib.metadata, 'distribution', return_value=dist_missing_record):
                    with self.assertRaises(ValueError):
                        mod.selected_platform_artifacts()

                self._fake_core_dist(direct_url, root=root, record_text=record_text)
                original_init = (pkg / '__init__.py').read_bytes()
                (pkg / '__init__.py').write_bytes(b'__version__ = "tampered"\n')
                with patch.object(mod.importlib.metadata, 'distribution', return_value=dist):
                    with self.assertRaises(ValueError):
                        mod.selected_platform_artifacts()

                tampered_entries = sorted([
                    record_row(root, 'umf/__init__.py'),
                    record_row(root, f'{mod.CORE_DIST_INFO}/METADATA'),
                ])
                tampered_record = '\n'.join(
                    [f'{r},{d},{s}' for r, d, s in tampered_entries]
                    + [f'{mod.CORE_DIST_INFO}/RECORD,,']
                ) + '\n'
                dist_rebuilt = self._fake_core_dist(direct_url, root=root, record_text=tampered_record)
                with patch.object(mod.importlib.metadata, 'distribution', return_value=dist_rebuilt):
                    with self.assertRaises(ValueError):
                        mod.selected_platform_artifacts()
                (pkg / '__init__.py').write_bytes(original_init)
                self._fake_core_dist(direct_url, root=root, record_text=record_text)

                rogue = pkg / 'rogue.py'
                rogue.write_bytes(b'pass\n')
                with patch.object(mod.importlib.metadata, 'distribution', return_value=dist):
                    with self.assertRaises(ValueError):
                        mod.selected_platform_artifacts()
                rogue.unlink()

                target = root / 'outside.py'
                target.write_bytes(original_init)
                (pkg / '__init__.py').unlink()
                (pkg / '__init__.py').symlink_to(target)
                with patch.object(mod.importlib.metadata, 'distribution', return_value=dist):
                    with self.assertRaises(ValueError):
                        mod.selected_platform_artifacts()

    def test_sdk0102_provenance_refuses_nonempty_secondary_hash_and_oversized_url(self):
        from ashlar_host import local_current_delta4_umf_sdk0102 as mod
        key = ('linux', 'x86_64')
        url = mod.CORE_WHEEL_URL[key]
        sha = mod.CORE_WHEEL_SHA256[key]
        payloads = [
            json.dumps({'url': url, 'archive_info': {'hashes': {
                'sha256': sha, 'sha512': 'malformed',
            }}}),
            json.dumps({'url': url, 'archive_info': {'hashes': {'sha256': sha}}})
            + ' ' * mod._MAX_DIRECT_URL_BYTES,
        ]
        with patch.object(mod.sys, 'platform', 'linux'), \
             patch.object(mod.platform, 'machine', return_value='x86_64'):
            for payload in payloads:
                with self.subTest(length=len(payload)):
                    dist = self._fake_core_dist(payload)
                    with patch.object(mod.importlib.metadata, 'distribution', return_value=dist):
                        with self.assertRaises(ValueError):
                            mod.selected_platform_artifacts()

    def test_sdk0102_installed_custody_refuses_invalid_files_and_walk_errors(self):
        import base64
        import hashlib
        from ashlar_host import local_current_delta4_umf_sdk0102 as mod
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            pkg = root / 'umf'
            pkg.mkdir()
            source = pkg / 'example.py'
            raw = b'"""Synthetic module."""\nassert True\n'
            source.write_bytes(raw)
            digest = base64.urlsafe_b64encode(hashlib.sha256(raw).digest()).rstrip(b'=').decode()
            row = f'umf/example.py,sha256={digest},{len(raw)}'
            record = row + f'\n{mod.CORE_DIST_INFO}/RECORD,,\n'
            record_sha = hashlib.sha256(row.encode()).hexdigest()
            dist = self._fake_core_dist('{}', root=root, record_text=record)
            record_path = root / mod.CORE_DIST_INFO / 'RECORD'

            def verify():
                mod._verify_installed_core_distribution_custody(dist, record_sha)

            with patch.object(mod, 'CORE_WHEEL_RECORD_COUNT', 1):
                verify()
                with patch.object(mod.sys, 'pycache_prefix', str(root / 'external-cache')):
                    with self.assertRaisesRegex(ValueError, 'caches inside the installed package'):
                        verify()
                record_path.write_text(record + ' ' * mod._MAX_RECORD_BYTES)
                with self.assertRaises(ValueError):
                    verify()
                record_path.write_text(record)
                source.unlink()
                with self.assertRaises(ValueError):
                    verify()
                source.write_bytes(raw)

                def failed_walk(*args, onerror, **kwargs):
                    onerror(PermissionError('unreadable directory'))

                with patch.object(mod.os, 'walk', side_effect=failed_walk):
                    with self.assertRaises(ValueError):
                        verify()

                for mode, optimization in product(py_compile.PycInvalidationMode, range(3)):
                    with self.subTest(mode=mode, optimization=optimization):
                        pyc = Path(py_compile.compile(str(source), doraise=True,
                                                     optimize=optimization,
                                                     invalidation_mode=mode))
                        verify()
                        original = pyc.read_bytes()
                        for invalid_cache in (original[:8] + bytes(8) + original[16:],
                                              original[:16], original[:16] + b'\0' * 8):
                            pyc.write_bytes(invalid_cache)
                            with self.assertRaisesRegex(ValueError, 'installation custody differs'):
                                verify()
                        pyc.write_bytes(original)
                        rogue = pyc.with_name(pyc.name.replace('example.', 'rogue.'))
                        pyc.rename(rogue)
                        with self.assertRaises(ValueError):
                            verify()
                        rogue.rename(pyc)
                        pyc.unlink()
                        pyc.symlink_to(source)
                        with self.assertRaises(ValueError):
                            verify()
                        pyc.unlink()
                        os.mkfifo(pyc)
                        with self.assertRaises(ValueError):
                            verify()
                        pyc.unlink()


if __name__ == '__main__':
    unittest.main()
