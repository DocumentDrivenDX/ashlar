# SPDX-License-Identifier: MIT OR Apache-2.0
"""Fresh local Note Delta publication from actual ordinary public Truss pages."""
import base64,datetime,hashlib,json,os,time
from dataclasses import asdict
from pathlib import Path
from ashlar.apply import empty_state
from ashlar.attempt_store import DeltaAttemptStore
from ashlar.manifest import FIELDS,manifest_pin_vector
from ashlar.truss_publication import publish_truss_transaction
from ashlar.source_checkpoint import truss_checkpoint,bind_source_descriptor
from ashlar.attempt_store import verify_request_digest
from ashlar.staging import batch_row
from ashlar.stored_publisher import StoredPublisherBackend
from .truss_backend import TrussPublisherBackend
from .delta_custody import LocalDeltaTransport,DeltaTarget,encoded
from .driver import NativeDriver,PrivatePolicy,AttemptExecutor,CarrierPolicy,ManifestPort,progress_union
from .graph_sql import graph_sql_plan
from .lifecycle import finish
from .publication_planning import local_effect_plan,truss_request_for
from .resources import RESOURCE_ROOT
from .schema_rows import fixture_columns,local_current_columns
from .supply_chain_native import PrivateFiniteLease
from .truss_feed_sessions import TrussFeedSessions
from .truss_note_admission import TrussNoteAdmission



def bind_ordinary_connection(connection_factory,context):
    """Adapt the selected ordinary zero-argument factory to session context calls."""
    def ordinary(supplied):
        if supplied is not context:raise PermissionError('Original Note publication context required')
        return connection_factory()
    return ordinary


def _native_scalar_profile(admission,graph):
    """Only graph admissions select typed scalar planning; Note stays STRING."""
    return 'typed'if graph and getattr(admission,'typed',False)else'string'


def validate_expected_first_page_shape(expected):
    """Check the exact durable no-ACK receipt fields before source access."""
    fields={'profile','page_sha256','page_bytes','outcome','writer_xid','consumer_id','registration_id','prior_sha256'}
    if type(expected)is not dict or set(expected)!=fields or expected.get('profile')!='ashlar-truss-first-page-binding/0.1':
        raise ValueError('Exact closed previously observed first-page binding required')
    for name in ('page_sha256','prior_sha256'):
        value=expected[name]
        if type(value)is not str or len(value)!=64 or any(c not in '0123456789abcdef' for c in value):
            raise ValueError('Canonical first-page digest required')
    if (type(expected['page_bytes'])is not int or expected['page_bytes']<1
            or any(type(expected[name])is not str or not expected[name]
                   for name in ('outcome','writer_xid','consumer_id','registration_id'))):
        raise ValueError('Exact first-page metadata required')
    return expected


def validate_expected_first_page(page, expected):
    """Bind a genuine public FeedPage to the prior immutable no-ACK receipt."""
    expected=validate_expected_first_page_shape(expected)
    prior=json.loads(page.prior.content)
    if (len(page.content)!=expected['page_bytes'] or hashlib.sha256(page.content).hexdigest()!=page.sha256
            or page.sha256!=expected['page_sha256'] or page.outcome!=expected['outcome']
            or page.writer_xid!=expected['writer_xid'] or page.consumer_id!=expected['consumer_id']
            or page.registration_id!=expected['registration_id']
            or hashlib.sha256(page.prior.content).hexdigest()!=expected['prior_sha256']
            or prior.get('consumerId')!=expected['consumer_id']
            or prior.get('registrationId')!=expected['registration_id']
            or prior.get('nextXid')!='0'):
        raise PermissionError('Current Truss page no longer matches the previously observed first genesis page')


def validate_deferred_ack_pair(request, descriptor, *, expected_publication_id):
    """Bind the original request digest to its committed manifest before retaining an ACK intent."""
    digest=verify_request_digest(dict(request))
    if expected_publication_id!='truss-graph-'+digest:
        raise PermissionError('Committed graph publication identity differs from original Truss request digest')
    bind_source_descriptor(request,descriptor,expected_publication_id=expected_publication_id)
    return digest


def register_note_consumer(connection_factory,consumer_id,reader_role):
    """Administrator registers the selected distinct Delta consumer; caller commits."""
    from truss import Ok,CatalogRuntimeConfiguration,create_reference_assembly,adopt_psycopg_host
    from truss.feed import FeedConsumer
    with connection_factory()as connection:
        connection.execute('SET TRANSACTION ISOLATION LEVEL READ COMMITTED')
        connection.execute("SET LOCAL statement_timeout = '15000ms'")
        host=adopt_psycopg_host(connection);assembly=None;primary=None;registration=None
        def value(result):
            if not isinstance(result,Ok):raise ValueError('Public Truss registration refused')
            return result.value
        try:
            tx=value(host.adopt_transaction());assembly=value(create_reference_assembly(CatalogRuntimeConfiguration(),host))
            registration=value(assembly.register_feed_consumer_in_transaction(tx,consumer_id=consumer_id,reader_role=reader_role))
            if not isinstance(registration,FeedConsumer):raise ValueError('Actual complete registration required')
        except BaseException as error:primary=error
        def detach():
            if not host.detach():raise ValueError('Registration host detach refused')
        finish(primary,([assembly.dispose]if assembly is not None else [])+[detach])
        connection.commit()
    return registration


def read_page(connection_factory,consumer_id,*,maximum_bytes=1048576):
    if type(maximum_bytes)is not int or not 1<=maximum_bytes<=2097152:
        raise ValueError('Explicit bounded source page bytes1..2097152 required')
    from truss import Ok,CatalogRuntimeConfiguration,create_reference_assembly,adopt_psycopg_host
    from truss.feed import FeedPage
    with connection_factory()as connection:
        connection.execute('SET TRANSACTION ISOLATION LEVEL READ COMMITTED READ ONLY')
        connection.execute("SET LOCAL statement_timeout = '15000ms'")
        host=adopt_psycopg_host(connection,statement_timeout_ms=15000,operation_timeout_ms=15000);assembly=None;primary=None;page=None
        def value(result):
            if not isinstance(result,Ok):raise ValueError(f'Public Truss read refused: {getattr(result,"error",None)!r}')
            return result.value
        try:
            tx=value(host.adopt_transaction(access_mode='read_only'));assembly=value(create_reference_assembly(CatalogRuntimeConfiguration(),host))
            page=value(assembly.read_feed_in_transaction(tx,consumer_id=consumer_id,maximum_facts=4096,maximum_bytes=maximum_bytes))
            if not isinstance(page,FeedPage):raise ValueError('Actual complete Truss page required')
        except BaseException as error:primary=error
        def detach():
            if not host.detach():raise ValueError('Source host detach refused')
        finish(primary,([assembly.dispose]if assembly is not None else [])+[detach])
        connection.rollback()
    return page




def read_next_page(connection_factory,consumer_id,wait_seconds=0,*,deadline=None,maximum_bytes=1048576):
    """Poll ordinary public pages within one bounded wait; never ACK empty pages."""
    if type(wait_seconds)is not int or not 0<=wait_seconds<=60:raise ValueError('Finite wait_seconds integer 0..60 required')
    if type(maximum_bytes)is not int or not 1<=maximum_bytes<=2097152:raise ValueError('Bounded source page bytes required')
    limit=time.monotonic()+wait_seconds
    if deadline is not None:limit=min(limit,deadline)
    while True:
        page=read_page(connection_factory,consumer_id,maximum_bytes=maximum_bytes)
        if page.outcome=='transaction':return page
        remaining=limit-time.monotonic()
        if remaining<=0:return page
        time.sleep(min(1,remaining))


def validate_graph_edge_orders(previous,changes,event_bytes):
    """Validate original edge before-order against published rows before any effects."""
    events={}
    for raw in event_bytes:
        event=json.loads(raw)
        if event['operation']!='property':events[event['xid']+':'+event['seq']]=event
    known={(row['source_system'],row['rel_type_id'],row['id']):row['order_key']for row in previous['edge_current']}
    delivered={(row['feed'],row['epoch'],row['delivery_id'])for row in previous['whole_source_history']}
    def order(image):
        selected=image.get('orderKey')
        if selected=={'state':'null'}:return None
        if type(selected)is dict and set(selected)=={'state','text'}and selected['state']=='text'and type(selected['text'])is str:return selected['text']
        raise ValueError('Original closed edge order-key state required')
    for change in changes:
        if change.state.key.kind!='edge'or (change.feed,change.epoch,change.delivery_id)in delivered:continue
        key=change.state.key;identity=(key.source,str(key.type_id),str(key.id));event=events[change.delivery_id]
        if change.operation=='create':
            if identity in known:raise ValueError('Original edge creation already has published state')
            known[identity]=order(event['after'])
        else:
            if identity not in known or order(event['before'])!=known[identity]:raise ValueError('Original edge before-order differs from published current row')
            if change.operation=='delete':del known[identity]
            else:known[identity]=order(event['after'])


def graph_expected_rows(previous,state,changes,batch,columns,materialized_at,event_bytes,edge_order_keys=(),*,lookup_hashes=None):
    """Independent full source-image projection; never copy proposed SQL rows."""
    validate_graph_edge_orders(previous,changes,event_bytes)
    result=json.loads(encoded(previous));fresh=[change for change in changes if not any(row['delivery_id']==change.delivery_id and row['feed']==change.feed and row['epoch']==change.epoch for row in previous['whole_source_history'])]
    originals={}
    for raw in event_bytes:
        event=json.loads(raw);originals[event['xid']+':'+event['seq']]=raw
    delta=datetime.datetime.fromisoformat(materialized_at)-datetime.datetime(1970,1,1,tzinfo=datetime.timezone.utc)
    stamp=str((delta.days*86400+delta.seconds)*1000000+delta.microseconds)
    cursor=json.dumps({'profile':batch.profile,'cursorBase64':batch.cursor_after},separators=(',',':'))
    touched={change.state.key for change in fresh}
    orders={(key,version):order for key,version,order in edge_order_keys}
    for kind,role,typed in (('object','object_current','type_id'),('edge','edge_current','rel_type_id')):
        selected={key for key in touched if key.kind==kind}
        result[role]=[row for row in result[role]if not any((row['source_system'],row[typed],row['id'])==(key.source,str(key.type_id),str(key.id))for key in selected)]
        for key in sorted(selected):
            entity=state.current.get(key)
            if entity is None:continue
            change=next(item for item in reversed(fresh)if item.state.key==key)
            identity={'source_system':key.source,typed:key.type_id,'id':key.id}
            row={name:None for name,_ in columns[role]}
            row.update({name:str(value)for name,value in identity.items()})
            row.update(schema_revision=entity.schema_revision,entity_version=str(entity.version),props_json=entity.props_json,retained_json=entity.retained_json,source_feed=change.feed,source_epoch=change.epoch,source_cursor_json=cursor,source_delivery_id=change.delivery_id,published_at=stamp,apply_batch_id=batch.batch_id)
            if lookup_hashes is None:
                row['lookup_hash']=hashlib.sha256(json.dumps(identity,ensure_ascii=False,separators=(',',':')).encode()).hexdigest()
            else:
                token=(kind,key.source,key.type_id,key.id)
                value=lookup_hashes.get(token)
                if type(value)is not int or not -(1<<63)<=value<(1<<63):
                    raise ValueError('Exact native signed BIGINT xxhash64 expectation required')
                # LocalDeltaTransport snapshots native integral cells as canonical
                # decimal strings; keep the independent oracle in that same closed
                # snapshot representation while the stored carrier remains BIGINT.
                row['lookup_hash']=str(value)
            if kind=='object':row['logical_key_json']='[]'
            else:
                source,target=entity.endpoints
                row.update(source_type=str(source.type_id),source_id=str(source.id),target_type=str(target.type_id),target_id=str(target.id),order_key=orders[key,entity.version])
            result[role].append(row)
    for change in fresh:
        result['whole_source_history'].append({'feed':change.feed,'epoch':change.epoch,'delivery_id':change.delivery_id,'digest':change.raw_digest,'change_json':json.dumps(asdict(change),separators=(',',':')),'raw_base64':base64.b64encode(originals[change.delivery_id]).decode()})
        if change.operation=='delete':
            key=change.state.key;row={name:None for name,_ in columns['tombstone']}
            row.update(source_system=key.source,entity_kind=key.kind,type_id=str(key.type_id),id=str(key.id),entity_version=str(change.state.version),source_feed=change.feed,source_epoch=change.epoch,source_cursor_json=cursor,source_delivery_id=change.delivery_id)
            result['tombstone'].append(row)
    return result



def note_expected_rows(previous,state,changes,batch,columns,materialized_at,event_bytes):
    return graph_expected_rows(previous,state,changes,batch,columns,materialized_at,event_bytes)


def native_xxhash64(spark,changes,state):
    """Compute exact expected `.4` hashes with the same native Spark function."""
    result={}
    for kind,typed in (('object','type_id'),('edge','rel_type_id')):
        keys=sorted({(change.state.key.source,change.state.key.type_id,change.state.key.id)
            for change in changes if change.state.key.kind==kind and change.state.key in state.current})
        if not keys:continue
        rows=[{'source_system':source,typed:type_id,'id':entity_id}
              for source,type_id,entity_id in keys]
        schema='ARRAY<STRUCT<source_system:STRING,'+typed+':BIGINT,id:BIGINT>>'
        sql=('SELECT k.source_system AS source_system,k.'+typed+' AS '+typed+',k.id AS id,'
             'xxhash64(CAST(k.source_system AS STRING),CAST(k.'+typed+' AS BIGINT),'
             'CAST(k.id AS BIGINT)) AS lookup_hash FROM '
             "(SELECT explode(from_json(:keys,'"+schema+"')) AS k)")
        observed=spark.sql(sql,args={'keys':json.dumps(rows,separators=(',',':'))}).collect()
        if len(observed)!=len(keys):raise ValueError('Native `.4` lookup hash cardinality differs')
        for row in observed:
            item=row.asDict(recursive=True)
            key=(kind,item.get('source_system'),item.get(typed),item.get('id'))
            value=item.get('lookup_hash')
            if (key in result or type(key[1])is not str or type(key[2])is not int or type(key[3])is not int
                    or type(value)is not int or not -(1<<63)<=value<(1<<63)):
                raise ValueError('Native `.4` returned duplicate or non-BIGINT identity hash')
            result[key]=value
        expected={(kind,source,type_id,entity_id) for source,type_id,entity_id in keys}
        if {key for key in result if key[0]==kind}!=expected:
            raise ValueError('Native `.4` exact typed identity set differs')
    return result


def _create_current_graph_tables(spark, output, tables, carrier_profile, umf_sdk_version):
    """Select a versioned `.4` realization only when explicitly requested."""
    if carrier_profile != 'ashlar-delta/0.4-xxhash64':
        if umf_sdk_version is not None:
            raise ValueError('UMF SDK realization selection applies only to local `.4` graph tables')
        return None
    if umf_sdk_version not in (None, '0.5.8', '0.10.0', '0.10.1', '0.10.2'):
        raise ValueError('Explicit supported local `.4` UMF SDK version required')
    from . import local_current_carrier_profile as carrier
    creators = {
        None: carrier.create_local_current_xxhash64_tables,
        '0.5.8': carrier.create_local_current_xxhash64_sdk058_tables,
        '0.10.0': carrier.create_local_current_xxhash64_sdk010_tables,
        '0.10.1': carrier.create_local_current_xxhash64_sdk0101_tables,
        '0.10.2': carrier.create_local_current_xxhash64_sdk0102_tables,
    }
    return creators[umf_sdk_version](spark, output, tables)


def publish_graph_pages(spark,output,*,connection_factory,consumer_id,feed,maximum_pages=8,wait_seconds=0,archived_acceptance_files=(),export_graph=False,destination_id=None,maximum_page_bytes=1048576,carrier_profile='ashlar-delta/0.3',umf_sdk_version=None,defer_source_acknowledgement=False,expected_first_page=None,catalog_connection_factory=None,prepublication_source_custody=None):
    """Publish accepted scalar objects/edges with real historical catalog admission."""
    return publish_note_pages(spark,output,connection_factory=connection_factory,consumer_id=consumer_id,feed=feed,maximum_pages=maximum_pages,maximum_page_bytes=maximum_page_bytes,graph=True,wait_seconds=wait_seconds,archived_acceptance_files=archived_acceptance_files,export_graph=export_graph,destination_id=destination_id,carrier_profile=carrier_profile,umf_sdk_version=umf_sdk_version,defer_source_acknowledgement=defer_source_acknowledgement,expected_first_page=expected_first_page,catalog_connection_factory=catalog_connection_factory,prepublication_source_custody=prepublication_source_custody)


def publish_note_pages(spark,output,*,connection_factory,consumer_id,feed,maximum_pages=8,graph=False,wait_seconds=0,archived_acceptance_files=(),export_graph=False,destination_id=None,maximum_page_bytes=1048576,carrier_profile='ashlar-delta/0.3',umf_sdk_version=None,defer_source_acknowledgement=False,expected_first_page=None,catalog_connection_factory=None,prepublication_source_custody=None):
    """Read, publish and ACK up to eight pages in a fresh owned local destination.

    Registration must already exist at genesis. Partial effects remain on failure;
    this fresh-run example never resets/replaces or blindly resumes them.
    """
    if type(maximum_page_bytes)is not int or not 1<=maximum_page_bytes<=2097152:raise ValueError('Page byte budget must be 1..2097152')
    from .truss_feed_sessions import receipt_destination_id,require_truss_receipt_sdk
    receipt_destination_id(destination_id)
    if destination_id is not None:require_truss_receipt_sdk()
    output=Path(output);release=None;custody=None
    if type(export_graph)is not bool or export_graph and not graph:raise ValueError('Graph export requires graph publication and a boolean selection')
    if type(wait_seconds)is not int or not 0<=wait_seconds<=60:raise ValueError('Finite wait_seconds integer 0..60 required')
    if archived_acceptance_files and not graph:raise ValueError('Archived catalogs are selected for graph publication only')
    if type(graph)is not bool:raise ValueError('Explicit scalar graph selection required')
    if carrier_profile not in ('ashlar-delta/0.3','ashlar-delta/0.4-xxhash64') or (carrier_profile!='ashlar-delta/0.3' and not graph):
        raise ValueError('Explicit supported local graph carrier profile required')
    if umf_sdk_version is not None and (not graph or carrier_profile!='ashlar-delta/0.4-xxhash64'):
        raise ValueError('UMF SDK version selection requires local `.4` graph publication')
    if type(defer_source_acknowledgement)is not bool:
        raise ValueError('Explicit source acknowledgement lifecycle selection required')
    if defer_source_acknowledgement and (not graph or destination_id is None or maximum_pages!=1):
        raise ValueError('Deferred ACK requires one graph page and an explicit destination receipt')
    if defer_source_acknowledgement and expected_first_page is None:
        raise ValueError('Deferred ACK requires the previous exact unacknowledged page receipt')
    if prepublication_source_custody is not None and (
            not graph or not defer_source_acknowledgement or maximum_pages != 1
            or carrier_profile != 'ashlar-delta/0.4-xxhash64' or destination_id is None
            or not callable(prepublication_source_custody)):
        raise ValueError('Prepublication source custody requires one receipt-bound deferred-ACK local `.4` graph page')
    if expected_first_page is not None:
        # Validate the closed field set before any source call or output creation.
        validate_expected_first_page_shape(expected_first_page)
    if catalog_connection_factory is not None and not callable(catalog_connection_factory):raise ValueError('Explicit callable Truss catalog authority factory required')
    if not output.is_absolute()or output.parent.resolve()!=output.parent or output.exists()or any(character in str(output)for character in ('`',"'",'\\','\0','\n','\r'))or type(maximum_pages)is not int or not 1<=maximum_pages<=8 or not callable(connection_factory):raise ValueError('Fresh canonical local output and finite ordinary source selection required')
    if any(type(value)is not str or not value for value in (consumer_id,feed)):raise ValueError('Explicit original consumer/feed required')
    # Source is observed before creating destination resources.
    selected=read_page(connection_factory,consumer_id,maximum_bytes=maximum_page_bytes)
    if selected.outcome!='transaction'or json.loads(selected.prior.content).get('nextXid')!='0':raise ValueError('Distinct consumer with pending actual transaction at genesis required')
    if expected_first_page is not None:validate_expected_first_page(selected,expected_first_page)
    context=object();ordinary=bind_ordinary_connection(connection_factory,context);output.mkdir(mode=0o700);lease=PrivateFiniteLease(output,create=True)
    transport=None;primary=None;results=[];state=empty_state();progress={};predecessor='explicit-truss-genesis';expected=None;wait_deadline=None
    try:
        columns=local_current_columns(RESOURCE_ROOT,carrier_profile) if graph else {**fixture_columns(RESOURCE_ROOT),'attempts':tuple((name,'STRING')for name in ('stream','batch_id','phase','request_digest','payload_json','payload_digest')),'manifest':tuple((name,'TIMESTAMP'if name=='recorded_at'else'STRING')for name in FIELDS)}
        graph_columns={role:columns[role] for role in ('object_current','edge_current','tombstone','whole_source_history')}
        namespace='trussgraph'if graph else'trussnote'
        tables={role:'local.'+namespace+'.'+role for role in columns};targets=[];installation_profile=None
        if graph and carrier_profile=='ashlar-delta/0.4-xxhash64':
            targets,installation_profile,profile_columns=_create_current_graph_tables(
                spark,output,tables,carrier_profile,umf_sdk_version)
            if profile_columns!=columns:raise ValueError('UMF-generated local `.4` role fields differ')
        else:
            for role,schema in columns.items():
                path=output/role;spark.sql('CREATE TABLE delta.`'+str(path)+'` ('+','.join(name+' '+kind for name,kind in schema)+') USING DELTA')
                targets.append(DeltaTarget(tables[role],path,spark.sql('DESCRIBE DETAIL delta.`'+str(path)+'`').first()['id']))
        policy=PrivatePolicy(context,tuple(targets))
        transport=LocalDeltaTransport.initialize(spark,output/'operations.sqlite','truss-graph-local'if graph else'truss-note-local',tuple(targets),policy,context=context,installation_profile=installation_profile);policy.initializing=False
        expected={role:[] for role in graph_columns}
        for ordinal in range(maximum_pages):
            if ordinal==0:page=selected
            else:
                if wait_deadline is None:wait_deadline=time.monotonic()+wait_seconds
                page=read_next_page(connection_factory,consumer_id,wait_seconds,deadline=wait_deadline,maximum_bytes=maximum_page_bytes)
            if page.outcome=='empty_interval':break
            lease.renew();sessions=TrussFeedSessions(page,feed,ordinary,context,**({'destination_receipts':True,'destination_id':destination_id}if destination_id is not None else {}));batch=sessions.batch()
            from .truss_page_archive import encode_truss_page
            original_page=encode_truss_page(page,feed);page_path=output/('source-page-'+str(ordinal+1)+'.json')
            with page_path.open('xb')as stream:
                os.fchmod(stream.fileno(),0o600)
                if stream.write(original_page)!=len(original_page):raise OSError('Complete original source page write required')
                stream.flush();os.fsync(stream.fileno())
            if graph:
                from .truss_catalog_reader import read_graph_catalog_evidence
                from .truss_graph_admission import TrussGraphAdmission
                admission=TrussGraphAdmission(batch,read_graph_catalog_evidence(connection_factory,batch,archived_acceptance_files,catalog_connection_factory=catalog_connection_factory))
            else:admission=TrussNoteAdmission(batch)
            lookup_hash_profile='spark-xxhash64-typed-key/0.1' if carrier_profile=='ashlar-delta/0.4-xxhash64' else 'sha256-json-v1'
            if carrier_profile=='ashlar-delta/0.4-xxhash64':
                from .truss_current_catalog import CURRENT_TRUSS_048_VERSION, CURRENT_TRUSS_049_VERSION, CURRENT_TRUSS_050_VERSION, CURRENT_TRUSS_051_VERSION, CURRENT_TRUSS_052_CANDIDATE_VERSION, CURRENT_TRUSS_053_FRESH_VERSION, CURRENT_TRUSS_054_FRESH_VERSION, CURRENT_TRUSS_055_FRESH_VERSION, CURRENT_TRUSS_058_FRESH_VERSION
                if (not admission.current
                        or admission.current_truss_version not in (CURRENT_TRUSS_048_VERSION,
                                                                   CURRENT_TRUSS_049_VERSION,
                                                                   CURRENT_TRUSS_050_VERSION,
                                                                   CURRENT_TRUSS_051_VERSION,
                                                                   CURRENT_TRUSS_052_CANDIDATE_VERSION,
                                                                   CURRENT_TRUSS_053_FRESH_VERSION,
                                                                   CURRENT_TRUSS_054_FRESH_VERSION,
                                                                   CURRENT_TRUSS_055_FRESH_VERSION, CURRENT_TRUSS_058_FRESH_VERSION)):
                    raise PermissionError('Local `.4` requires exact supported current Truss catalog admission')
            driver=NativeDriver(transport,policy,context,tables,{},admission.changes,graph_columns,source_admission=admission,source_sessions=sessions,ack_sessions=sessions,lookup_hash_profile=lookup_hash_profile)
            materialized_at=datetime.datetime.now(datetime.timezone.utc).isoformat()
            graph_tables={role:tables[role]for role in graph_columns}
            validate_graph_edge_orders(expected,admission.changes,admission.parsed.event_bytes)
            after,generated=graph_sql_plan(state,batch,graph_tables,materialized_at=materialized_at,schema_policy=admission.admit,schema_transition_policy=admission.admit_transition,native_scalar_profile=_native_scalar_profile(admission,graph),lookup_hash_profile=lookup_hash_profile)
            hashes=native_xxhash64(spark,admission.changes,after) if carrier_profile=='ashlar-delta/0.4-xxhash64' else None
            following=graph_expected_rows(expected,after,admission.changes,batch,graph_columns,materialized_at,admission.parsed.event_bytes,admission.parsed.edge_order_keys,lookup_hashes=hashes)
            steps,elisions=local_effect_plan(generated,expected,graph_tables,lookup_hash_profile=lookup_hash_profile)
            revisions={json.loads(page.prior.content)['installationId']:str(max(int(value)for value in admission.revisions))}if admission.revisions else {json.loads(page.prior.content)['installationId']:'0'}
            request=truss_request_for(feed,batch,predecessor,revisions);checkpoint=request['source_checkpoint_json']
            current_graph=graph and admission.current
            if current_graph:
                digest=request['request_digest']
                digest_page_path=output/('source-page-'+digest+'.json')
                os.rename(page_path,digest_page_path)
                page_path=digest_page_path
                publication_id='truss-graph-'+digest
                intent_path=output/('publication-intent-'+digest+'.json')
            else:
                publication_id=('truss-graph-'if graph else'truss-note-')+str(ordinal+1)
                intent_path=output/('publication-intent-'+str(ordinal+1)+'.json')
            intent=encoded({'request_digest':request['request_digest'],'publication_id':publication_id,'source_page_path':str(page_path),'source_page_sha256':hashlib.sha256(original_page).hexdigest(),'feed':feed})+'\n'
            with intent_path.open('xb')as stream:
                os.fchmod(stream.fileno(),0o600)
                raw_intent=intent.encode()
                if stream.write(raw_intent)!=len(raw_intent):raise OSError('Complete publication selection write required')
                stream.flush();os.fsync(stream.fileno())
            policy.active={'request':request,'steps':steps,'expected':following,'publication_id':publication_id,'previous_progress':progress,'progress':progress_union(progress,json.loads(checkpoint)),'previous_expected':expected,'generated_steps':generated,'elisions':elisions,'recorded_at':str((datetime.datetime.fromisoformat(materialized_at)-datetime.datetime(1970,1,1,tzinfo=datetime.timezone.utc))//datetime.timedelta(microseconds=1))}
            target=transport.targets[tables['attempts']]
            attempts=DeltaAttemptStore(AttemptExecutor(driver),CarrierPolicy(driver,'attempts'),target.table,target.uuid)
            manifest_factory=lambda original,supplied:ManifestPort(driver,original)
            backend=(TrussPublisherBackend(attempts,driver,manifest_factory,context=context)
                if graph else StoredPublisherBackend(attempts,driver,manifest_factory))
            # Concrete backend validates actual native effects/manifest/pins before its
            # TrussFeedSessions performs public ACK and caller commit.
            native_sink=None
            if prepublication_source_custody is not None:
                native_sink=prepublication_source_custody(page=page,feed=feed,request=request,
                    publication_id=publication_id,destination_transport=transport,
                    context=context,source_sessions=sessions)
                if not callable(native_sink):raise ValueError('Prepublication source selection must return its postpublication custody sink')
            descriptor=publish_truss_transaction(backend,feed,batch,predecessor=predecessor,schema_revisions_json=request['schema_revisions_json'],context=context,acknowledge_source=not defer_source_acknowledgement)
            row=dict(descriptor.raw);vector=None;receipt_raw=None;request_raw=None;manifest_raw=None
            if defer_source_acknowledgement or native_sink is not None:
                target_uuids={table:transport.targets[table].uuid for table in json.loads(row['table_versions_json'])}
                vector=manifest_pin_vector(row,target_uuids,authority='private-local-process')
                request_raw=encoded(request).encode();manifest_raw=encoded(row).encode()
                from .truss_feed_sessions import encode_truss_destination_receipt
                receipt_raw=encode_truss_destination_receipt(request_raw,manifest_raw,vector)
            if native_sink is not None:
                from .truss_source_custody_selection import _mint_expected_native_post_state
                native_sink(expected_post_state=_mint_expected_native_post_state(
                    publication_id=publication_id, request_digest=request['request_digest'],
                    following=following, carrier_profile=carrier_profile),
                    destination_transport=transport,descriptor=descriptor,
                    manifest_bytes=manifest_raw,vector=vector,receipt_bytes=receipt_raw)
            result={'source_page':{'path':str(page_path),'sha256':hashlib.sha256(original_page).hexdigest()},'writer_xid':page.writer_xid,'page_sha256':page.sha256,'manifest':dict(descriptor.raw)}
            if defer_source_acknowledgement:
                retained_digest=validate_deferred_ack_pair(request,descriptor,expected_publication_id=publication_id)
                deferred_intent={'profile':'ashlar-truss-deferred-destination-receipt-ack/0.1',
                    'acknowledgement':'deferred_not_attempted','consumer_id':consumer_id,'feed':feed,
                    'destination_id':destination_id,'request_digest':retained_digest,'publication_id':descriptor.publication_id,
                    'source_page':{'path':str(page_path),'archive_sha256':hashlib.sha256(original_page).hexdigest(),
                        'page_sha256':page.sha256,'content_sha256':hashlib.sha256(page.content).hexdigest(),
                        'prior_sha256':hashlib.sha256(page.prior.content).hexdigest(),'next_sha256':hashlib.sha256(page.next.content).hexdigest(),
                        'registration_id':page.registration_id,'writer_xid':page.writer_xid},
                    'request_bytes_base64':base64.b64encode(request_raw).decode(),'request_sha256':hashlib.sha256(request_raw).hexdigest(),
                    'manifest_bytes_base64':base64.b64encode(manifest_raw).decode(),'manifest_sha256':hashlib.sha256(manifest_raw).hexdigest(),
                    'manifest':row,'publication_vector':{'authority':vector.authority,'scope_kind':vector.scope_kind,
                        'scope_id':vector.scope_id,'custody_digest':vector.custody_digest,
                        'targets':{table:list(target) for table,target in vector.targets.items()}}}
                deferred_intent_path=output/('deferred-ack-'+request['request_digest']+'.json')
                deferred_intent_raw=(encoded(deferred_intent)+'\n').encode()
                with deferred_intent_path.open('xb') as stream:
                    os.fchmod(stream.fileno(),0o600)
                    if stream.write(deferred_intent_raw)!=len(deferred_intent_raw):raise OSError('Complete deferred ACK intent write required')
                    stream.flush();os.fsync(stream.fileno())
                result['deferred_ack_intent']={'path':str(deferred_intent_path),'sha256':hashlib.sha256(deferred_intent_raw).hexdigest()}
            if current_graph:result['publication_intent']={'path':str(intent_path),'sha256':hashlib.sha256(intent.encode()).hexdigest()}
            results.append(result)
            state=after;expected=following;progress=policy.active['progress'];predecessor=publication_id;lease.renew()
        if export_graph and results:
            from .truss_graph_export import read_original_truss_graph_export
            release,custody=read_original_truss_graph_export(driver,with_custody=True)
    except BaseException as error:primary=error
    finish(primary,([transport.close]if transport is not None else [])+[lease.renew,lease.close])
    result={'publications':results,'source_acknowledgement':'deferred_not_attempted' if defer_source_acknowledgement else 'completed_by_public_truss_api','scope':('Fresh private local Delta graph publication with exact original Truss page/request/manifest/vector retained for later protected receipt ACK; no source ACK was attempted, no Unity Catalog or restart recovery qualification.'if defer_source_acknowledgement else ('Fresh private local Delta scalar graph publication'if graph else'Fresh private local Delta Note publication')+' with actual public Truss source ACK; no Unity Catalog or restart recovery qualification.')}
    if destination_id is not None and not defer_source_acknowledgement:result['scope']='Fresh private local Delta publication with consumer-verified destination before exact source-retained receipt ACK; caller controls source commit; no history release or Unity Catalog qualification.'
    if release is not None:
        path=output/'graph-release.json'
        with path.open('xb')as stream:
            if stream.write(release.payload)!=len(release.payload):raise OSError('Complete graph release write required')
        custody_path=output/'graph-custody.json'
        with custody_path.open('xb')as stream:
            if stream.write(custody)!=len(custody):raise OSError('Complete graph custody write required')
        result['graph_release']={'path':str(path),'sha256':release.sha256,'custody_path':str(custody_path),'custody_sha256':hashlib.sha256(custody).hexdigest(),'qualification':'Canonical immutable graph captured with the original live Truss source owner; no protected outbox custody or external engine qualification.'}
    with (output/'result.json').open('x')as stream:json.dump(result,stream,ensure_ascii=False)
    return result
