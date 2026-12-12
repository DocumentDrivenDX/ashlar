# SPDX-License-Identifier: MIT OR Apache-2.0
"""Capture original public historical catalog bytes required by one native page."""
import base64,hashlib,json,re
from pathlib import Path
from dataclasses import asdict,replace
from ashlar.staging import batch_row
from .lifecycle import finish
from .evolution_producer import snapshot
from .truss_current_catalog import (CURRENT_REPORT_VERSION,
    CURRENT_TRUSS_VERSION, CURRENT_TRUSS_045_VERSION, CURRENT_TRUSS_048_VERSION,
    CURRENT_TRUSS_049_VERSION,
    CURRENT_TRUSS_050_VERSION,
    CURRENT_TRUSS_051_VERSION,
    CURRENT_TRUSS_052_CANDIDATE_VERSION,
    CURRENT_TRUSS_053_FRESH_VERSION,
    CURRENT_TRUSS_054_FRESH_VERSION,
    CURRENT_TRUSS_055_FRESH_VERSION, CURRENT_TRUSS_058_FRESH_VERSION,
    CURRENT_TRUSS_045_WHEEL_SHA256, CURRENT_TRUSS_045_RUNTIME_MANIFEST_SHA256,
    CURRENT_TRUSS_048_WHEEL_SHA256, CURRENT_TRUSS_048_RUNTIME_MANIFEST_SHA256,
    CURRENT_TRUSS_049_WHEEL_SHA256, CURRENT_TRUSS_049_RUNTIME_MANIFEST_SHA256,
    CURRENT_TRUSS_050_WHEEL_SHA256, CURRENT_TRUSS_050_RUNTIME_MANIFEST_SHA256,
    CURRENT_TRUSS_051_WHEEL_SHA256, CURRENT_TRUSS_051_RUNTIME_MANIFEST_SHA256,
    CURRENT_TRUSS_052_CANDIDATE_WHEEL_SHA256, CURRENT_TRUSS_052_CANDIDATE_RUNTIME_MANIFEST_SHA256,
    CURRENT_TRUSS_053_FRESH_WHEEL_SHA256, CURRENT_TRUSS_053_FRESH_RUNTIME_MANIFEST_SHA256,
    CURRENT_TRUSS_054_FRESH_WHEEL_SHA256, CURRENT_TRUSS_054_FRESH_RUNTIME_MANIFEST_SHA256,
    CURRENT_TRUSS_055_FRESH_WHEEL_SHA256, CURRENT_TRUSS_055_FRESH_RUNTIME_MANIFEST_SHA256,
    CURRENT_TRUSS_058_FRESH_WHEEL_SHA256, CURRENT_TRUSS_058_FRESH_RUNTIME_MANIFEST_SHA256,
    CurrentCatalogEvidence,
    installed_current_truss_profile, installed_truss_version, parse_current_catalog_json, resolve_current_accepted_sources,
    interpret_current_catalog)



def parse_archived_acceptance_files(value):
    """Select bounded original acceptance archives and explicit expected digests."""
    if type(value)is not list or len(value)>16:raise ValueError('At most sixteen explicit acceptance archive selections required')
    selected=[]
    for item in value:
        if type(item)is not dict or set(item)!={'path','sha256'}or type(item['path'])is not str or type(item['sha256'])is not str or re.fullmatch('[0-9a-f]{64}',item['sha256'])is None:raise ValueError('Exact archive path and expected SHA256 required')
        path=Path(item['path'])
        if not path.is_absolute()or path.resolve()!=path or not path.is_file()or any(path==prior[0]for prior in selected):raise ValueError('Distinct canonical existing acceptance archive required')
        if hashlib.sha256(snapshot(path,16777216)).hexdigest()!=item['sha256']:raise ValueError('Original acceptance archive digest differs')
        selected.append((path,item['sha256']))
    return tuple(selected)


def _archived_pairs(selected):
    archives=[]
    for path,digest in selected:
        raw=snapshot(path,16777216)
        if hashlib.sha256(raw).hexdigest()!=digest:raise ValueError('Selected acceptance archive changed')
        value=json.loads(raw)
        for prefix in ('','previous_'):
            report=value.get(prefix+'report_original_base64');catalog=value.get(prefix+'catalog_original_base64')
            if report is None and catalog is None:continue
            if type(report)is not str or type(catalog)is not str:raise ValueError('Complete original report/catalog archive pair required')
            archives.append((base64.b64decode(report,validate=True),base64.b64decode(catalog,validate=True)))
    return archives


def read_historical_catalog_views(connection_factory,batch,archived_acceptance_files=()):
    batch_row(batch)
    if batch.profile!='truss-native-feed/0.1'or not callable(connection_factory):raise ValueError('Original native page and selected ordinary connection factory required')
    revisions=[];reports={}
    archives=_archived_pairs(archived_acceptance_files)
    for prerequisite in json.loads(batch.begin)['catalogPrerequisites']:
        if prerequisite.get('reportBytesBase64')is not None:
            revision=prerequisite['revision']
            if type(revision)is not str or not revision.isascii()or not revision.isdecimal()or str(int(revision))!=revision or not 1<=int(revision)<=2147483647 or revision in revisions:raise ValueError('Distinct original accepted catalog revisions required')
            revisions.append(revision);reports[revision]=base64.b64decode(prerequisite['reportBytesBase64'],validate=True)if archives else None
    if not revisions:return {}
    from truss import (Ok,CatalogRuntimeConfiguration,create_reference_assembly,
        adopt_psycopg_host,HistoricalCatalogSelection,CatalogViewAvailable,CatalogViewUnavailable)
    def value(result):
        if not isinstance(result,Ok):raise ValueError('Public historical catalog read refused')
        return result.value
    captured={}
    with connection_factory()as connection:
        if connection.autocommit or connection.info.transaction_status!=0:raise ValueError('Fresh ordinary non-autocommit connection required')
        # The public catalog extractor takes a shared schema lock and refuses READ ONLY.
        # Capture in an ordinary transaction, then roll it back without committing.
        connection.execute('SET TRANSACTION ISOLATION LEVEL READ COMMITTED')
        connection.execute("SET LOCAL statement_timeout = '15000ms'")
        host=adopt_psycopg_host(connection);assembly=None;primary=None
        try:
            # Truss 0.0.48's public catalog-view function takes a shared schema
            # lock and returns unavailable in READ ONLY transactions. This path
            # performs only public catalog observations and rolls back below.
            tx=value(host.adopt_transaction(access_mode='read_write'))
            assembly=value(create_reference_assembly(CatalogRuntimeConfiguration(),host))
            seed=assembly.catalog_view_request()
            for revision in revisions:
                matches=[catalog for report,catalog in archives if report==reports[revision]]
                if matches:
                    if any(raw!=matches[0]for raw in matches):raise ValueError('Conflicting exact-report archived catalogs')
                    original=matches[0];catalog=json.loads(original);report=json.loads(reports[revision])
                    if str(catalog['catalogRevision'])!=revision or str(report['revision'])!=revision or report['installationId']!=json.loads(batch.begin)['prior']['installationId']or catalog['layoutProfile']!=asdict(seed.layout_profile)or catalog['viewProfile']!=asdict(seed.view_profile)or catalog['layoutProfile']!=report['acceptedInput']['layoutProfile']:raise ValueError('Original archived report/catalog revision/profile differs')
                    captured[revision]=original;continue
                request=replace(seed,selection=HistoricalCatalogSelection(catalog_revision=revision))
                available=value(assembly.catalog_view_in_transaction(tx,request))
                if isinstance(available,CatalogViewUnavailable):
                    reason=available.reason if available.reason in ('profile','closure','context','resource')else 'unknown'
                    raise ValueError(f'Public historical catalog view unavailable: {reason}')
                if not isinstance(available,CatalogViewAvailable)or type(available.view.original_bytes)is not bytes or str(json.loads(available.view.original_bytes)['catalogRevision'])!=revision:raise ValueError('Actual original historical catalog view required')
                captured[revision]=available.view.original_bytes
        except BaseException as error:primary=error
        def detach():
            if not host.detach():raise ValueError('Historical catalog host detach refused')
        finish(primary,([assembly.dispose]if assembly is not None else [])+[detach])
        connection.rollback()
    return captured


def read_current_catalog_evidence(connection_factory,batch):
    """Read supported current reports, complete views and exact accepted source bytes.

    The 0.6 report carries source references, not source bytes. Every source is
    fetched through the public accepted-document operation in this same ordinary
    READ COMMITTED transaction and matched byte-for-byte to its report reference.
    """
    batch_row(batch)
    if batch.profile!='truss-native-feed/0.1'or not callable(connection_factory):
        raise ValueError('Original native page and ordinary connection factory required')
    version=installed_truss_version()
    if version not in (CURRENT_TRUSS_VERSION, CURRENT_TRUSS_045_VERSION, CURRENT_TRUSS_048_VERSION,
                       CURRENT_TRUSS_049_VERSION, CURRENT_TRUSS_050_VERSION,
                       CURRENT_TRUSS_051_VERSION, CURRENT_TRUSS_052_CANDIDATE_VERSION,
                       CURRENT_TRUSS_053_FRESH_VERSION, CURRENT_TRUSS_054_FRESH_VERSION,
                       CURRENT_TRUSS_055_FRESH_VERSION, CURRENT_TRUSS_058_FRESH_VERSION):
        raise ValueError('Supported current Truss catalog profile required')
    installed_current_truss_profile()
    payload=parse_current_catalog_json(batch.begin)
    installation=parse_current_catalog_json(base64.b64decode(batch.cursor_before,validate=True)).get('installationId')
    prerequisites=[]
    for item in payload.get('catalogPrerequisites',[]):
        if item.get('reportBytesBase64')is None:continue
        revision=item.get('revision');raw=base64.b64decode(item['reportBytesBase64'],validate=True)
        if (type(revision)is not str or not revision.isascii()or not revision.isdecimal()
                or str(int(revision))!=revision or hashlib.sha256(raw).hexdigest()!=item.get('reportSha256')):
            raise ValueError('Exact current accepted report revision and digest required')
        report=parse_current_catalog_json(raw)
        if report.get('interfaceVersion')!=CURRENT_REPORT_VERSION:
            raise ValueError('Current Truss report 0.6 required for this reader')
        if report.get('revision')!=revision or report.get('installationId')!=installation:
            raise ValueError('Current report revision and installation differ from native page')
        prerequisites.append((revision,raw,report))
    if not prerequisites or len({revision for revision,_,_ in prerequisites})!=len(prerequisites):
        raise ValueError('Distinct current accepted catalog reports required')
    if len(prerequisites) != 1:
        raise ValueError('Current Truss reader requires one accepted revision; historical source/view custody is unsupported')
    from truss import (Ok,CatalogRuntimeConfiguration,create_reference_assembly,
        adopt_psycopg_host,CatalogViewAvailable,CatalogViewUnavailable)
    def value(result,label):
        if not isinstance(result,Ok):raise ValueError('Public current Truss '+label+' operation refused')
        return result.value
    reports={};views={};sources={}
    with connection_factory()as connection:
        if connection.autocommit or connection.info.transaction_status!=0:
            raise ValueError('Fresh ordinary non-autocommit connection required')
        # This session can inherit default_transaction_read_only=on from the
        # local server. Truss's catalog view takes a FOR SHARE lock, so it needs
        # a READ WRITE transaction. This path only performs public catalog reads
        # and always rolls back before closing the connection.
        connection.execute('SET TRANSACTION ISOLATION LEVEL READ COMMITTED, READ WRITE')
        connection.execute("SET LOCAL statement_timeout = '2000ms'" if version in (
            CURRENT_TRUSS_048_VERSION, CURRENT_TRUSS_049_VERSION, CURRENT_TRUSS_050_VERSION,
            CURRENT_TRUSS_051_VERSION, CURRENT_TRUSS_052_CANDIDATE_VERSION,
            CURRENT_TRUSS_053_FRESH_VERSION, CURRENT_TRUSS_054_FRESH_VERSION,
            CURRENT_TRUSS_055_FRESH_VERSION, CURRENT_TRUSS_058_FRESH_VERSION)
                           else "SET LOCAL statement_timeout = '15000ms'")
        host=adopt_psycopg_host(connection);assembly=None;primary=None
        try:
            # Keep the accepted-document and catalog-view calls on one
            # READ COMMITTED transaction. Truss 0.0.48 requires READ WRITE for
            # its view's FOR SHARE lock; the transaction is rolled back below.
            tx=value(host.adopt_transaction(access_mode='read_write'),'transaction')
            assembly=value(create_reference_assembly(CatalogRuntimeConfiguration(),host),'assembly')
            seed=assembly.catalog_view_request(definition_count='65536',encoded_bytes='16777216')
            for revision,raw,report in prerequisites:
                expected=report.get('acceptedInput',{}).get('documents')
                if type(expected)is not list or not expected:
                    raise ValueError('Current report accepted document references required')
                for reference in expected:
                    document_id=reference.get('documentId')if type(reference)is dict else None
                    accepted=value(assembly.accepted_document_in_transaction(tx,document_id=document_id,maximum_bytes=1048576),'accepted source')
                    if not hasattr(accepted,'content'):
                        raise ValueError('Public accepted source is not authorized or available')
                    sources[revision,document_id]=accepted
                resolve_current_accepted_sources(report,revision,sources)
                result=value(assembly.catalog_view_in_transaction(tx,seed),'catalog view')
                if isinstance(result,CatalogViewUnavailable):
                    reason=result.reason if result.reason in ('profile','closure','context','resource','definition')else'unknown'
                    raise ValueError('Public current catalog view unavailable: '+reason)
                if not isinstance(result,CatalogViewAvailable)or type(result.view.original_bytes)is not bytes:
                    raise ValueError('Public current complete catalog view required')
                view_raw=result.view.original_bytes
                interpret_current_catalog(revision,raw,view_raw,sources,truss_version=version)
                reports[revision]=raw;views[revision]=view_raw
        except BaseException as error:primary=error
        def detach():
            if not host.detach():raise ValueError('Current catalog host detach refused')
        try:
            finish(primary,([assembly.dispose]if assembly is not None else [])+[detach])
        except BaseException as error:
            primary = error
        try:
            connection.rollback()
        except BaseException as error:
            if primary is not None:
                try: setattr(primary,'rollback_failed',True)
                except BaseException: pass
                raise primary
            raise
        if primary is not None:
            raise primary
    return CurrentCatalogEvidence(version,reports,views,sources,
        runtime_wheel_sha256=({CURRENT_TRUSS_045_VERSION:CURRENT_TRUSS_045_WHEEL_SHA256,
                               CURRENT_TRUSS_048_VERSION:CURRENT_TRUSS_048_WHEEL_SHA256,
                               CURRENT_TRUSS_049_VERSION:CURRENT_TRUSS_049_WHEEL_SHA256,
                               CURRENT_TRUSS_050_VERSION:CURRENT_TRUSS_050_WHEEL_SHA256,
                               CURRENT_TRUSS_051_VERSION:CURRENT_TRUSS_051_WHEEL_SHA256,
                               CURRENT_TRUSS_052_CANDIDATE_VERSION:CURRENT_TRUSS_052_CANDIDATE_WHEEL_SHA256,
                               CURRENT_TRUSS_053_FRESH_VERSION:CURRENT_TRUSS_053_FRESH_WHEEL_SHA256,
                               CURRENT_TRUSS_054_FRESH_VERSION:CURRENT_TRUSS_054_FRESH_WHEEL_SHA256,
                               CURRENT_TRUSS_055_FRESH_VERSION:CURRENT_TRUSS_055_FRESH_WHEEL_SHA256,
                                  CURRENT_TRUSS_058_FRESH_VERSION:CURRENT_TRUSS_058_FRESH_WHEEL_SHA256}.get(version)),
        runtime_manifest_sha256=({CURRENT_TRUSS_045_VERSION:CURRENT_TRUSS_045_RUNTIME_MANIFEST_SHA256,
                                  CURRENT_TRUSS_048_VERSION:CURRENT_TRUSS_048_RUNTIME_MANIFEST_SHA256,
                                  CURRENT_TRUSS_049_VERSION:CURRENT_TRUSS_049_RUNTIME_MANIFEST_SHA256,
                                  CURRENT_TRUSS_050_VERSION:CURRENT_TRUSS_050_RUNTIME_MANIFEST_SHA256,
                                  CURRENT_TRUSS_051_VERSION:CURRENT_TRUSS_051_RUNTIME_MANIFEST_SHA256,
                                  CURRENT_TRUSS_052_CANDIDATE_VERSION:CURRENT_TRUSS_052_CANDIDATE_RUNTIME_MANIFEST_SHA256,
                                  CURRENT_TRUSS_053_FRESH_VERSION:CURRENT_TRUSS_053_FRESH_RUNTIME_MANIFEST_SHA256,
                                  CURRENT_TRUSS_054_FRESH_VERSION:CURRENT_TRUSS_054_FRESH_RUNTIME_MANIFEST_SHA256,
                                  CURRENT_TRUSS_055_FRESH_VERSION:CURRENT_TRUSS_055_FRESH_RUNTIME_MANIFEST_SHA256,
                                  CURRENT_TRUSS_058_FRESH_VERSION:CURRENT_TRUSS_058_FRESH_RUNTIME_MANIFEST_SHA256}.get(version)))


def read_graph_catalog_evidence(connection_factory,batch,archives=(),*,catalog_connection_factory=None):
    """Select live public custody for report 0.6, historical archives otherwise."""
    if catalog_connection_factory is not None and not callable(catalog_connection_factory):
        raise ValueError('Explicit callable Truss catalog authority factory required')
    batch_row(batch)
    payload=parse_current_catalog_json(batch.begin)
    current=False
    for item in payload.get('catalogPrerequisites',[]):
        if type(item)is not dict or item.get('reportBytesBase64')is None:continue
        raw=base64.b64decode(item['reportBytesBase64'],validate=True)
        if parse_current_catalog_json(raw).get('interfaceVersion')==CURRENT_REPORT_VERSION:
            current=True
    if not current and catalog_connection_factory is not None:
        raise ValueError('Separate catalog authority factory applies only to current Truss evidence')
    if current:
        if archives:raise ValueError('Current Truss report source custody comes from the live accepted-document API')
        # The feed/page belongs to its ordinary reader principal. Current
        # catalog reports and the complete catalog view may require the
        # registrar principal; keep that authority in a separate connection.
        # The same catalog connection still binds accepted-document bytes and
        # the complete view in one READ COMMITTED transaction.
        selected_catalog_factory=(connection_factory if catalog_connection_factory is None
                                  else catalog_connection_factory)
        return read_current_catalog_evidence(selected_catalog_factory,batch)
    return read_historical_catalog_views(connection_factory,batch,archives)
