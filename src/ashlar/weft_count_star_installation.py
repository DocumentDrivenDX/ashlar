# SPDX-License-Identifier: MIT OR Apache-2.0
"""Separate indexed 5dd/041 count-star installation and bounded string transport.

Availability commits at the final no-clobber ready link. This is cooperating
local-writer scope, not crash durability, native query or publication proof.
"""
from __future__ import annotations
from dataclasses import dataclass
import hashlib
from pathlib import Path
import subprocess

from . import _weft_installation_mechanics as mechanics

from .weft_count_star_package import (
    CountStarInstallationConfig, CountStarInstallationError, VerifiedCountStarPackage,
    inspect_package, read_snapshot, encode_document, decode_document,
    verify_trusted_index, verify_exact_tree, validate_manifest,
    JSON_LIMIT, FILE_LIMIT, PROTOCOL_LIMIT, INSTALLED_SCHEMAS, SCHEMA_BASE, VERSION,
)


def _refuse():
    raise CountStarInstallationError('ASHLAR-WEFT-COUNT-STAR-REFUSED')


def _sha(raw): return hashlib.sha256(raw).hexdigest()


def _marker(primary):
    mechanics.mark_cleanup(primary)


@dataclass(frozen=True)
class CountStarInstallation:
    config: CountStarInstallationConfig
    ready_bytes: bytes
    cleanup_pending: bool = False


def _write_owned(path, raw):
    mechanics.write_owned(path, raw, refuse=_refuse)


def _resource_paths():
    return ('backend-manifest.json',) + tuple('schemas/' + name for name in INSTALLED_SCHEMAS)


def _verify(config, ready_raw, *, ready_present):
    return mechanics.verify_installed_profile(
        config, ready_raw, ready_present=ready_present,
        layout=mechanics.installation_layout('count-star'),
        installation_type=CountStarInstallation, ready_format='ashlar-weft-count-star-ready/0.1',
        provenance_format='ashlar-weft-count-star-provenance/0.1', executable='weft-paths-keys',
        provenance_mode=True, resource_mode=True,
        read=read_snapshot, decode=decode_document,
        verify_index=verify_trusted_index, verify_tree=verify_exact_tree,
        validate_manifest=validate_manifest, json_limit=JSON_LIMIT,
        schema_base=SCHEMA_BASE, resource_paths=_resource_paths,
        refuse=_refuse)


def open_installation(config: CountStarInstallationConfig) -> CountStarInstallation:
    """Trust gate precedes caller-controlled installed files; package may be None."""
    try:
        verify_trusted_index(config)
        return _verify(config, read_snapshot(config.output/'ready.json', JSON_LIMIT), ready_present=True)
    except (OSError, ValueError, TypeError, KeyError, RecursionError): _refuse()


def install(config: CountStarInstallationConfig) -> CountStarInstallation:
    """Reverify all package bytes; final ready publication commits availability."""
    verified = inspect_package(config)
    return mechanics.publish_installation(
        config, verified, layout=mechanics.installation_layout('count-star'),
        write=_write_owned, read=read_snapshot, encode=encode_document,
        verify=_verify, refuse=_refuse)


def installed_schema_bundle(installation: CountStarInstallation) -> tuple[tuple[str, bytes], ...]:
    """Owned exact public schemas; caller still owns actual offline validation."""
    opening=open_installation(installation.config)
    if opening.ready_bytes!=installation.ready_bytes:_refuse()
    result=tuple((name,read_snapshot(installation.config.output/'schemas'/name,JSON_LIMIT)) for name in INSTALLED_SCHEMAS)
    if open_installation(installation.config).ready_bytes!=opening.ready_bytes:_refuse()
    return result


def compile_request(installation: CountStarInstallation, request: bytes) -> bytes:
    """Bounded original string transport, no compiler result/native authority."""
    if not isinstance(installation,CountStarInstallation) or type(request)is not bytes or len(request)>PROTOCOL_LIMIT:_refuse()
    opening=open_installation(installation.config)
    if opening.ready_bytes!=installation.ready_bytes:_refuse()
    def validate(raw):
        if len(raw)>JSON_LIMIT:_refuse()
        response=decode_document(raw)
        if type(response)is not dict or response.get('interfaceVersion')not in ('weft-compile/0.4.0','weft-compile/0.4.1') or response.get('status')not in ('compiled','blocked'):_refuse()
        if response['status']=='compiled' and (response['interfaceVersion']!='weft-compile/0.4.1' or response.get('backend',{}).get('backendVersion')!=VERSION or response.get('logicalPlan',{}).get('irVersion')!='weft-ir/0.4.1'):_refuse()
    def closing():
        if open_installation(installation.config).ready_bytes!=opening.ready_bytes:_refuse()
    return mechanics.compile_transport(installation.config.output/'weft-paths-keys',request,
                                       refuse=_refuse,validate_response=validate,closing_verify=closing)
