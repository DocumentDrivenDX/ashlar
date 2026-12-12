# SPDX-License-Identifier: MIT OR Apache-2.0
"""Separate indexed PathsKeys3a installation and bounded string transport.

Availability commits at the final no-clobber ready link. This is cooperating
local-writer scope, not crash durability, native query or publication proof.
"""
from __future__ import annotations
from dataclasses import dataclass, replace
import hashlib
import os
from pathlib import Path
import selectors
import shutil
import signal
import subprocess
import tempfile
import time

from . import _weft_installation_mechanics as mechanics

from .weft_paths_keys_package import (
    PathsKeysInstallationConfig, PathsKeysInstallationError, VerifiedPathsKeysPackage,
    inspect_package, read_snapshot, encode_document, decode_document,
    verify_trusted_index, verify_exact_tree, validate_manifest,
    JSON_LIMIT, FILE_LIMIT, PROTOCOL_LIMIT, INSTALLED_SCHEMAS, SCHEMA_BASE,
)


def _refuse():
    raise PathsKeysInstallationError('ASHLAR-WEFT-PATHS-KEYS-REFUSED')


def _sha(raw): return hashlib.sha256(raw).hexdigest()


def _marker(primary):
    mechanics.mark_cleanup(primary)


@dataclass(frozen=True)
class PathsKeysInstallation:
    config: PathsKeysInstallationConfig
    ready_bytes: bytes
    cleanup_pending: bool = False


def _write_owned(path, raw):
    mechanics.write_owned(path, raw, refuse=_refuse)


def _resource_paths():
    return ('backend-manifest.json',) + tuple('schemas/' + name for name in INSTALLED_SCHEMAS)


def _verify(config, ready_raw, *, ready_present):
    return mechanics.verify_installed_profile(
        config, ready_raw, ready_present=ready_present,
        layout=mechanics.installation_layout('paths-keys'),
        installation_type=PathsKeysInstallation, ready_format='ashlar-weft-paths-keys-ready/0.1',
        provenance_format='ashlar-weft-paths-keys-provenance/0.1', executable='weft-paths-keys',
        provenance_mode=False, resource_mode=False,
        read=read_snapshot, decode=decode_document,
        verify_index=verify_trusted_index, verify_tree=verify_exact_tree,
        validate_manifest=validate_manifest, json_limit=JSON_LIMIT,
        schema_base=SCHEMA_BASE, resource_paths=_resource_paths,
        refuse=_refuse)


def open_installation(config: PathsKeysInstallationConfig) -> PathsKeysInstallation:
    """Trust gate precedes caller-controlled installed files; package may be None."""
    try:
        verify_trusted_index(config)
        return _verify(config, read_snapshot(config.output/'ready.json', JSON_LIMIT), ready_present=True)
    except (OSError, ValueError, TypeError, KeyError, RecursionError): _refuse()


def install(config: PathsKeysInstallationConfig) -> PathsKeysInstallation:
    """Reverify all package bytes; final ready publication commits availability."""
    verified = inspect_package(config)
    return mechanics.publish_installation(
        config, verified, layout=mechanics.installation_layout('paths-keys'),
        write=_write_owned, read=read_snapshot, encode=encode_document,
        verify=_verify, refuse=_refuse)


def installed_schema_bundle(installation: PathsKeysInstallation) -> tuple[tuple[str, bytes], ...]:
    """Owned exact public schemas; caller still owns actual offline validation."""
    opening=open_installation(installation.config)
    if opening.ready_bytes!=installation.ready_bytes:_refuse()
    result=tuple((name,read_snapshot(installation.config.output/'schemas'/name,JSON_LIMIT)) for name in INSTALLED_SCHEMAS)
    if open_installation(installation.config).ready_bytes!=opening.ready_bytes:_refuse()
    return result


def compile_request(installation: PathsKeysInstallation, request: bytes) -> bytes:
    """Bounded original string transport, no compiler result/native authority."""
    if not isinstance(installation,PathsKeysInstallation) or type(request)is not bytes or len(request)>PROTOCOL_LIMIT:_refuse()
    opening=open_installation(installation.config)
    if opening.ready_bytes!=installation.ready_bytes:_refuse()
    def validate(raw):
        response=decode_document(raw)
        if type(response)is not dict or response.get('interfaceVersion')!='weft-compile/0.4.0' or response.get('status')not in ('compiled','blocked'):_refuse()
    def closing():
        if open_installation(installation.config).ready_bytes!=opening.ready_bytes:_refuse()
    return mechanics.compile_transport(installation.config.output/'weft-paths-keys',request,
                                       refuse=_refuse,validate_response=validate,closing_verify=closing)
