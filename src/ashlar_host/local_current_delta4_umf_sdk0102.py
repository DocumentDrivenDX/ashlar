# SPDX-License-Identifier: MIT OR Apache-2.0
"""UMF SDK 0.10.2 / Python Core 0.10.24 Rust-backed Delta 4 realization."""
import base64
import csv
import hashlib
import importlib.metadata
import importlib.util
import json
import os
import platform
import stat
import struct
import sys
from importlib import _bootstrap_external
from importlib.resources import files
from pathlib import Path

from .local_current_delta4_umf import admit_proposal

UMF_REALIZATION_PROFILE = 'ashlar-local-current-delta4-umf-sdk0102/0.1'
LOCAL_TARGET_PROFILE = 'spark-delta4/0.1'
SDK_RELEASE = 'umf-v0.10.24'
SDK_VERSION = '0.10.2'
CORE_VERSION = '0.10.24'
MODEL_VERSION = '0.10.0'
SDK_TAG_COMMIT = '8d71759f3148075f436ba7f70ac97e2c019ea4f1'
DELTA_DDL_PROFILE = 'umf-r8-delta-ddl/0.1.0'
DELTA_DDL_OPERATION = 'delta.ddl.realizeSparkDelta4'
SDK_ARCHIVE_SHA256 = {
    ('darwin', 'arm64'): '8c1863d6fda32da4cbd06997a4c8010005b5382bb5606b98941e49fee916be97',
    ('linux', 'aarch64'): '130a5d0f0d7b1f448b4b2c792a0e86fc8f83697e1bfbd441f7842a1370d28f73',
    ('linux', 'x86_64'): '9a28b2b1a3dac1caf7a54a6d1b6b64e50aee3e34d814a8beb1b2b793793054c0',
}
CORE_WHEEL_SHA256 = {
    ('darwin', 'arm64'): '919e2edcee6c1bbda13889375e37180d8a3ce79f39054e1d7f10e8f7cd8b3d04',
    ('linux', 'aarch64'): 'fd3b3fb27b873f99c9deb3ea894cf8089b15bc97c0cc9c172633faaf0784c30d',
    ('linux', 'x86_64'): '697e5f7641af58dee17edb75d2981fed3bc4ba3fcc85832cc7d324c8281ba47d',
}
CORE_WHEEL_URL = {
    ('darwin', 'arm64'): 'https://github.com/DocumentDrivenDX/umf/releases/download/umf-v0.10.24/umf_core-0.10.24-cp311-abi3-macosx_11_0_arm64.whl',
    ('linux', 'aarch64'): 'https://github.com/DocumentDrivenDX/umf/releases/download/umf-v0.10.24/umf_core-0.10.24-cp311-abi3-manylinux_2_34_aarch64.whl',
    ('linux', 'x86_64'): 'https://github.com/DocumentDrivenDX/umf/releases/download/umf-v0.10.24/umf_core-0.10.24-cp311-abi3-manylinux_2_34_x86_64.whl',
}
CORE_DIST_INFO = f'umf_core-{CORE_VERSION}.dist-info'
CORE_WHEEL_RECORD_SHA256 = {
    ('darwin', 'arm64'): '6aff413308bc72aaf0f1c8368823461a41af4cfd2353f55bd95e2a014e8b1947',
    ('linux', 'aarch64'): '0f52035740787116cc938c535dc18172381d96883e57444427f76946bef70d42',
    ('linux', 'x86_64'): '3bb121375304293025d31c7c9819355f7adce4a6db09e63e4a78361df48f590c',
}
CORE_WHEEL_RECORD_COUNT = 78
_MAX_DIRECT_URL_BYTES = 16384
_MAX_RECORD_BYTES = 1_048_576
_MAX_INSTALLED_FILE_BYTES = 128 * 1024 * 1024
_INSTALLER_DIST_INFO_FILES = frozenset({
    f'{CORE_DIST_INFO}/RECORD',
    f'{CORE_DIST_INFO}/INSTALLER',
    f'{CORE_DIST_INFO}/REQUESTED',
    f'{CORE_DIST_INFO}/direct_url.json',
})
_URLS_B64_CHARS = frozenset(
    'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_'
)
RESOURCE_ROOT = 'local-current-delta4-sdk0102'
MANIFEST_SHA256 = '5ebff5acc709ad7e281f018e7f37b883f795bacea2bf42eaef02987e457095da'
ROLE_SEMANTICS_SHA256 = '148a8f471b572e5dcb2cd19c8f170404c26c37f6ebb2c670ddbe3c74a224f33d'
SOURCE_POLICY_SHA256 = '06133737d23f84ed0bcfe96a4cd9e88c89f7ad06161ac046cddacfbf1ee6db15'


def _require(value, message='Pinned UMF SDK 0.10.2 Delta 4 realization required'):
    if not value:
        raise ValueError(message)


def _sha(raw):
    return hashlib.sha256(raw).hexdigest()


def _read(root, name, maximum):
    with root.joinpath(name).open('rb') as stream:
        raw = stream.read(maximum + 1)
    _require(0 < len(raw) <= maximum, 'Bounded SDK 0.10.2 realization resource required')
    return raw


def pinned_sdk0102_resources():
    root = files('ashlar_host').joinpath('resources', RESOURCE_ROOT)
    manifest_bytes = _read(root, 'realization.json', 32768)
    semantics_bytes = _read(root, 'role-semantics.json', 65536)
    policy_bytes = _read(root, 'source-policy.json', 8192)
    manifest = json.loads(manifest_bytes)
    semantics = json.loads(semantics_bytes)
    policy = json.loads(policy_bytes)
    _require(_sha(manifest_bytes) == MANIFEST_SHA256
             and _sha(semantics_bytes) == ROLE_SEMANTICS_SHA256
             and _sha(policy_bytes) == SOURCE_POLICY_SHA256,
             'Pinned SDK 0.10.2 profile resource custody differs')
    _require(manifest == {
        'profile': UMF_REALIZATION_PROFILE,
        'carrierProfile': 'ashlar-delta/0.4-xxhash64',
        'release': SDK_RELEASE,
        'sdkVersion': SDK_VERSION,
        'coreVersion': CORE_VERSION,
        'modelVersion': MODEL_VERSION,
        'tagCommit': SDK_TAG_COMMIT,
        'adapter': {'profile': DELTA_DDL_PROFILE,
                    'operation': 'realizeSparkDelta4',
                    'wireOperation': DELTA_DDL_OPERATION},
        'platformArtifacts': {
            'darwin-arm64': {'sdkArchiveSha256': SDK_ARCHIVE_SHA256['darwin', 'arm64'],
                             'coreWheelSha256': CORE_WHEEL_SHA256['darwin', 'arm64']},
            'linux-aarch64': {'sdkArchiveSha256': SDK_ARCHIVE_SHA256['linux', 'aarch64'],
                              'coreWheelSha256': CORE_WHEEL_SHA256['linux', 'aarch64']},
            'linux-x86_64': {'sdkArchiveSha256': SDK_ARCHIVE_SHA256['linux', 'x86_64'],
                             'coreWheelSha256': CORE_WHEEL_SHA256['linux', 'x86_64']},
        },
        'roleSemanticsSha256': _sha(semantics_bytes),
    }, 'SDK 0.10.2 release profile differs')
    _require(type(semantics) is dict and set(semantics) == {
        'candidateCommit', 'profile', 'realizationProfile', 'roles'
    } and semantics.get('profile') == 'ashlar-umf-local-delta4-role-semantics/0.1'
        and semantics.get('realizationProfile') == 'umf.delta.spark-realization/0.1.0'
        and type(semantics.get('roles')) is dict
        and set(semantics['roles']) == {
            'object_current', 'edge_current', 'tombstone', 'whole_source_history',
            'publication_manifest', 'publication_attempt_phase'
        }, 'Exact six-role semantic descriptor required')
    _require(policy == {
        'profile': 'ashlar-local-current-delta4-sdk0102-source-policy/0.1',
        'selectedSourceProfile': 'ashlar-delta/0.4-xxhash64',
        'sourceRoles': [
            'object_current', 'edge_current', 'tombstone', 'whole_source_history',
            'publication_manifest', 'publication_attempt_phase'
        ],
        'sdkRelease': SDK_RELEASE,
        'sdkVersion': SDK_VERSION,
        'coreVersion': CORE_VERSION,
        'modelVersion': MODEL_VERSION,
        'platformArtifacts': {
            'darwin-arm64': {'sdkArchiveSha256': SDK_ARCHIVE_SHA256['darwin', 'arm64'],
                             'coreWheelSha256': CORE_WHEEL_SHA256['darwin', 'arm64']},
            'linux-aarch64': {'sdkArchiveSha256': SDK_ARCHIVE_SHA256['linux', 'aarch64'],
                              'coreWheelSha256': CORE_WHEEL_SHA256['linux', 'aarch64']},
            'linux-x86_64': {'sdkArchiveSha256': SDK_ARCHIVE_SHA256['linux', 'x86_64'],
                             'coreWheelSha256': CORE_WHEEL_SHA256['linux', 'x86_64']},
        },
        'qualification': 'Rust-backed Python Core Delta DDL proposal only; no Spark execution or source/ACK authority.'
    }, 'Exact SDK 0.10.2 source-policy manifest required')
    return manifest, semantics['roles']


def _parse_json_object(raw):
    def pairs(items):
        out = {}
        for key, value in items:
            _require(key not in out, 'UMF Core wheel provenance required')
            out[key] = value
        return out
    try:
        parsed = json.loads(raw, object_pairs_hook=pairs)
    except ValueError:
        raise ValueError('UMF Core wheel provenance required') from None
    _require(type(parsed) is dict, 'UMF Core wheel provenance required')
    return parsed


def _is_safe_relpath(rel):
    return (type(rel) is str and bool(rel) and not rel.startswith('/')
            and '\\' not in rel
            and all(part not in ('', '.', '..') for part in rel.split('/')))


def _is_bytecode_relpath(rel):
    if not rel.startswith('umf/') or not rel.endswith(('.pyc', '.pyo')):
        return False
    parts = rel.split('/')
    return (len(parts) >= 3 and parts[-2] == '__pycache__'
            and parts.count('__pycache__') == 1)


def _read_regular_file(path, maximum, *, with_stat=False):
    flags = os.O_RDONLY | getattr(os, 'O_NOFOLLOW', 0) | getattr(os, 'O_NONBLOCK', 0)
    try:
        fd = os.open(path, flags)
    except OSError:
        raise ValueError('UMF Python Core installation custody differs') from None
    try:
        metadata = os.fstat(fd)
        _require(stat.S_ISREG(metadata.st_mode),
                 'UMF Python Core installation custody differs')
        chunks = []
        remaining = maximum + 1
        while remaining:
            block = os.read(fd, min(remaining, 65536))
            if not block:
                break
            chunks.append(block)
            remaining -= len(block)
        raw = b''.join(chunks)
        _require(len(raw) <= maximum, 'UMF Python Core installation custody differs')
        return (raw, metadata) if with_stat else raw
    finally:
        os.close(fd)


def _raise_walk_error(error):
    raise ValueError('UMF Python Core installation custody differs') from error


def _distribution_root(distribution):
    root = Path(distribution.locate_file('')).resolve()
    dist_info = root / CORE_DIST_INFO
    _require(root.is_dir() and dist_info.is_dir() and not dist_info.is_symlink(),
             'UMF Python Core installation custody differs')
    return root


def _verify_bytecode(path, verified_sources):
    """Accept only a complete cache reproducible from the installed wheel source."""
    try:
        source = Path(importlib.util.source_from_cache(str(path.with_suffix('.pyc'))))
    except ValueError:
        raise ValueError('UMF Python Core installation custody differs') from None
    cache_optimizations = {
        Path(importlib.util.cache_from_source(str(source), optimization=tag)).name: level
        for level, tag in enumerate(('', '1', '2'))
    }
    optimization = cache_optimizations.get(path.with_suffix('.pyc').name)
    _require(source in verified_sources and optimization is not None,
             'UMF Python Core installation custody differs')
    source_bytes, metadata = verified_sources[source]
    raw = _read_regular_file(path, _MAX_INSTALLED_FILE_BYTES)
    _require(len(raw) >= 16 and raw[:4] == importlib.util.MAGIC_NUMBER,
             'UMF Python Core installation custody differs')
    flags = struct.unpack_from('<I', raw, 4)[0]
    _require(flags in (0, 1, 3), 'UMF Python Core installation custody differs')
    # Recreate the cache with the running interpreter's writer and the canonical
    # source filename. Only the RECORD-verified source reaches the compiler.
    code = compile(source_bytes, str(source), 'exec', dont_inherit=True,
                   optimize=optimization)
    if flags in (1, 3):
        expected = _bootstrap_external._code_to_hash_pyc(
            code, importlib.util.source_hash(source_bytes), checked=flags == 3)
    else:
        expected = _bootstrap_external._code_to_timestamp_pyc(
            code, int(metadata.st_mtime), metadata.st_size)
    _require(raw == expected, 'UMF Python Core installation custody differs')


def _verify_installed_core_distribution_custody(distribution, expected_record_sha):
    _require(sys.pycache_prefix is None,
             'UMF Python Core custody requires caches inside the installed package')
    root = _distribution_root(distribution)
    raw_record = _read_regular_file(root / CORE_DIST_INFO / 'RECORD', _MAX_RECORD_BYTES)
    _require(raw_record, 'UMF Python Core installation custody differs')
    raw_record = raw_record.decode('utf-8')
    rows = list(csv.reader(raw_record.splitlines()))
    seen = set()
    wheel_entries = []
    for row in rows:
        _require(len(row) == 3, 'UMF Python Core installation custody differs')
        rel, digest, size_text = row
        _require(_is_safe_relpath(rel) and rel not in seen,
                 'UMF Python Core installation custody differs')
        seen.add(rel)
        if rel in _INSTALLER_DIST_INFO_FILES:
            if rel == f'{CORE_DIST_INFO}/RECORD':
                _require(digest == '' and size_text == '',
                         'UMF Python Core installation custody differs')
            continue
        if _is_bytecode_relpath(rel):
            continue
        _require(rel.startswith(('umf/', CORE_DIST_INFO + '/')),
                 'UMF Python Core installation custody differs')
        alg, sep, b64 = digest.partition('=')
        _require(alg == 'sha256' and sep == '=' and len(b64) == 43
                 and all(ch in _URLS_B64_CHARS for ch in b64),
                 'UMF Python Core installation custody differs')
        _require(size_text.isascii() and size_text.isdecimal()
                 and str(int(size_text)) == size_text
                 and 0 <= int(size_text) <= _MAX_INSTALLED_FILE_BYTES,
                 'UMF Python Core installation custody differs')
        wheel_entries.append((rel, digest, size_text))
    _require(len(wheel_entries) == CORE_WHEEL_RECORD_COUNT,
             'UMF Python Core installation custody differs')
    wheel_entries.sort()
    canonical = '\n'.join(
        f'{rel},{dig},{size}' for rel, dig, size in wheel_entries
    ).encode('utf-8')
    _require(_sha(canonical) == expected_record_sha,
             'UMF Python Core installation custody differs')
    expected_paths = {rel for rel, _, _ in wheel_entries}
    package_root = root / 'umf'
    dist_info_root = root / CORE_DIST_INFO
    _require(package_root.is_dir() and not package_root.is_symlink()
             and dist_info_root.is_dir() and not dist_info_root.is_symlink(),
             'UMF Python Core installation custody differs')
    observed_paths = set()
    bytecode_paths = []
    for parent, dirs, names in os.walk(package_root, followlinks=False, onerror=_raise_walk_error):
        folder = Path(parent)
        _require(not any((folder / name).is_symlink() for name in dirs + names),
                 'UMF Python Core installation custody differs')
        rel_dir = folder.relative_to(root).parts
        if '__pycache__' in rel_dir:
            _require(rel_dir[-1] == '__pycache__' and not dirs
                     and all(name.endswith(('.pyc', '.pyo')) for name in names),
                     'UMF Python Core installation custody differs')
            bytecode_paths.extend(folder / name for name in names)
            continue
        for name in names:
            rel = (folder / name).relative_to(root).as_posix()
            _require(rel in expected_paths, 'UMF Python Core installation custody differs')
            observed_paths.add(rel)
    for parent, dirs, names in os.walk(dist_info_root, followlinks=False, onerror=_raise_walk_error):
        folder = Path(parent)
        _require(not any((folder / name).is_symlink() for name in dirs + names),
                 'UMF Python Core installation custody differs')
        for name in names:
            rel = (folder / name).relative_to(root).as_posix()
            if rel in _INSTALLER_DIST_INFO_FILES:
                continue
            _require(rel in expected_paths, 'UMF Python Core installation custody differs')
            observed_paths.add(rel)
    _require(observed_paths == expected_paths,
             'UMF Python Core installation custody differs')
    verified_sources = {}
    for rel, digest, size_text in wheel_entries:
        cur = root
        for part in rel.split('/'):
            cur = cur / part
            _require(not cur.is_symlink(), 'UMF Python Core installation custody differs')
        raw, metadata = _read_regular_file(cur, _MAX_INSTALLED_FILE_BYTES, with_stat=True)
        actual_digest = ('sha256='
                         + base64.urlsafe_b64encode(hashlib.sha256(raw).digest())
                         .rstrip(b'=').decode('ascii'))
        _require(len(raw) == int(size_text) and actual_digest == digest,
                 'UMF Python Core installation custody differs')
        if rel.startswith('umf/') and cur.suffix == '.py':
            verified_sources[cur] = (raw, metadata)
    for path in bytecode_paths:
        _verify_bytecode(path, verified_sources)


def _selected_core_wheel_sha256():
    key = (sys.platform, platform.machine())
    expected = CORE_WHEEL_SHA256.get(key)
    expected_url = CORE_WHEEL_URL.get(key)
    expected_record_sha = CORE_WHEEL_RECORD_SHA256.get(key)
    _require(expected is not None and expected_url is not None
             and expected_record_sha is not None,
             'Supported UMF Python Core 0.10.24 platform required')
    distribution = importlib.metadata.distribution('umf-core')
    _require(distribution.version == CORE_VERSION, 'UMF Python Core 0.10.24 required')
    root = _distribution_root(distribution)
    raw = _read_regular_file(root / CORE_DIST_INFO / 'direct_url.json', _MAX_DIRECT_URL_BYTES)
    _require(raw, 'UMF Core wheel provenance required')
    direct_url = _parse_json_object(raw)
    _require(direct_url.get('url') == expected_url
             and 'dir_info' not in direct_url
             and 'vcs_info' not in direct_url
             and 'subdirectory' not in direct_url,
             'UMF Python Core wheel differs from the selected release')
    _require('archive_info' in direct_url and type(direct_url['archive_info']) is dict,
             'UMF Core wheel provenance required')
    archive_info = direct_url['archive_info']
    _require(set(archive_info).issubset({'hash', 'hashes'}),
             'UMF Core wheel provenance required')
    recorded_sha256 = None
    if 'hashes' in archive_info:
        hashes = archive_info['hashes']
        _require(type(hashes) is dict and set(hashes) == {'sha256'}
                 and type(hashes['sha256']) is str
                 and len(hashes['sha256']) == 64
                 and all(ch in '0123456789abcdef' for ch in hashes['sha256']),
                 'UMF Core wheel provenance required')
        sha256_value = hashes.get('sha256')
        _require(type(sha256_value) is str and sha256_value == expected,
                 'UMF Python Core wheel differs from the selected release')
        recorded_sha256 = sha256_value
    if 'hash' in archive_info:
        legacy_hash = archive_info['hash']
        _require(type(legacy_hash) is str, 'UMF Core wheel provenance required')
        algorithm, separator, digest = legacy_hash.partition('=')
        _require(algorithm == 'sha256' and separator == '=' and digest == expected,
                 'UMF Python Core wheel differs from the selected release')
        if recorded_sha256 is not None:
            _require(digest == recorded_sha256,
                     'UMF Python Core wheel differs from the selected release')
        recorded_sha256 = digest
    if recorded_sha256 is None:
        _verify_installed_core_distribution_custody(distribution, expected_record_sha)
    return expected


def selected_platform_artifacts():
    key = (sys.platform, platform.machine())
    _require(key in CORE_WHEEL_SHA256 and key in SDK_ARCHIVE_SHA256,
             'Supported UMF SDK 0.10.2 platform required')
    return {'sdk_archive_sha256': SDK_ARCHIVE_SHA256[key],
            'core_wheel_sha256': _selected_core_wheel_sha256()}


class LocalUmfDelta4Sdk0102Bridge:
    """Pure Python adapter over the pinned Rust-backed UMF Core Delta DDL operation."""

    def __init__(self, manifest, role_semantics, execute):
        self.manifest = manifest
        self.role_semantics = role_semantics
        self._execute = execute

    @classmethod
    def open(cls):
        manifest, roles = pinned_sdk0102_resources()
        _selected_core_wheel_sha256()
        import umf
        _require(getattr(umf, '__version__', None) == CORE_VERSION,
                 'UMF Python Core runtime version differs')
        info = umf.adapter_info('delta-ddl')
        _require(type(info) is dict and info.get('profile') == DELTA_DDL_PROFILE
                 and info.get('operations', {}).get('realizeSparkDelta4') == DELTA_DDL_OPERATION,
                 'UMF Rust Delta DDL operation profile differs')
        return cls(manifest, roles, umf.execute_adapter)

    def __enter__(self):
        return self

    def __exit__(self, kind, value, traceback):
        return False

    def realize(self, source_bytes, location, carrier_role):
        _require(type(source_bytes) is bytes and 0 < len(source_bytes) <= 1048576
                 and carrier_role in self.role_semantics
                 and type(location) is str and location.startswith('/')
                 and len(location.encode('utf-8')) <= 4096,
                 'Bounded exact `.4` source and local Delta target required')
        try:
            document = json.loads(source_bytes.decode('utf-8'))
        except (UnicodeDecodeError, ValueError):
            raise ValueError('Exact UTF-8 UMF source document required') from None
        proposal = self._execute('delta-ddl', 'realizeSparkDelta4',
            document=document, target={'kind': 'delta-path', 'path': location})
        return admit_proposal(proposal, source_bytes, location, carrier_role,
                              self.role_semantics[carrier_role])


def realize_current_six_role_proposals(output):
    """Bind Rust-backed DDL proposals to all six exact `.4` carrier sources."""
    from .managed_current_carriers import load_current_managed_carriers
    from .schema_rows import LOCAL_CURRENT_ROLE_TO_UMF
    output = Path(output)
    _require(output.is_absolute() and output.resolve() == output,
             'Canonical absolute six-role proposal root required')
    carriers = load_current_managed_carriers('ashlar-delta/0.4-xxhash64')
    sources = dict(carriers.inputs)
    result = {}
    with LocalUmfDelta4Sdk0102Bridge.open() as bridge:
        for local_role, carrier_role in LOCAL_CURRENT_ROLE_TO_UMF.items():
            source = sources.get(carrier_role + '.umf.json')
            _require(type(source) is bytes, 'Exact original `.4` carrier source required')
            result[local_role] = bridge.realize(source, str(output / local_role), carrier_role)
    _require(set(result) == set(LOCAL_CURRENT_ROLE_TO_UMF),
             'Complete six-role SDK 0.10.2 output binding required')
    return result
