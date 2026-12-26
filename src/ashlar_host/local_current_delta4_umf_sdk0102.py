# SPDX-License-Identifier: MIT OR Apache-2.0
"""UMF SDK 0.10.2 / Python Core 0.10.24 Rust-backed Delta 4 realization."""
import hashlib
import importlib.metadata
import json
import platform
import sys
from importlib.resources import files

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


def _selected_core_wheel_sha256():
    key = (sys.platform, platform.machine())
    expected = CORE_WHEEL_SHA256.get(key)
    expected_url = CORE_WHEEL_URL.get(key)
    _require(expected is not None and expected_url is not None,
             'Supported UMF Python Core 0.10.24 platform required')
    distribution = importlib.metadata.distribution('umf-core')
    _require(distribution.version == CORE_VERSION, 'UMF Python Core 0.10.24 required')
    raw = distribution.read_text('direct_url.json')
    _require(type(raw) is str, 'UMF Core wheel provenance required')
    try:
        direct_url = json.loads(raw)
        if type(direct_url) is not dict:
            raise TypeError('direct_url.json must be an object')
        archive_info = direct_url.get('archive_info')
        hashes = archive_info.get('hashes') if type(archive_info) is dict else None
        recorded_hash = hashes.get('sha256') if type(hashes) is dict else None
    except (ValueError, TypeError, KeyError):
        raise ValueError('UMF Core wheel provenance required') from None
    _require(direct_url.get('url') == expected_url
             and (recorded_hash is None or recorded_hash == expected),
             'UMF Python Core wheel differs from the selected release')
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
    from pathlib import Path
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
