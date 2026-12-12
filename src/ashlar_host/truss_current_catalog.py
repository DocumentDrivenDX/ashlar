# SPDX-License-Identifier: MIT OR Apache-2.0
"""Versioned current Truss / UMF 0.10 catalog custody and interpretation."""
from dataclasses import dataclass
import hashlib
import importlib.resources
import importlib.metadata
import json
import re
from types import MappingProxyType
from typing import Optional

CURRENT_TRUSS_VERSION = '0.0.44'
CURRENT_TRUSS_045_VERSION = '0.0.45'
CURRENT_TRUSS_048_VERSION = '0.0.48'
CURRENT_TRUSS_049_VERSION = '0.0.49'
CURRENT_TRUSS_050_VERSION = '0.0.50'
CURRENT_TRUSS_051_VERSION = '0.0.51'
CURRENT_TRUSS_052_CANDIDATE_VERSION = '0.0.52'
CURRENT_TRUSS_053_FRESH_VERSION = '0.0.53'
CURRENT_TRUSS_054_FRESH_VERSION = '0.0.54'
CURRENT_TRUSS_055_FRESH_VERSION = '0.0.55'
CURRENT_TRUSS_058_FRESH_VERSION = '0.0.58'
CURRENT_TRUSS_045_WHEEL_SHA256 = '1a1328a50415ae5e37d0d9b398d85b9c0700c0c8869208399773996feefb966c'
CURRENT_TRUSS_045_RUNTIME_MANIFEST_SHA256 = '71c4c3d4c05a2229c4cdec1643cabe0da7055965f0b0d23195e83ad780042a2e'
CURRENT_TRUSS_048_WHEEL_SHA256 = '1aedf614ff3d3ff7a61bd4d91887ede650a7135d1239e8564c1c297c0ddc37c3'
CURRENT_TRUSS_048_RUNTIME_MANIFEST_SHA256 = 'c4339ac7f09ab5a004c272ab00962107a970938004c1765ec4163e4d5ca9b6f0'
CURRENT_TRUSS_049_WHEEL_SHA256 = '7ea14b2787f02cbeec9ad99d835adbcc30c684fd5be8e0765a1d8198b50e7182'
CURRENT_TRUSS_049_RUNTIME_MANIFEST_SHA256 = '288801f7177338328441b5d3ce9328af31740ebf513f04ea45e30ae316a9f3a4'
CURRENT_TRUSS_050_WHEEL_SHA256 = '7b0483bb0c624c98515cf38ec30bbbf1ca43c1250e8880e5d00d520b4b7eec00'
CURRENT_TRUSS_050_RUNTIME_MANIFEST_SHA256 = '288801f7177338328441b5d3ce9328af31740ebf513f04ea45e30ae316a9f3a4'
CURRENT_TRUSS_051_WHEEL_SHA256 = 'eb59141c48e94bb93ab7053e9e8725012eee1749e4432e9c71804d23abbdff57'
CURRENT_TRUSS_051_RUNTIME_MANIFEST_SHA256 = '288801f7177338328441b5d3ce9328af31740ebf513f04ea45e30ae316a9f3a4'
CURRENT_TRUSS_052_CANDIDATE_WHEEL_SHA256 = '00d8b11abc83d9c84fa131ae6f3eef23ecad9d321d4b04a13641ed31c77e9747'
CURRENT_TRUSS_052_CANDIDATE_RUNTIME_MANIFEST_SHA256 = '5ecb599f65d64e6656bf6c83c30cea6e2aefd488cb3fe821b749458d5e9b3522'
CURRENT_TRUSS_053_FRESH_WHEEL_SHA256 = 'a6c8568d676cd69675dc27d92fdfed2b85b69089ff0007d2b5bd2f5f48be6d89'
CURRENT_TRUSS_053_FRESH_RUNTIME_MANIFEST_SHA256 = '5ecb599f65d64e6656bf6c83c30cea6e2aefd488cb3fe821b749458d5e9b3522'
CURRENT_TRUSS_054_FRESH_WHEEL_SHA256 = '4aebc56e92fdbde6714d9b811860707d2ffc9b0edbc63cc91e9dc3488c042b52'
# .54 changes only public Python contract exports; its native catalog/feed and
# LocalPostgres runtime members and installed manifest are byte-identical to .53.
CURRENT_TRUSS_054_FRESH_RUNTIME_MANIFEST_SHA256 = CURRENT_TRUSS_053_FRESH_RUNTIME_MANIFEST_SHA256
CURRENT_TRUSS_055_FRESH_WHEEL_SHA256 = '156df20641d8c4fee6d836c6b29266a0a7eb3b1299c407e430ce0d2c07a79805'
# .55 only extends the bounded public installation operation; its native
# runtime and installed catalog manifest remain byte-identical to .53/.54.
CURRENT_TRUSS_055_FRESH_RUNTIME_MANIFEST_SHA256 = CURRENT_TRUSS_053_FRESH_RUNTIME_MANIFEST_SHA256
CURRENT_TRUSS_058_FRESH_WHEEL_SHA256 = '4ccdabc4aec8670794036d095c6e0e55d687a745d22d48e0d3362a4df2bda778'
CURRENT_TRUSS_058_FRESH_RUNTIME_MANIFEST_SHA256 = 'a6fd2a6359cadb03c6e11aaa0aad83aac832b7e17c066f134886d3cd5ea248b5'
CURRENT_052_CUSTODY_PROFILE = 'ashlar-truss-052-local-candidate-source-custody/0.1'
CURRENT_053_FRESH_CUSTODY_PROFILE = 'ashlar-truss-053-fresh-baseline-source-custody/0.1'
CURRENT_054_FRESH_CUSTODY_PROFILE = 'ashlar-truss-054-fresh-baseline-source-custody/0.1'
CURRENT_055_FRESH_CUSTODY_PROFILE = 'ashlar-truss-055-fresh-baseline-source-custody/0.1'
CURRENT_058_FRESH_CUSTODY_PROFILE = 'ashlar-truss-058-fresh-baseline-source-custody/0.1'
CURRENT_REPORT_VERSION = 'truss-catalog-registration-report/0.6'
CURRENT_VIEW_VERSION = 'truss-catalog-view/0.2.0'
CURRENT_VIEW_PROFILE = ('truss-complete-catalog-view', '0.4')
CURRENT_VIEW_PROFILE_SHA256 = '782025c3dfcf49bd676c67df3d62269f78793a31358a18556c2c2689d5fbc436'
CURRENT_LAYOUT_PROFILE_SHA256 = 'cf417e0af5d37dd61fa5f39f818d2e7282a29e6c6c6ab7fc0b26dcdde99e7dec'
CURRENT_EVIDENCE_PROFILE = 'ashlar-truss-current-catalog-evidence/0.1'
CURRENT_045_EVIDENCE_PROFILE = 'ashlar-truss-current-catalog-evidence/0.2'
CURRENT_048_EVIDENCE_PROFILE = 'ashlar-truss-current-catalog-evidence/0.3'
CURRENT_049_EVIDENCE_PROFILE = 'ashlar-truss-current-catalog-evidence/0.4'
CURRENT_050_EVIDENCE_PROFILE = 'ashlar-truss-current-catalog-evidence/0.5'
CURRENT_051_EVIDENCE_PROFILE = 'ashlar-truss-current-catalog-evidence/0.6'
CURRENT_052_CANDIDATE_EVIDENCE_PROFILE = 'ashlar-truss-current-catalog-evidence/0.7-local-candidate'
CURRENT_053_FRESH_EVIDENCE_PROFILE = 'ashlar-truss-current-catalog-evidence/0.8-fresh-baseline'
CURRENT_054_FRESH_EVIDENCE_PROFILE = CURRENT_053_FRESH_EVIDENCE_PROFILE
CURRENT_055_FRESH_EVIDENCE_PROFILE = CURRENT_053_FRESH_EVIDENCE_PROFILE


def require_current_truss_runtime(version, *, runtime_manifest=None, direct_url=None):
    """Bind versioned source admission to the selected public package release."""
    if version == CURRENT_TRUSS_VERSION:
        return CURRENT_EVIDENCE_PROFILE
    pins = {
        CURRENT_TRUSS_045_VERSION: (CURRENT_TRUSS_045_WHEEL_SHA256,
                                    CURRENT_TRUSS_045_RUNTIME_MANIFEST_SHA256,
                                    CURRENT_045_EVIDENCE_PROFILE),
        CURRENT_TRUSS_048_VERSION: (CURRENT_TRUSS_048_WHEEL_SHA256,
                                    CURRENT_TRUSS_048_RUNTIME_MANIFEST_SHA256,
                                    CURRENT_048_EVIDENCE_PROFILE),
        CURRENT_TRUSS_049_VERSION: (CURRENT_TRUSS_049_WHEEL_SHA256,
                                    CURRENT_TRUSS_049_RUNTIME_MANIFEST_SHA256,
                                    CURRENT_049_EVIDENCE_PROFILE),
        CURRENT_TRUSS_050_VERSION: (CURRENT_TRUSS_050_WHEEL_SHA256,
                                    CURRENT_TRUSS_050_RUNTIME_MANIFEST_SHA256,
                                    CURRENT_050_EVIDENCE_PROFILE),
        CURRENT_TRUSS_051_VERSION: (CURRENT_TRUSS_051_WHEEL_SHA256,
                                    CURRENT_TRUSS_051_RUNTIME_MANIFEST_SHA256,
                                    CURRENT_051_EVIDENCE_PROFILE),
        CURRENT_TRUSS_052_CANDIDATE_VERSION: (CURRENT_TRUSS_052_CANDIDATE_WHEEL_SHA256,
                                    CURRENT_TRUSS_052_CANDIDATE_RUNTIME_MANIFEST_SHA256,
                                    CURRENT_052_CANDIDATE_EVIDENCE_PROFILE),
        CURRENT_TRUSS_053_FRESH_VERSION: (CURRENT_TRUSS_053_FRESH_WHEEL_SHA256,
                                    CURRENT_TRUSS_053_FRESH_RUNTIME_MANIFEST_SHA256,
                                    CURRENT_053_FRESH_EVIDENCE_PROFILE),
        CURRENT_TRUSS_054_FRESH_VERSION: (CURRENT_TRUSS_054_FRESH_WHEEL_SHA256,
                                    CURRENT_TRUSS_054_FRESH_RUNTIME_MANIFEST_SHA256,
                                    CURRENT_053_FRESH_EVIDENCE_PROFILE),
        CURRENT_TRUSS_055_FRESH_VERSION: (CURRENT_TRUSS_055_FRESH_WHEEL_SHA256,
                                    CURRENT_TRUSS_055_FRESH_RUNTIME_MANIFEST_SHA256,
                                    CURRENT_053_FRESH_EVIDENCE_PROFILE),
        CURRENT_TRUSS_058_FRESH_VERSION: (CURRENT_TRUSS_058_FRESH_WHEEL_SHA256,
                                    CURRENT_TRUSS_058_FRESH_RUNTIME_MANIFEST_SHA256,
                                    CURRENT_053_FRESH_EVIDENCE_PROFILE),
    }
    if version not in pins:
        raise ValueError('Supported current Truss runtime profile required')
    wheel_pin, manifest_pin, profile = pins[version]
    if type(runtime_manifest) is not bytes or hashlib.sha256(runtime_manifest).hexdigest() != manifest_pin:
        raise ValueError(f'Truss {version} installed runtime manifest differs from the published release')
    if type(direct_url) is not str:
        raise ValueError(f'Truss {version} public wheel provenance required')
    try:
        origin = json.loads(direct_url)
        wheel_sha = origin['archive_info']['hashes']['sha256']
    except (ValueError, TypeError, KeyError):
        raise ValueError(f'Truss {version} public wheel provenance required') from None
    if wheel_sha != wheel_pin:
        raise ValueError(f'Truss {version} installed wheel differs from the published release')
    return profile


def installed_truss_distribution():
    """Resolve one installed public Truss distribution without import-name ambiguity."""
    found = []
    for name in ('truss-toolkit', 'umf-truss'):
        try:
            found.append(importlib.metadata.distribution(name))
        except importlib.metadata.PackageNotFoundError:
            pass
    if len(found) != 1:
        raise ValueError('Exactly one selected Truss distribution required')
    distribution = found[0]
    name = (distribution.metadata.get('Name') or '').lower().replace('_', '-')
    expected = 'umf-truss' if distribution.version in (CURRENT_TRUSS_051_VERSION,
                                                        CURRENT_TRUSS_052_CANDIDATE_VERSION,
                                                        CURRENT_TRUSS_053_FRESH_VERSION,
                                                        CURRENT_TRUSS_054_FRESH_VERSION,
                                                        CURRENT_TRUSS_055_FRESH_VERSION, CURRENT_TRUSS_058_FRESH_VERSION) else 'truss-toolkit'
    if name != expected:
        raise ValueError(f'Truss {distribution.version} distribution identity differs')
    return distribution


def installed_truss_version():
    """Return the release version from its expected installed distribution name."""
    return installed_truss_distribution().version


def installed_current_truss_profile():
    """Return the versioned profile only for a pinned installed public release."""
    try:
        distribution = installed_truss_distribution()
        version = distribution.version
    except importlib.metadata.PackageNotFoundError:
        raise ValueError('Installed Truss toolkit version required') from None
    if version == CURRENT_TRUSS_VERSION:
        return require_current_truss_runtime(version)
    if version not in (CURRENT_TRUSS_045_VERSION, CURRENT_TRUSS_048_VERSION,
                       CURRENT_TRUSS_049_VERSION, CURRENT_TRUSS_050_VERSION,
                       CURRENT_TRUSS_051_VERSION, CURRENT_TRUSS_052_CANDIDATE_VERSION,
                       CURRENT_TRUSS_053_FRESH_VERSION, CURRENT_TRUSS_054_FRESH_VERSION,
                       CURRENT_TRUSS_055_FRESH_VERSION, CURRENT_TRUSS_058_FRESH_VERSION):
        raise ValueError('Supported current Truss runtime profile required')
    try:
        manifest = importlib.resources.files('truss').joinpath(
            '_catalog_runtime/manifest.json').read_bytes()
        direct_url = distribution.read_text('direct_url.json')
    except (ModuleNotFoundError, FileNotFoundError, TypeError):
        raise ValueError(f'Truss {version} installed runtime provenance required') from None
    return require_current_truss_runtime(version, runtime_manifest=manifest,
                                         direct_url=direct_url)


def installed_truss_053_fresh_source_custody_profile():
    """Require the exact .53 fresh-baseline package without upgrading old installations."""
    if installed_truss_distribution().version != CURRENT_TRUSS_053_FRESH_VERSION:
        raise ValueError('Installed Truss 0.0.53 fresh-baseline runtime required')
    if installed_current_truss_profile() != CURRENT_053_FRESH_EVIDENCE_PROFILE:
        raise ValueError('Installed Truss 0.0.53 fresh-baseline runtime required')
    return CURRENT_053_FRESH_CUSTODY_PROFILE


def installed_truss_054_fresh_source_custody_profile():
    """Require exact .54 package identity with the unchanged .53 native profile."""
    if installed_truss_distribution().version != CURRENT_TRUSS_054_FRESH_VERSION:
        raise ValueError('Installed Truss 0.0.54 fresh-baseline runtime required')
    if installed_current_truss_profile() != CURRENT_053_FRESH_EVIDENCE_PROFILE:
        raise ValueError('Installed Truss 0.0.54 fresh-baseline runtime required')
    return CURRENT_054_FRESH_CUSTODY_PROFILE


def installed_truss_055_fresh_source_custody_profile():
    """Require exact .55 package identity with the unchanged fresh native profile."""
    if installed_truss_distribution().version != CURRENT_TRUSS_055_FRESH_VERSION:
        raise ValueError('Installed Truss 0.0.55 fresh-baseline runtime required')
    if installed_current_truss_profile() != CURRENT_053_FRESH_EVIDENCE_PROFILE:
        raise ValueError('Installed Truss 0.0.55 fresh-baseline runtime required')
    return CURRENT_055_FRESH_CUSTODY_PROFILE


def installed_fresh_truss_runtime_pins():
    """Return immutable exact pins for one admitted installed fresh Truss release.

    This helper exposes versioned installation metadata to current fresh-cohort
    adapters. It does not establish source selection, ACK or other authority.
    """
    version = installed_truss_version()
    supported = {
        CURRENT_TRUSS_053_FRESH_VERSION: (
            CURRENT_TRUSS_053_FRESH_WHEEL_SHA256,
            CURRENT_TRUSS_053_FRESH_RUNTIME_MANIFEST_SHA256,
            CURRENT_053_FRESH_CUSTODY_PROFILE),
        CURRENT_TRUSS_054_FRESH_VERSION: (
            CURRENT_TRUSS_054_FRESH_WHEEL_SHA256,
            CURRENT_TRUSS_054_FRESH_RUNTIME_MANIFEST_SHA256,
            CURRENT_054_FRESH_CUSTODY_PROFILE),
        CURRENT_TRUSS_055_FRESH_VERSION: (
            CURRENT_TRUSS_055_FRESH_WHEEL_SHA256,
            CURRENT_TRUSS_055_FRESH_RUNTIME_MANIFEST_SHA256,
            CURRENT_055_FRESH_CUSTODY_PROFILE),
        CURRENT_TRUSS_058_FRESH_VERSION: (
            CURRENT_TRUSS_058_FRESH_WHEEL_SHA256,
            CURRENT_TRUSS_058_FRESH_RUNTIME_MANIFEST_SHA256,
            CURRENT_058_FRESH_CUSTODY_PROFILE),
    }
    selected = supported.get(version)
    if selected is None or installed_current_truss_profile() != CURRENT_053_FRESH_EVIDENCE_PROFILE:
        raise ValueError('Exact installed fresh Truss runtime pins required')
    wheel_sha256, manifest_sha256, source_custody_profile = selected
    return MappingProxyType({
        'version': version,
        'wheel_sha256': wheel_sha256,
        'manifest_sha256': manifest_sha256,
        'source_custody_profile': source_custody_profile,
    })


def installed_truss_052_source_custody_profile():
    """Require the shared exact .52 installed profile before custody selection."""
    if installed_truss_distribution().version != CURRENT_TRUSS_052_CANDIDATE_VERSION:
        raise ValueError('Installed Truss 0.0.52 custody runtime required')
    if installed_current_truss_profile() != CURRENT_052_CANDIDATE_EVIDENCE_PROFILE:
        raise ValueError('Installed Truss 0.0.52 custody runtime required')
    return CURRENT_052_CUSTODY_PROFILE


@dataclass(frozen=True)
class CurrentCatalogEvidence:
    truss_version: str
    reports: dict
    views: dict
    sources: dict
    runtime_wheel_sha256: Optional[str] = None
    runtime_manifest_sha256: Optional[str] = None

    def __post_init__(self):
        if self.truss_version not in (CURRENT_TRUSS_VERSION, CURRENT_TRUSS_045_VERSION,
                                      CURRENT_TRUSS_048_VERSION, CURRENT_TRUSS_049_VERSION,
                                      CURRENT_TRUSS_050_VERSION, CURRENT_TRUSS_051_VERSION,
                                      CURRENT_TRUSS_052_CANDIDATE_VERSION,
                                      CURRENT_TRUSS_053_FRESH_VERSION,
                                      CURRENT_TRUSS_054_FRESH_VERSION,
                                      CURRENT_TRUSS_055_FRESH_VERSION, CURRENT_TRUSS_058_FRESH_VERSION):
            raise ValueError('Supported versioned current Truss catalog evidence required')
        pins = {CURRENT_TRUSS_045_VERSION: (CURRENT_TRUSS_045_WHEEL_SHA256,
                                            CURRENT_TRUSS_045_RUNTIME_MANIFEST_SHA256),
                CURRENT_TRUSS_048_VERSION: (CURRENT_TRUSS_048_WHEEL_SHA256,
                                            CURRENT_TRUSS_048_RUNTIME_MANIFEST_SHA256),
                CURRENT_TRUSS_049_VERSION: (CURRENT_TRUSS_049_WHEEL_SHA256,
                                            CURRENT_TRUSS_049_RUNTIME_MANIFEST_SHA256),
                CURRENT_TRUSS_050_VERSION: (CURRENT_TRUSS_050_WHEEL_SHA256,
                                            CURRENT_TRUSS_050_RUNTIME_MANIFEST_SHA256),
                CURRENT_TRUSS_051_VERSION: (CURRENT_TRUSS_051_WHEEL_SHA256,
                                            CURRENT_TRUSS_051_RUNTIME_MANIFEST_SHA256),
                CURRENT_TRUSS_052_CANDIDATE_VERSION: (CURRENT_TRUSS_052_CANDIDATE_WHEEL_SHA256,
                                            CURRENT_TRUSS_052_CANDIDATE_RUNTIME_MANIFEST_SHA256),
                CURRENT_TRUSS_053_FRESH_VERSION: (CURRENT_TRUSS_053_FRESH_WHEEL_SHA256,
                                            CURRENT_TRUSS_053_FRESH_RUNTIME_MANIFEST_SHA256),
                CURRENT_TRUSS_054_FRESH_VERSION: (CURRENT_TRUSS_054_FRESH_WHEEL_SHA256,
                                            CURRENT_TRUSS_054_FRESH_RUNTIME_MANIFEST_SHA256),
                CURRENT_TRUSS_055_FRESH_VERSION: (CURRENT_TRUSS_055_FRESH_WHEEL_SHA256,
                                            CURRENT_TRUSS_055_FRESH_RUNTIME_MANIFEST_SHA256),
                CURRENT_TRUSS_058_FRESH_VERSION: (CURRENT_TRUSS_058_FRESH_WHEEL_SHA256,
                                            CURRENT_TRUSS_058_FRESH_RUNTIME_MANIFEST_SHA256)}
        if self.truss_version in pins and (self.runtime_wheel_sha256,
                self.runtime_manifest_sha256) != pins[self.truss_version]:
            raise ValueError(f'Truss {self.truss_version} runtime-attested catalog evidence required')

    @property
    def profile(self):
        return {CURRENT_TRUSS_VERSION: CURRENT_EVIDENCE_PROFILE,
                CURRENT_TRUSS_045_VERSION: CURRENT_045_EVIDENCE_PROFILE,
                CURRENT_TRUSS_048_VERSION: CURRENT_048_EVIDENCE_PROFILE,
                CURRENT_TRUSS_049_VERSION: CURRENT_049_EVIDENCE_PROFILE,
                CURRENT_TRUSS_050_VERSION: CURRENT_050_EVIDENCE_PROFILE,
                CURRENT_TRUSS_051_VERSION: CURRENT_051_EVIDENCE_PROFILE,
                CURRENT_TRUSS_052_CANDIDATE_VERSION: CURRENT_052_CANDIDATE_EVIDENCE_PROFILE,
                CURRENT_TRUSS_053_FRESH_VERSION: CURRENT_053_FRESH_EVIDENCE_PROFILE,
                CURRENT_TRUSS_054_FRESH_VERSION: CURRENT_053_FRESH_EVIDENCE_PROFILE,
                CURRENT_TRUSS_055_FRESH_VERSION: CURRENT_053_FRESH_EVIDENCE_PROFILE,
                CURRENT_TRUSS_058_FRESH_VERSION: CURRENT_053_FRESH_EVIDENCE_PROFILE}[self.truss_version]


def require_installed_current_catalog_evidence(evidence):
    """Prevent constructed .45 evidence from claiming an uninstalled runtime."""
    if not isinstance(evidence, CurrentCatalogEvidence):
        raise ValueError('Versioned current Truss catalog evidence required')
    if evidence.truss_version in (CURRENT_TRUSS_045_VERSION, CURRENT_TRUSS_048_VERSION,
                                  CURRENT_TRUSS_049_VERSION, CURRENT_TRUSS_050_VERSION,
                                  CURRENT_TRUSS_051_VERSION,
                                  CURRENT_TRUSS_052_CANDIDATE_VERSION,
                                  CURRENT_TRUSS_053_FRESH_VERSION,
                                  CURRENT_TRUSS_054_FRESH_VERSION,
                                  CURRENT_TRUSS_055_FRESH_VERSION, CURRENT_TRUSS_058_FRESH_VERSION):
        if (installed_truss_version() != evidence.truss_version
                or installed_current_truss_profile() != evidence.profile):
            raise ValueError(f'Installed Truss {evidence.truss_version} runtime profile required for graph admission')
    return evidence.profile


def parse_current_catalog_json(raw):
    """Parse current Truss catalog/report/source JSON, refusing duplicate members."""
    def pairs(items):
        result = {}
        for key, value in items:
            if key in result:
                raise ValueError('Duplicate current Truss JSON member')
            result[key] = value
        return result
    return json.loads(raw, object_pairs_hook=pairs)


def _sha(value):
    return type(value) is str and re.fullmatch(r'[0-9a-f]{64}', value) is not None


def resolve_current_accepted_sources(report, revision, sources):
    """Match report 0.6 accepted references to exact public UMF 0.10 source bytes.

    `sources` is keyed by ``(catalog_revision, document_id)`` and each value
    carries its public source identity and original content bytes.
    """
    if report.get('interfaceVersion') != CURRENT_REPORT_VERSION:
        raise ValueError('Current Truss registration report 0.6 required')
    if report.get('revision') != revision:
        raise ValueError('Current Truss report revision differs')
    accepted = report.get('acceptedInput', {}).get('documents')
    validations = report.get('source', {}).get('documentValidations')
    if type(accepted) is not list or not accepted or type(validations) is not list:
        raise ValueError('Current accepted source references required')
    registration_id = report.get('registrationId')
    if type(registration_id) is not str or not registration_id:
        raise ValueError('Current report registration identity required')
    versions = report.get('source', {}).get('umf')
    if type(versions) is not list or not any(type(x) is dict and x.get('version') == '0.10.0' for x in versions):
        raise ValueError('Original UMF 0.10 source profile required')
    by_validation = {}
    for item in validations:
        if type(item) is not dict or item.get('documentId') in by_validation:
            raise ValueError('Distinct current source validation references required')
        by_validation[item.get('documentId')] = item
    models = {}
    for item in accepted:
        if type(item) is not dict:
            raise ValueError('Current accepted document reference required')
        document_id = item.get('documentId')
        document_revision = item.get('documentRevision')
        artifact = item.get('artifact')
        if (type(document_id) is not str or not document_id or type(document_revision) is not str
                or not document_revision or type(artifact) is not dict
                or type(artifact.get('identity')) is not str or not artifact['identity']
                or not _sha(artifact.get('sha256'))):
            raise ValueError('Exact current accepted document identity and digest required')
        validation = by_validation.get(document_id)
        source = sources.get((revision, document_id))
        if (type(validation) is not dict or validation.get('valid') is not True
                or validation.get('documentId') != document_id
                or validation.get('contentSha256') != artifact['sha256']
                or source is None):
            raise ValueError('Current accepted source reference differs from report')
        if (source.document_id != document_id or source.document_revision != document_revision
                or source.artifact_identity != artifact['identity']
                or getattr(source, 'registration_id', None) != registration_id
                or source.sha256 != artifact['sha256']
                or type(source.content) is not bytes or hashlib.sha256(source.content).hexdigest() != artifact['sha256']):
            raise ValueError('Public accepted source identity, revision or digest differs from report')
        if getattr(source, 'catalog_revision', int(revision)) != int(revision):
            raise ValueError('Public accepted source catalog revision differs')
        model = parse_current_catalog_json(source.content)
        if type(model) is not dict or model.get('umf') != '0.10.0' or model.get('id') != document_id:
            raise ValueError('Exact original UMF 0.10 document required')
        models[document_id] = (model, source.content, document_revision, artifact['sha256'])
    if set(by_validation) != set(models):
        raise ValueError('Current report source inventory differs from accepted documents')
    return models


def interpret_current_catalog(revision, report_raw, view_raw, sources, *, truss_version=CURRENT_TRUSS_VERSION):
    """Project only Truss-assigned current IDs onto exact accepted UMF 0.10 bytes."""
    from .truss_graph_admission import admitted_facets
    if type(revision) is not str or not revision.isascii() or not revision.isdecimal() or str(int(revision)) != revision:
        raise ValueError('Canonical current catalog revision required')
    report = parse_current_catalog_json(report_raw)
    models = resolve_current_accepted_sources(report, revision, sources)
    catalog = parse_current_catalog_json(view_raw)
    if (catalog.get('interfaceVersion') != CURRENT_VIEW_VERSION
            or catalog.get('scope') != {'kind': 'complete'}
            or catalog.get('catalogRevision') != revision):
        raise ValueError('Complete Truss catalog view 0.2.0 for the accepted revision required')
    view_profile = catalog.get('viewProfile')
    if (type(view_profile) is not dict
            or (view_profile.get('identity'), view_profile.get('version')) != CURRENT_VIEW_PROFILE
            or view_profile.get('sha256') != CURRENT_VIEW_PROFILE_SHA256):
        raise ValueError('Truss complete catalog view profile 0.4 required')
    layout = catalog.get('layoutProfile')
    if (type(layout) is not dict or layout.get('identity') != 'truss-layout'
            or layout.get('version') != '1.0' or layout.get('sha256') != CURRENT_LAYOUT_PROFILE_SHA256):
        raise ValueError('Truss layout profile 1.0 required')
    report_layout = report.get('acceptedInput', {}).get('layoutProfile')
    if (type(report_layout) is not dict or report_layout.get('identity') != layout['identity']
            or report_layout.get('version') != layout['version']
            or report_layout.get('sha256') != layout['sha256']):
        raise ValueError('Current report and catalog view layout profiles differ')
    if not _sha(catalog.get('inventorySha256')) or not _sha(catalog.get('consistencyEvidenceSha256')):
        raise ValueError('Current catalog inventory and consistency evidence digests required')
    definitions = catalog.get('definitions')
    if type(definitions) is not list or not definitions:
        raise ValueError('Complete current catalog definition inventory required')
    source_by_doc = {doc: model for doc, model in models.items()}
    elements = {}
    relationships = {}
    for document_id, (model, raw, doc_revision, digest) in models.items():
        for module in model.get('modules', []):
            if type(module) is not dict or type(module.get('id')) is not str or type(module.get('elements')) is not list:
                raise ValueError('Original UMF module and element inventory required')
            for element in module['elements']:
                if type(element) is not dict or type(element.get('id')) is not str:
                    raise ValueError('Original UMF element identity required')
                key = (document_id, module['id'], element['id'])
                if key in elements:
                    raise ValueError('Duplicate original UMF element identity')
                elements[key] = element
            for relation in module.get('relationships', []):
                if type(relation) is not dict or type(relation.get('id')) is not str:
                    raise ValueError('Original UMF relationship identity required')
                key = (document_id, module['id'], relation['id'])
                if key in relationships:
                    raise ValueError('Duplicate original UMF relationship identity')
                relationships[key] = relation
    refs = {}
    for entry in definitions:
        if type(entry) is not dict or entry.get('lifecycle') != 'active' or entry.get('resolution') != 'defined':
            raise ValueError('Active defined current catalog entries required')
        ref = entry.get('reference')
        provenance = entry.get('provenance')
        owner = ref.get('owner') if type(ref) is dict else None
        if (type(owner) is not dict or type(owner.get('documentId')) is not str
                or type(owner.get('moduleId')) is not str or owner['documentId'] not in source_by_doc):
            raise ValueError('Current catalog source ownership required')
        model, raw, doc_revision, digest = models[owner['documentId']]
        if (type(provenance) is not dict or provenance.get('kind') != 'accepted_document'
                or provenance.get('acceptedCatalogRevision') != revision
                or provenance.get('documentRevision') != doc_revision
                or provenance.get('acceptedDocumentSha256') != digest):
            raise ValueError('Current catalog provenance differs from exact accepted source')
        kind = ref.get('kind')
        authored = ref.get('authoredIdentity')
        type_id = ref.get('typeId')
        natural = (kind, owner['documentId'], owner['moduleId'], type_id, authored)
        if kind not in ('type', 'property', 'key', 'relationship') or type(natural[-1]) is not str or natural in refs:
            raise ValueError('Distinct supported current catalog definition required')
        if not _sha(ref.get('definitionPin')) or type(entry.get('definition')) is not dict or not _sha(entry['definition'].get('sha256')):
            raise ValueError('Exact current definition pin and source digest required')
        refs[natural] = ref
    types = {}
    qualified = {}
    for (kind, doc, module_id, type_id, authored), ref in refs.items():
        if kind != 'type':
            continue
        owner = (doc, module_id, authored)
        record = elements.get(owner)
        if type(record) is not dict or record.get('kind') != 'record' or type(type_id) is not str or type_id in types or owner in qualified:
            raise ValueError('Current catalog type must bind a distinct original UMF record')
        fields = {}; domains = {}; facets = {}; required = set(); authored_fields = {}
        for member in record.get('members', []):
            if type(member) is not dict:
                raise ValueError('Original UMF record members required')
            field_owner = (doc, member.get('module'), member.get('element'))
            field = elements.get(field_owner)
            if (type(field) is not dict or field.get('kind') != 'field'
                    or field.get('scalarType') not in ('string', 'integer', 'decimal', 'boolean')
                    or field.get('cardinality') != 'one'
                    or field.get('nullability') not in ('required', 'absent-allowed')):
                raise ValueError('Supported original scalar field declarations required')
            property_id = None
            property_ref = refs.get(('property', doc, member['module'], type_id, member['element']))
            if property_ref is None or type(property_ref.get('propertyId')) is not str:
                raise ValueError('Current Truss property ID and definition pin required')
            property_id = property_ref['propertyId']
            if property_id in fields:
                raise ValueError('Distinct current Truss property IDs required')
            fields[property_id] = property_ref['definitionPin']
            domains[property_id] = (field['scalarType'], field['nullability'])
            facets[property_id] = admitted_facets(field)
            authored_fields[(member['module'], member['element'])] = property_id
            if field['nullability'] == 'required':
                required.add(property_id)
        keys = {}
        for key in record.get('keys', []):
            key_id = key.get('id') if type(key) is dict else None
            key_ref = refs.get(('key', doc, module_id, type_id, key_id))
            components = tuple(authored_fields[(part['module'], part['element'])] for part in key['fields'])
            if (key_ref is None or not components or len(set(components)) != len(components)
                    or any(domains[pid][0] != 'string' for pid in components) or key_id in keys):
                raise ValueError('Current Truss key allocation must bind original STRING key fields')
            keys[key_id] = components
        types[type_id] = {'owner': owner, 'pin': ref['definitionPin'], 'fields': fields,
                          'domains': domains, 'facets': facets, 'required': required, 'keys': keys}
        qualified[owner] = type_id
    edges = {}
    for (kind, doc, module_id, type_id, authored), ref in refs.items():
        if kind != 'relationship':
            continue
        owner = (doc, module_id, authored)
        relation = relationships.get(owner)
        relation_id = ref.get('relationshipId')
        if (type(relation) is not dict or type(relation_id) is not str or relation_id in edges
                or relation.get('directed') is not True or relation.get('targetLifecycle') != 'independent'
                or len(relation.get('source', [])) != 1 or len(relation.get('target', [])) != 1):
            raise ValueError('Supported current directed independent binary relationship required')
        endpoints = []
        for role in ('source', 'target'):
            selected = relation[role][0]
            endpoint_type = qualified.get((doc, selected['module'], selected['element']))
            if endpoint_type is None or ('key' in selected and selected['key'] not in types[endpoint_type]['keys']):
                raise ValueError('Current relationship endpoint must bind an accepted record and declared key')
            endpoints.append(endpoint_type)
        edges[relation_id] = {'owner': owner, 'pin': ref['definitionPin'],
                              'endpoints': tuple(endpoints), 'declaration': relation}
    if not types:
        raise ValueError('At least one supported current UMF record required')
    return {'types': types, 'edges': edges, 'models': {doc: (item[0], item[1]) for doc, item in models.items()},
            'report': report_raw, 'report_object': report, 'view': view_raw,
            'truss_version': truss_version}
