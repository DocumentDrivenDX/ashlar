# SPDX-License-Identifier: MIT OR Apache-2.0
"""Rewrite one host DuckDB 2 file so the pinned PuppyGraph image can read it.

DuckDB 2.0.0 writes storage version 999. Developer images 1.13.0 and 1.23.1
both bundle DuckDB 1.0.0, which reads only version 64. Setting
storage_compatibility_version does not change an existing header. Export from
the host, then import with that image's DuckDB CLI into the original filename.
The filename stem is the catalog name, so the file must not be named
carrier.duckdb. Other DuckDB writers stay on the host 2.0.0 file.
"""
from pathlib import Path
import os
import re
import secrets
import shutil
import stat
from .process_capture import capture_process

# PuppyGraph 1.23.1 failed the archaeology evidence-links Cypher witness.
# Both Developer images bundle DuckDB 1.0.0, so this rewrite is the same.
# Repository plus manifest digest. A bare manifest digest is the image ID only
# when the containerd image store is enabled. A classic store uses the config
# digest as the ID. Either store resolves this reference through RepoDigests.
PUPPYGRAPH_IMAGE_VERSION = '1.13.0'
PUPPYGRAPH_IMAGE = 'puppygraph/puppygraph@sha256:0e0b1796ddc69744864db8709a5a908efeaaeeb4a3b37abb949e287842f72310'


def explicit_image_reference(value):
    """Bare image ID, or the one pinned repository@digest. Tags are refused."""
    if type(value) is not str:
        return False
    if value == PUPPYGRAPH_IMAGE:
        return True
    return re.fullmatch('sha256:[0-9a-f]{64}', value) is not None


def cached_image_id(inspected, requested):
    """Return the image ID for a bare ID or the pinned repository@digest.

    The caller compares the running container's Image field to this ID.
    """
    if type(inspected) is not list or len(inspected) != 1 or type(inspected[0]) is not dict:
        raise PermissionError('Existing exact cached image required')
    row = inspected[0]
    image_id = row.get('Id')
    if type(image_id) is not str or re.fullmatch('sha256:[0-9a-f]{64}', image_id) is None:
        raise PermissionError('Existing exact cached image required')
    if requested == image_id:
        return image_id
    digests = row.get('RepoDigests')
    if requested == PUPPYGRAPH_IMAGE and type(digests) is list and requested in digests:
        return image_id
    raise PermissionError('Existing exact cached image required')


def _quote(value):
    if type(value) is not str or not value or any(c in value for c in ("'", '\x00', '\n', ',')):
        raise ValueError('Explicit storage path required')
    return "'" + value + "'"


def rewrite_duckdb_storage_v64(database, *, docker, docker_host, image):
    """Replace database bytes with a storage-version-64 file. Caller seals the hash."""
    if type(image) is not str or image != PUPPYGRAPH_IMAGE:
        raise ValueError('Pinned PuppyGraph ' + PUPPYGRAPH_IMAGE_VERSION + ' image digest required')
    if type(docker) is not type(Path('/')) or not docker.is_absolute() or not docker.is_file():
        raise ValueError('Explicit existing Docker CLI executable required')
    if type(docker_host) is not str or not docker_host.startswith('unix://'):
        raise ValueError('Explicit local Docker socket required')
    if type(database) is not type(Path('/')) or not database.is_absolute() or database.resolve() != database:
        raise ValueError('Canonical carrier file required')
    info = database.lstat()
    parent = database.parent
    parent_info = parent.lstat()
    stem = database.stem
    if (stat.S_ISLNK(info.st_mode) or not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid()
            or not 0 < info.st_size <= 32 * 1024 * 1024 or database.suffix != '.duckdb'
            or stem == 'carrier' or not stem.replace('_', '').isalnum()):
        raise ValueError('Bounded owned local carrier required')
    if (parent.resolve() != parent or stat.S_ISLNK(parent_info.st_mode) or not stat.S_ISDIR(parent_info.st_mode)
            or parent_info.st_uid != os.getuid() or stat.S_IMODE(parent_info.st_mode) != 0o700):
        raise ValueError('Owned private carrier directory required')
    token = secrets.token_hex(4)
    work = parent / ('.v64-' + token)
    if work.exists():
        raise ValueError('Fresh storage work directory required')
    work.mkdir(mode=0o700)
    container = 'ashlar-local-v64-' + token
    try:
        export = work / 'export'
        imported = work / 'imported'
        export.mkdir(mode=0o700)
        imported.mkdir(mode=0o700)
        import duckdb
        connection = duckdb.connect(str(database))
        try:
            connection.execute('SET threads=1')
            connection.execute("SET memory_limit='64MB'")
            connection.execute('EXPORT DATABASE ' + _quote(str(export)) + ' (FORMAT PARQUET)')
        finally:
            connection.close()
        environment = {'PATH': '/usr/bin:/bin', 'DOCKER_HOST': docker_host}
        run = [str(docker), 'run', '--rm', '--pull=never', '--name', container, '--cpus=2', '--memory=3g',
               '--network', 'none', '--user', str(os.getuid()) + ':' + str(os.getgid()),
               '--entrypoint', '/home/ubuntu/duckdb',
               '--mount', 'type=bind,src=' + str(export) + ',dst=' + str(export) + ',readonly',
               '--mount', 'type=bind,src=' + str(imported) + ',dst=/out',
               image, '/out/' + database.name, '-c', 'IMPORT DATABASE ' + _quote(str(export)) + ';']
        primary = None
        try:
            capture_process(run, cwd=parent, environment=environment, timeout_seconds=60, maximum_output_bytes=65536)
        except BaseException as error:
            primary = error
        cleanup = None
        try:
            capture_process([str(docker), 'rm', '-f', container], cwd=parent, environment=environment,
                            timeout_seconds=30, maximum_output_bytes=65536)
        except BaseException as error:
            cleanup = error
        if primary is not None:
            raise primary
        if cleanup is not None:
            raise cleanup
        produced = imported / database.name
        produced_info = produced.lstat()
        if (stat.S_ISLNK(produced_info.st_mode) or not stat.S_ISREG(produced_info.st_mode)
                or produced_info.st_uid != os.getuid() or not 0 < produced_info.st_size <= 32 * 1024 * 1024):
            raise ValueError('Imported storage-version carrier required')
        os.replace(produced, database)
        return PUPPYGRAPH_IMAGE
    finally:
        shutil.rmtree(work)
