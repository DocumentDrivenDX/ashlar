# SPDX-License-Identifier: MIT OR Apache-2.0
"""Carrier storage rewrite seals the importer's bytes. No Docker daemon."""
from pathlib import Path
import os
import stat
import tempfile
import unittest
from unittest.mock import patch
from ashlar_host.puppy_storage import PUPPYGRAPH_IMAGE, cached_image_id, explicit_image_reference, rewrite_duckdb_storage_v64


class Tests(unittest.TestCase):
    def test_export_import_replaces_carrier_before_seal_without_docker(self):
        docker = Path('/usr/bin/true')
        socket = 'unix:///run/docker.sock'
        with patch('ashlar_host.puppy_storage.capture_process') as capture:
            with self.assertRaisesRegex(ValueError, 'Pinned PuppyGraph'):
                rewrite_duckdb_storage_v64(Path('/tmp/unused.duckdb'), docker=docker, docker_host=socket, image='sha256:' + 'ab' * 32)
            capture.assert_not_called()
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            root.chmod(0o700)
            database = root / 'ashlar_example.duckdb'
            import duckdb
            connection = duckdb.connect(str(database))
            connection.execute('CREATE SCHEMA carrier')
            connection.execute('CREATE TABLE carrier.nodes(graph_id VARCHAR)')
            connection.execute("INSERT INTO carrier.nodes VALUES ('n1')")
            connection.close()
            original = database.read_bytes()
            seen = []

            def run(argv, *, cwd, environment, timeout_seconds, maximum_output_bytes):
                seen.append(argv)
                if argv[1] == 'rm':
                    return b'', b''
                mounts = {}
                for arg in argv:
                    if arg.startswith('type=bind,'):
                        parts = dict(item.split('=', 1) for item in arg.split(',') if '=' in item)
                        mounts[parts['dst']] = Path(parts['src'])
                export = next(path for dest, path in mounts.items() if dest != '/out')
                self.assertTrue((export / 'schema.sql').is_file())
                self.assertIn("COPY carrier.nodes FROM", (export / 'load.sql').read_text())
                target = next(arg for arg in argv if arg.startswith('/out/'))
                self.assertEqual(target, '/out/ashlar_example.duckdb')
                self.assertNotIn('carrier.duckdb', argv)
                self.assertEqual(argv[argv.index(PUPPYGRAPH_IMAGE) + 1], target)
                for flag in ('--pull=never', '--cpus=2', '--memory=3g', '--network', '--entrypoint', '/home/ubuntu/duckdb'):
                    self.assertIn(flag, argv)
                self.assertEqual(argv[argv.index('--network') + 1], 'none')
                self.assertEqual(argv[argv.index('--user') + 1], str(os.getuid()) + ':' + str(os.getgid()))
                self.assertTrue(argv[argv.index('--name') + 1].startswith('ashlar-local-v64-'))
                (mounts['/out'] / 'ashlar_example.duckdb').write_bytes(b'storage-v64-stand-in')
                return b'', b''

            with patch('ashlar_host.puppy_storage.capture_process', side_effect=run):
                rewrite_duckdb_storage_v64(database, docker=docker, docker_host=socket, image=PUPPYGRAPH_IMAGE)
            self.assertEqual(database.read_bytes(), b'storage-v64-stand-in')
            self.assertNotEqual(database.read_bytes(), original)
            self.assertEqual([argv[1] for argv in seen], ['run', 'rm'])
            self.assertFalse(any(path.name.startswith('.v64-') for path in root.iterdir()))
            self.assertFalse(stat.S_ISLNK(database.lstat().st_mode))

    def test_repository_digest_resolves_on_either_image_store(self):
        manifest = 'sha256:0e0b1796ddc69744864db8709a5a908efeaaeeb4a3b37abb949e287842f72310'
        config_id = 'sha256:' + 'c' * 64
        self.assertTrue(explicit_image_reference(PUPPYGRAPH_IMAGE))
        self.assertTrue(explicit_image_reference(manifest))
        self.assertFalse(explicit_image_reference('puppygraph/puppygraph:1.13.0'))
        self.assertEqual(cached_image_id([{'Id': manifest, 'RepoDigests': [PUPPYGRAPH_IMAGE]}], PUPPYGRAPH_IMAGE), manifest)
        self.assertEqual(cached_image_id([{'Id': config_id, 'RepoDigests': [PUPPYGRAPH_IMAGE]}], PUPPYGRAPH_IMAGE), config_id)
        self.assertEqual(cached_image_id([{'Id': manifest}], manifest), manifest)
        with self.assertRaises(PermissionError):
            cached_image_id([{'Id': config_id, 'RepoDigests': [PUPPYGRAPH_IMAGE]}], manifest)
        with self.assertRaises(PermissionError):
            cached_image_id([{'Id': config_id, 'RepoDigests': ['puppygraph/puppygraph:1.13.0']}], 'puppygraph/puppygraph:1.13.0')
