# SPDX-License-Identifier: MIT OR Apache-2.0
"""Carrier storage rewrite seals the importer's bytes. No Docker daemon."""
from pathlib import Path
import os
import stat
import tempfile
import unittest
from unittest.mock import patch
from ashlar_host.puppy_storage import PUPPYGRAPH_IMAGE, rewrite_duckdb_storage_v64


class Tests(unittest.TestCase):
    def test_export_import_replaces_carrier_before_seal_without_docker(self):
        docker = Path('/usr/bin/docker')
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
