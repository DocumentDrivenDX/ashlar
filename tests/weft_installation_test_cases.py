# SPDX-License-Identifier: MIT OR Apache-2.0
"""Shared custody and transport cases for the closed installed Weft profiles."""
from dataclasses import replace
from pathlib import Path
import os
import selectors
import signal
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch


class InstallationCases:
    installation = None
    package = None
    config_type = None
    verified_type = None
    installation_type = None
    error_type = None
    executable = None
    staging_prefix = None
    config_args = None

    def setUp(self):
        i=self.installation; self.temp=tempfile.TemporaryDirectory(); self.root=Path(self.temp.name).resolve()
        args=self.config_args or ('a'*40,'b'*64,'fixture-paths')
        self.config=self.config_type(self.root/'index',args[0],args[1],None,args[2],self.root/'output','aarch64-apple-darwin','27.0.1')
        self.verified=self.verified_type(b'{}',b'{}',b'fixture binary',b'{}',(('backend-manifest.json',b'{}'),)+tuple(('schemas/'+name,b'{}')for name in i.INSTALLED_SCHEMAS))

    def tearDown(self): self.temp.cleanup()

    def fixture_install(self,**kwargs):
        def verify(config,raw,**unused):return self.installation_type(config,raw)
        return patch.multiple(self.installation,inspect_package=lambda _:self.verified,_verify=verify,**kwargs)

    def test_install_none_refuses_before_effects(self):
        with patch.object(self.installation,'inspect_package',side_effect=self.error_type('refuse')):
            with self.assertRaises(self.error_type):self.installation.install(self.config)
        self.assertFalse(self.config.output.exists())

    def test_final_ready_commit_retains_schema_resources(self):
        i=self.installation
        with self.fixture_install():result=i.install(self.config)
        self.assertTrue((self.config.output/'ready.json').is_file());self.assertFalse(result.cleanup_pending)
        self.assertEqual((self.config.output/self.executable).read_bytes(),b'fixture binary')
        self.assertTrue(all((self.config.output/'schemas'/n).exists()for n in i.INSTALLED_SCHEMAS))

    def test_precommit_verification_failure_never_available(self):
        i=self.installation
        with patch.object(i,'inspect_package',return_value=self.verified),patch.object(i,'_verify',side_effect=self.error_type('refuse')):
            with self.assertRaises(self.error_type):i.install(self.config)
        self.assertFalse((self.config.output/'ready.json').exists())

    def test_postcommit_cleanup_is_maintenance_success(self):
        i=self.installation; original=shutil.rmtree
        def cleanup(path):
            if Path(path).name.startswith(self.staging_prefix):raise OSError('maintenance')
            return original(path)
        with self.fixture_install(),patch.object(shutil,'rmtree',side_effect=cleanup):result=i.install(self.config)
        self.assertTrue(result.cleanup_pending);self.assertTrue((self.config.output/'ready.json').exists())

    def test_postcommit_cancellation_propagates_with_ready_retained(self):
        i=self.installation;primary=KeyboardInterrupt()
        with self.fixture_install(),patch.object(shutil,'rmtree',side_effect=primary):
            with self.assertRaises(KeyboardInterrupt)as caught:i.install(self.config)
        self.assertIs(caught.exception,primary);self.assertTrue((self.config.output/'ready.json').is_file())

    def test_cancellation_and_cleanup_preserve_exact_primary(self):
        i=self.installation;primary=KeyboardInterrupt()
        with patch.object(i,'inspect_package',return_value=self.verified),patch.object(i,'_write_owned',side_effect=primary),patch.object(shutil,'rmtree',side_effect=OSError('cleanup')):
            with self.assertRaises(KeyboardInterrupt)as caught:i.install(self.config)
        self.assertIs(caught.exception,primary);self.assertFalse(self.config.output.joinpath('ready.json').exists())

    def test_restart_trust_gate_precedes_ready_read(self):
        i=self.installation
        with patch.object(i,'verify_trusted_index',side_effect=self.error_type('pin')),patch.object(i,'read_snapshot',side_effect=AssertionError('ready read before pin')):
            with self.assertRaises(self.error_type):i.open_installation(self.config)

    def script_installation(self,body):
        self.config.output.mkdir();script=self.config.output/self.executable;script.write_text('#!'+sys.executable+'\n'+body);script.chmod(0o555)
        return self.installation_type(self.config,b'fixture-ready')

    def test_bounded_fake_transport_original_stdout_and_closing_gate(self):
        i=self.installation;raw=b'{"interfaceVersion":"weft-compile/0.4.0","status":"blocked"}\n'
        installed=self.script_installation('import sys\nsys.stdin.buffer.read()\nsys.stdout.buffer.write('+repr(raw)+')\n')
        with patch.object(i,'open_installation',return_value=installed):self.assertEqual(i.compile_request(installed,b'original request'),raw)
        changed=replace(installed,ready_bytes=b'changed')
        with patch.object(i,'open_installation',side_effect=[installed,changed]):
            with self.assertRaises(self.error_type):i.compile_request(installed,b'original request')

    def test_transport_profile_and_request_bounds_refuse(self):
        i=self.installation;installed=self.script_installation('print(\'{"interfaceVersion":"weft-compile/0.2.0","status":"blocked"}\')\n')
        with patch.object(i,'open_installation',return_value=installed):
            with self.assertRaises(self.error_type):i.compile_request(installed,b'original request')
        with patch.object(i,'open_installation',side_effect=AssertionError('must refuse first')):
            with self.assertRaises(self.error_type):i.compile_request(installed,b'x'*(i.PROTOCOL_LIMIT+1))

    def test_successful_leader_cleanup_targets_stdio_closed_descendant(self):
        i=self.installation;pidfile=self.root/'descendant-pid'
        body="import os,time,sys\npid=os.fork()\nif pid==0:\n os.close(0);os.close(1);os.close(2);time.sleep(10);os._exit(0)\nopen("+repr(str(pidfile))+",'w').write(str(pid))\nprint('{\"interfaceVersion\":\"weft-compile/0.4.0\",\"status\":\"blocked\"}')\n"
        installed=self.script_installation(body);original=os.killpg
        with patch.object(i,'open_installation',return_value=installed),patch.object(os,'killpg',wraps=original)as kill:i.compile_request(installed,b'original')
        self.assertEqual(kill.call_count,1);self.assertEqual(kill.call_args.args[1],signal.SIGKILL);self.assertTrue(pidfile.exists())

    def test_early_setup_cancellation_closes_all_real_owned_pipes(self):
        i=self.installation;installed=self.script_installation('import time\ntime.sleep(10)\n');original=subprocess.Popen
        for boundary in ('blocking','register'):
            processes=[];primary=KeyboardInterrupt()
            def spawn(*args,**kwargs):child=original(*args,**kwargs);processes.append(child);return child
            selector=selectors.DefaultSelector()
            failing=patch.object(os,'set_blocking',side_effect=primary)if boundary=='blocking'else patch.object(selector,'register',side_effect=primary)
            with patch.object(i,'open_installation',return_value=installed),patch.object(subprocess,'Popen',side_effect=spawn),patch.object(selectors,'DefaultSelector',return_value=selector),failing:
                with self.assertRaises(KeyboardInterrupt)as caught:i.compile_request(installed,b'original')
            self.assertIs(caught.exception,primary);self.assertEqual(len(processes),1);child=processes[0];self.assertIsNotNone(child.poll())
            self.assertTrue(all(stream.closed for stream in(child.stdin,child.stdout,child.stderr)))

    def test_transport_cancellation_not_masked_by_selector_cleanup(self):
        i=self.installation;installed=self.script_installation('import time\ntime.sleep(10)\n');primary=KeyboardInterrupt();real=selectors.DefaultSelector()
        with patch.object(i,'open_installation',return_value=installed),patch.object(selectors,'DefaultSelector',return_value=real),patch.object(real,'select',side_effect=primary),patch.object(real,'close',side_effect=OSError('close')):
            with self.assertRaises(KeyboardInterrupt)as caught:i.compile_request(installed,b'original')
        self.assertIs(caught.exception,primary);real.close()
