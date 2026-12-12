# SPDX-License-Identifier: MIT OR Apache-2.0
"""Shared verifier checks across the three installed compiler profiles."""
import hashlib
from pathlib import Path
from types import SimpleNamespace
import tempfile
import unittest
from unittest.mock import patch
from ashlar import weft_paths_installation as paths
from ashlar import weft_paths_keys_installation as keys
from ashlar import weft_count_star_installation as count_star


class InstalledProfileVerificationTests(unittest.TestCase):
    PROFILES=((paths,'paths','ashlar-weft-paths-ready/0.1','ashlar-weft-paths-provenance/0.1','weft-paths'),
        (keys,'paths-keys','ashlar-weft-paths-keys-ready/0.1','ashlar-weft-paths-keys-provenance/0.1','weft-paths-keys'),
        (count_star,'count-star','ashlar-weft-count-star-ready/0.1','ashlar-weft-count-star-provenance/0.1','weft-paths-keys'))

    def _verify(self,module,ready_format,provenance_format,executable,wrong_format=False):
        self.counter=getattr(self,'counter',0)+1;root=Path(self.temp.name);output=root/('output-%s'%self.counter);output.mkdir()
        config=SimpleNamespace(output=output,index_path=root/'index',index_revision='revision',index_sha256='a'*64,
            realization_id='fixture',observed_target='target',observed_os='os')
        binary=b'binary';(output/executable).write_bytes(binary);(output/executable).chmod(0o555)
        provenance_raw=b'provenance';manifest_raw=b'manifest';custody_raw=b'custody';index_raw=b'index'
        sha=lambda raw:hashlib.sha256(raw).hexdigest()
        exe={'path':executable,'sha256':sha(binary),'bytes':len(binary)}
        manifest_desc={'path':'manifest.json','sha256':sha(manifest_raw),'bytes':len(manifest_raw)}
        custody_desc={'path':'custody.json','sha256':sha(custody_raw),'bytes':len(custody_raw)}
        resource_names=module._resource_paths();resource_docs=[];artifact_map={}
        for name in resource_names:
            original='original-manifest' if name=='backend-manifest.json' else module.SCHEMA_BASE+name[len('schemas/'):]
            raw=('resource:'+name).encode();desc={'path':name,'sha256':sha(raw),'bytes':len(raw)}
            resource_docs.append((name,original,raw,desc));artifact_map[original]={**desc,'path':original}
        expected=[item[3] for item in resource_docs]
        ready={'format':'wrong' if wrong_format else ready_format,'indexRevision':'revision','indexSha256':'a'*64,
            'realizationId':'fixture','target':'target','observedOS':'os','executable':exe,
            'provenance':{'path':'provenance.json','sha256':sha(provenance_raw),'bytes':len(provenance_raw)},'resources':expected}
        provenance={'format':provenance_format,'indexRevision':'revision','indexSha256':'a'*64,'realizationId':'fixture',
            'manifestHex':manifest_raw.hex(),'custodyHex':custody_raw.hex(),'resources':expected,'qualification':'fixture'}
        manifest={'realizationId':'fixture','build':{'platform':{'observedOS':'os'}},'executable':exe,
            'backendManifests':[{'path':'original-manifest'}]}
        custody={'artifacts':list(artifact_map.values())}
        documents={b'ready':ready,provenance_raw:provenance,manifest_raw:manifest,custody_raw:custody}
        values={str(output/executable):binary,str(output/'provenance.json'):provenance_raw,str(config.index_path):index_raw}
        for name,original,raw,desc in resource_docs:
            path=output/desc['path'];path.parent.mkdir(parents=True,exist_ok=True);path.write_bytes(raw)
            if module is count_star:path.chmod(0o444)
            values[str(path)]=raw
        (output/'ready.json').write_bytes(b'ready')
        if module is count_star:
            (output/'provenance.json').write_bytes(provenance_raw);(output/'provenance.json').chmod(0o444)
            (output/'ready.json').write_bytes(b'ready');(output/'ready.json').chmod(0o444)
        def read(path,*args):return values[str(path)]
        def decode(raw):return documents[raw]
        entry={'executable':exe,'manifest':manifest_desc,'assemblyCustody':custody_desc}
        with patch.object(module,'read_snapshot',side_effect=read),patch.object(module,'decode_document',side_effect=decode),\
             patch.object(module,'verify_trusted_index',return_value=(index_raw,entry)),patch.object(module,'verify_exact_tree'),\
             patch.object(module,'validate_manifest'):
            return module._verify(config,b'ready',ready_present=True)

    def test_each_profile_accepts_own_ready_format_and_refuses_substitution(self):
        with tempfile.TemporaryDirectory() as temp:
            self.temp=SimpleNamespace(name=temp)
            for module,profile,ready_format,provenance_format,executable in self.PROFILES:
                with self.subTest(profile=profile):
                    self.assertEqual(self._verify(module,ready_format,provenance_format,executable).ready_bytes,b'ready')
                    with self.assertRaises(ValueError):self._verify(module,ready_format,provenance_format,executable,wrong_format=True)
