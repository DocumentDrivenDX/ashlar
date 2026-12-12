# SPDX-License-Identifier: MIT OR Apache-2.0
import unittest
from ashlar import weft_paths_keys_installation as installation
from ashlar.weft_paths_keys_installation import PathsKeysInstallation
from ashlar.weft_paths_keys_package import PathsKeysInstallationConfig,VerifiedPathsKeysPackage,PathsKeysInstallationError
from weft_installation_test_cases import InstallationCases

class PathsKeysInstallationTests(InstallationCases,unittest.TestCase):
    installation=installation
    package=__import__('ashlar.weft_paths_keys_package',fromlist=['*'])
    config_type=PathsKeysInstallationConfig
    verified_type=VerifiedPathsKeysPackage
    installation_type=PathsKeysInstallation
    error_type=PathsKeysInstallationError
    executable='weft-paths-keys'
    staging_prefix='.ashlar-paths-keys-'
