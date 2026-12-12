# SPDX-License-Identifier: MIT OR Apache-2.0
import unittest
from ashlar import weft_paths_installation as installation
from ashlar.weft_paths_installation import PathsInstallation
from ashlar.weft_paths_package import PathsInstallationConfig,VerifiedPathsPackage,PathsInstallationError
from weft_installation_test_cases import InstallationCases

class PathsInstallationTests(InstallationCases,unittest.TestCase):
    installation=installation
    package=__import__('ashlar.weft_paths_package',fromlist=['*'])
    config_type=PathsInstallationConfig
    verified_type=VerifiedPathsPackage
    installation_type=PathsInstallation
    error_type=PathsInstallationError
    executable='weft-paths'
    staging_prefix='.ashlar-paths-'
