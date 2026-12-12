# SPDX-License-Identifier: MIT OR Apache-2.0
import unittest
from ashlar import weft_count_star_installation as installation
from ashlar.weft_count_star_installation import CountStarInstallation
from ashlar.weft_count_star_package import (CountStarInstallationConfig,VerifiedCountStarPackage,
    CountStarInstallationError,INDEX_REVISION,INDEX_SHA256,REALIZATION_ID)
from weft_installation_test_cases import InstallationCases

class CountStarInstallationTests(InstallationCases,unittest.TestCase):
    installation=installation
    config_type=CountStarInstallationConfig
    verified_type=VerifiedCountStarPackage
    installation_type=CountStarInstallation
    error_type=CountStarInstallationError
    executable='weft-paths-keys'
    staging_prefix='.ashlar-count-star-'
    config_args=(INDEX_REVISION,INDEX_SHA256,REALIZATION_ID)
