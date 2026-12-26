# SPDX-License-Identifier: MIT OR Apache-2.0
"""Inert exact journal pinning for the native local `.4` installation profile."""
import copy
import json
from contextlib import contextmanager
from pathlib import Path
import re
import sqlite3
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from ashlar_host.delta_custody import (
    DeltaTarget, LocalDeltaError, LocalDeltaTransport, encoded,
    local_journal_definitions,
)


class Tests(unittest.TestCase):
    def test_existing_journal_binds_exact_profile_and_refuses_mismatch(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            root.chmod(0o700)
            targets = []
            for role in ("edge_current", "object_current", "tombstone", "whole_source_history",
                         "publication_attempt_phase", "publication_manifest"):
                path = root / role
                path.mkdir()
                targets.append(DeltaTarget("local.configured." + role, path, "uuid-" + role))
            profile = {
                "profile": "ashlar-local-current-installation-profile/0.1",
                "physical_profile": "ashlar-delta/0.4-xxhash64",
                "lookup_hash_profile": "spark-xxhash64-typed-key/0.1",
                "roles": {target.table: target.uuid for target in targets},
            }
            registry = {
                "installation": "gate3-local",
                "targets": [{"table": target.table, "path": str(target.path), "uuid": target.uuid}
                            for target in sorted(targets, key=lambda item: item.table)],
                "installation_profile": profile,
            }
            journal = root / "operations.sqlite"
            connection = sqlite3.connect(journal)
            try:
                for statement in local_journal_definitions().values():
                    connection.execute(statement)
                connection.execute("INSERT INTO local_installation VALUES(1, ?)", (encoded(registry),))
                connection.commit()
            finally:
                connection.close()
            journal.chmod(0o600)

            LocalDeltaTransport.require_existing_journal(
                journal, "gate3-local", tuple(targets), installation_profile=profile)
            changed = json.loads(encoded(profile))
            changed["lookup_hash_profile"] = "sha256-json-v1"
            with self.assertRaises(LocalDeltaError):
                LocalDeltaTransport.require_existing_journal(
                    journal, "gate3-local", tuple(targets), installation_profile=changed)

    def test_profile_05_open_refuses_mismapped_or_duplicate_role_tables_before_write(self):
        try:
            import umf  # noqa: F401
        except ImportError:
            self.skipTest("pinned UMF Core 0.10.24 optional runtime is not installed")
        from ashlar_host.local_current_carrier_profile import (
            create_local_current_xxhash64_sdk0102_tables,
        )

        class Conf:
            def __init__(self):
                self.values = {
                    "spark.sql.session.timeZone": "UTC",
                    "spark.sql.ansi.enabled": "true",
                }

            def get(self, key, default=None):
                return self.values.get(key, default)

            def set(self, key, value):
                self.values[key] = value

            def unset(self, key):
                self.values.pop(key, None)

        class Row(dict):
            def asDict(self):
                return dict(self)

        class Policy:
            def __init__(self):
                self.writer_calls = 0
                self.admit_calls = 0

            @contextmanager
            def writer(self, operation, context):
                self.writer_calls += 1
                yield

            def admit(self, intent, context):
                self.admit_calls += 1

        class FakeSpark:
            def __init__(self, uuids_by_path):
                self.conf = Conf()
                self.uuids = dict(uuids_by_path)
                self.properties = {path: {} for path in uuids_by_path}
                self.history = {
                    path: [{"version": 0, "operation": "CREATE TABLE", "userMetadata": None}]
                    for path in uuids_by_path
                }
                self.statements = []
                self.writes = 0
                self.read = SimpleNamespace(
                    format=lambda _fmt: SimpleNamespace(
                        option=lambda *_args: SimpleNamespace(
                            load=lambda _path: SimpleNamespace(count=lambda: 0)
                        )
                    )
                )

            def sql(self, statement, args=None):
                self.statements.append(statement)
                path = statement.split("delta.`", 1)[1].split("`", 1)[0]
                if statement.startswith("DESCRIBE DETAIL"):
                    return SimpleNamespace(
                        first=lambda: Row(
                            id=self.uuids[path], properties=self.properties[path]
                        )
                    )
                if statement.startswith("DESCRIBE HISTORY"):
                    rows = [Row(item) for item in self.history[path]]
                    return SimpleNamespace(limit=lambda _n: SimpleNamespace(collect=lambda: rows))
                if statement.startswith("ALTER TABLE"):
                    self.writes += 1
                    self.properties[path].update(
                        re.findall(r"'([^']+)'='([^']+)'", statement)
                    )
                    self.history[path].insert(
                        0,
                        {
                            "version": self.history[path][0]["version"] + 1,
                            "operation": "SET TBLPROPERTIES",
                            "userMetadata": self.conf.get(
                                "spark.databricks.delta.commitInfo.userMetadata"
                            ),
                        },
                    )
                    return SimpleNamespace(collect=lambda: [])
                return SimpleNamespace(collect=lambda: [])

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            root.chmod(0o700)
            output = root / "sdk0102"
            output.mkdir(mode=0o700)
            roles = (
                "object_current", "edge_current", "tombstone",
                "whole_source_history", "attempts", "manifest",
            )
            tables = {role: "local.trussgraph." + role for role in roles}
            fixture_spark = FakeSpark({})

            def inert_observation(_spark, carrier_role, table, path, fields, layout, field_metadata=None):
                path.mkdir(mode=0o700)
                return DeltaTarget(table, path, "uuid-" + carrier_role), {
                    "carrier_role": carrier_role,
                    "table": table,
                    "path": str(path),
                    "uuid": "uuid-" + carrier_role,
                    "fields": [list(field) for field in fields],
                    "field_metadata": [dict(item) for item in field_metadata],
                    "protocol": {},
                    "clustering_columns": layout.get("clusterBy", []),
                    "partition_columns": layout.get("partitionBy", []),
                    "layout_properties": layout.get("properties", {}),
                }

            with patch(
                "ashlar_host.local_current_carrier_profile._observed_role",
                side_effect=inert_observation,
            ):
                targets, profile, _columns = create_local_current_xxhash64_sdk0102_tables(
                    fixture_spark, output, tables
                )
            uuids_by_path = {str(target.path): target.uuid for target in targets}

            unregistered = copy.deepcopy(profile)
            unregistered["roles"]["attempts"]["table"] = "local.trussgraph.other_table"

            swapped = copy.deepcopy(profile)
            for field in ("table", "path", "uuid"):
                swapped["roles"]["attempts"][field], swapped["roles"]["manifest"][field] = (
                    swapped["roles"]["manifest"][field],
                    swapped["roles"]["attempts"][field],
                )

            duplicated = copy.deepcopy(profile)
            for field in ("table", "path", "uuid"):
                duplicated["roles"]["manifest"][field] = duplicated["roles"]["attempts"][field]

            for label, bad_profile in (
                ("role_points_to_unregistered_table", unregistered),
                ("roles_swapped_between_tables", swapped),
                ("two_roles_point_to_same_table", duplicated),
            ):
                with self.subTest(case=label):
                    journal = root / (label + ".sqlite")
                    spark = FakeSpark(uuids_by_path)
                    policy = Policy()
                    with self.assertRaises(LocalDeltaError):
                        LocalDeltaTransport.initialize(
                            spark, journal, "profile05-local", tuple(targets), policy,
                            context="host", installation_profile=bad_profile,
                        )
                    self.assertFalse(journal.exists())
                    self.assertEqual(spark.writes, 0)
                    self.assertEqual(spark.statements, [])
                    self.assertEqual(policy.writer_calls, 0)
                    self.assertEqual(policy.admit_calls, 0)
                    for target in targets:
                        self.assertFalse(
                            (target.path / ".ashlar-local-installation-reservation.json").exists()
                        )

            valid_journal = root / "valid.sqlite"
            valid_spark = FakeSpark(uuids_by_path)
            valid_policy = Policy()
            transport = LocalDeltaTransport.initialize(
                valid_spark, valid_journal, "profile05-local", tuple(targets), valid_policy,
                context="host", installation_profile=profile,
            )
            transport.close()
            self.assertTrue(valid_journal.exists())
            journal_bytes = valid_journal.read_bytes()
            writes_before_reopen = valid_spark.writes
            with self.assertRaises(LocalDeltaError):
                LocalDeltaTransport(
                    valid_spark, valid_journal, "profile05-local", tuple(targets),
                    valid_policy, installation_profile=duplicated,
                )
            self.assertEqual(valid_spark.writes, writes_before_reopen)
            self.assertEqual(valid_journal.read_bytes(), journal_bytes)


if __name__ == "__main__":
    unittest.main()
