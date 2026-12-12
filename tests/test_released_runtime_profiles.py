# SPDX-License-Identifier: MIT OR Apache-2.0
"""Opt-in compatibility checks for isolated released-wheel environments."""

from contextlib import contextmanager
from hashlib import sha256
from importlib.metadata import distribution
import json
import os
from pathlib import Path
import shutil
from unittest.mock import patch

import pytest

from ashlar.native import SQLResult
from ashlar.pins import PinVector
from ashlar.publication import Snapshot
from ashlar.weft_query import read_weft


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()


@pytest.mark.skipif("ASHLAR_WEFT_PROFILE_WHEEL" not in os.environ, reason="select the released Weft wheel and schema directory")
def test_released_compiler_bytes_and_sql_survive_pinned_read(tmp_path):
    from ashlar.weft_056_distribution import (
        SCHEMA_SHA256, Weft056Distribution, Weft056Paths, Weft056Refused,
        Weft059Distribution, Weft059Paths,
    )
    from ashlar_host.managed_current_core import bind_current_core
    from ashlar_host.managed_current_weft_binding import managed_current_sdk_pages_request
    from test_managed_current_core import _current_admission
    from test_managed_current_weft_binding import _inputs, _xxhash_config
    from test_singleton import Pins
    from test_weft_query import Policy

    dist = distribution("umf-weft")
    compiler_type, paths_type = {
        "0.4.56": (Weft056Distribution, Weft056Paths),
        "0.4.59": (Weft059Distribution, Weft059Paths),
    }[dist.version]
    wheel = Path(os.environ["ASHLAR_WEFT_PROFILE_WHEEL"]).resolve(strict=True)
    root = Path(dist.locate_file(".")).resolve()
    files = []
    for directory in (root / "weft", root / f"umf_weft-{dist.version}.dist-info"):
        for path in sorted(directory.rglob("*")):
            if path.is_file():
                raw = path.read_bytes()
                files.append({"path": path.relative_to(root).as_posix(),
                              "bytes": len(raw), "sha256": sha256(raw).hexdigest()})
    schemas = Path(os.environ["ASHLAR_WEFT_PROFILE_SCHEMAS"]).resolve(strict=True)
    index = canonical({
        "profile": compiler_type.profile, "sourceCommit": compiler_type.source_commit,
        "version": dist.version, "root": str(root), "module": str(root / "weft/__init__.py"),
        "wheel": {"path": str(wheel), "readPath": str(wheel), "sha256": sha256(wheel.read_bytes()).hexdigest()},
        "files": files, "schemas": {
            name: {"path": str(schemas / name), "sha256": digest}
            for name, digest in SCHEMA_SHA256.items()
        },
    })
    path = tmp_path / "index.json"
    path.write_bytes(index)
    paths = paths_type(path, sha256(index).hexdigest())
    if dist.version == "0.4.56" and (root / "weft/weft.abi3.so").stat().st_size > 32 * 1024 * 1024:
        with pytest.raises(Weft056Refused):
            compiler_type(paths)
        return
    compiler = compiler_type(paths)

    bundle = bind_current_core(_current_admission(), _xxhash_config())
    inputs = _inputs(bundle)
    request = managed_current_sdk_pages_request(
        bundle, inputs, "SELECT p.person_key,p.person_name FROM Person p", {})
    packet = {"version": "weft.engine-page/0.1", "compiler": "ashlar-spark4-pages",
              "request": request, "pageSize": 2}
    original = compiler.compile_engine_page_json(
        json.dumps(packet, ensure_ascii=False, separators=(",", ":")))
    # Freeze the retained compiler's complete first-page artifact and SQL.
    assert sha256(original.encode()).hexdigest() == "11f3898f5da47bd27407c69ed5ca55500658240ff8ba528167c64f0673e5342c"
    program = json.loads(compiler.check_engine_page_json(original, canonical(request).decode(), "null"))
    assert program["status"] == "compiled"
    artifact = program["artifact"]
    assert artifact == json.loads(original)["artifact"]
    assert sha256(artifact["sql"].encode()).hexdigest() == "63bbb6836f08c7f88e76008722059dc8ad3aa3ab0501bcc33f6a452dd5c17913"
    manifest = dict(inputs["manifest"], source_progress_json="{}", validation_report_json="{}")
    targets = {".".join(item["name"]): (item["uuid"], item["version"]) for item in inputs["dataRoles"].values()}
    vector = PinVector("test", "manifest", manifest["publication_id"], sha256(canonical(manifest)).hexdigest(), targets)
    pins = Pins()
    observed = []

    class Backend:
        def authorize(self, *_):
            assert pins.active

        def descriptors(self, _):
            assert pins.active
            return [manifest]

        def validate_descriptor(self, *_):
            assert pins.active

        def inspect_snapshot(self, table, version):
            assert pins.active and version == targets[table][1]
            return Snapshot(table, targets[table][0], version)

    class PagePolicy(Policy):
        def admit_record_integrity(self, *_):
            assert pins.active

        def admit_page_integrity(self, *_):
            assert pins.active

        def page_context(self, *_):
            assert pins.active
            return b"original immutable page context"

    class Executor:
        def query(self, sql, parameters):
            assert pins.active
            observed.append(sql)
            if sql == artifact["sql"]:
                columns = tuple((column["outputName"], "STRING") for column in artifact["columns"])
                return SQLResult([], columns)
            return SQLResult([{"violations": "0"}], (("violations", "STRING"),))

    pins.hold_page = pins.hold
    read_weft(Executor(), Backend(), pins, vector, PagePolicy(pins), request=request,
              artifact=artifact, context=object(), supported_profiles=[manifest["profile_version"]],
              supported_revisions={key: [value] for key, value in json.loads(manifest["schema_revisions_json"]).items()})
    assert observed[-1] == artifact["sql"]
    assert not pins.active


@pytest.mark.skipif(os.environ.get("ASHLAR_TRUSS_PROFILE_LOCAL") != "1", reason="select a fresh local Truss PostgreSQL fixture")
def test_released_truss_exact_native_replay_and_ack_order(tmp_path):
    import psycopg
    from truss import LocalPostgres
    from ashlar_host.publication_planning import truss_request_for
    from ashlar_host.truss_catalog_reader import read_current_catalog_evidence
    from ashlar_host.truss_feed_sessions import TrussFeedSessions
    from ashlar_host.truss_graph_admission import TrussGraphAdmission
    from ashlar_host.truss_local_setup import run_setup_truss_local_command
    from ashlar_host.truss_note_publication import read_page, register_note_consumer

    document = Path(__file__).resolve().parents[1] / "examples/end-to-end/typed-graph-model.umf.json"
    origin = tmp_path / "origin.json"
    origin.write_bytes(canonical({"operator": "local-profile-test"}))
    config = tmp_path / "config.json"
    data = tmp_path / "db"
    config.write_bytes(canonical({
        "data_directory": str(data), "bun": str(Path(shutil.which("bun")).resolve(strict=True)),
        "document_path": str(document), "document_id": json.loads(document.read_bytes())["id"],
        "document_revision": "1", "origin_path": str(origin), "request_key": "local-profile-test",
    }))
    setup = run_setup_truss_local_command(config, tmp_path / "setup.json")
    assert setup["caller_commits_confirmed"] is True

    with LocalPostgres(data) as local:
        parameters = psycopg.conninfo.conninfo_to_dict(local.info.connection_uri)
        ordinary_parameters = dict(parameters, user=setup["roles"]["consumer"])

        def ordinary():
            return psycopg.connect(**ordinary_parameters)

        consumer = "ashlar_profile_consumer"
        register_note_consumer(lambda: psycopg.connect(**parameters), consumer, setup["roles"]["reader"])
        original = read_page(ordinary, consumer)
        replay = read_page(ordinary, consumer)
        assert original.outcome == "transaction"
        assert (replay.content, replay.sha256, replay.prior, replay.next) == (
            original.content, original.sha256, original.prior, original.next)

        events = []
        source_connections = []
        context = object()

        def connect(selected_context):
            assert selected_context is context
            connection = ordinary()
            source_connections.append(connection)
            return connection

        owner = TrussFeedSessions(original, "profile-feed", connect, context)
        batch = owner.batch()
        evidence = read_current_catalog_evidence(ordinary, batch)
        admission = TrussGraphAdmission(batch, evidence)
        assert admission.current_truss_version == distribution("umf-truss").version
        assert admission.metadata()["source_transaction_sha256"] == original.sha256
        request = truss_request_for("profile-stream", batch, "origin", {})
        owner.admit(request, context=context)

        class Pins:
            @contextmanager
            def hold(self, _vector, *, context):
                events.append("pins-open")
                try:
                    yield
                finally:
                    events.append("pins-close")

        def resolve(*_):
            assert read_page(ordinary, consumer).prior == original.prior
            events.append("destination-resolve")

        commit = psycopg.Connection.commit

        def record_commit(connection):
            commit(connection)
            if any(connection is owned for owned in source_connections):
                events.append("truss-commit")

        with patch.object(TrussFeedSessions, "_resolve", side_effect=resolve),                 patch.object(psycopg.Connection, "commit", record_commit):
            ack = owner.acknowledge(
                canonical(request), b'{"publication_id":"p"}', object(), context=context,
                pins=Pins(), publication_backend=object(), supported_profiles=[], supported_revisions={})
        assert ack["outcome"] == "advanced" and ack["caller_commit_confirmed"] is True
        assert ack["page_sha256"] == original.sha256
        assert events == ["pins-open", "destination-resolve", "destination-resolve", "truss-commit", "pins-close"]
        assert read_page(ordinary, consumer).prior == original.next
        owner.admit(request, context=context)
