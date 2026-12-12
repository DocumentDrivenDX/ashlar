# Query an immutable graph release in PuppyGraph

Install the toolkit with `pip install '.[puppy]'` from the repository root.
Select the original report produced by `ashlar export-truss-graph` (or another
admitted immutable-export command) and its SHA-256. The report selects the original
release and custody files. No running Truss or Spark process is needed to query them.

Save these operator settings in a private file with mode `0600`, replacing every
placeholder. Release and custody selectors come exclusively from the export report:

```json
{
  "profile": "ashlar-local-immutable-puppy-corpus/0.1",
  "output": "/absolute/private/fresh-puppy-output",
  "docker": "/absolute/path/to/docker",
  "docker_host": "unix:///absolute/path/to/docker.sock",
  "image": "puppygraph/puppygraph@sha256:0e0b1796ddc69744864db8709a5a908efeaaeeb4a3b37abb949e287842f72310",
  "name": "ashlar-immutable-example",
  "username": "YOUR_LOCAL_USERNAME",
  "password": "YOUR_LOCAL_PASSWORD",
  "http_port": 18081,
  "bolt_port": 17687,
  "deadline_seconds": 120
}
```

Pull the pinned PuppyGraph 1.13.0 image once, then select it by that reference
and two free loopback ports. The query command passes `--pull=never` and refuses
any other image reference.

```sh
docker pull puppygraph/puppygraph@sha256:0e0b1796ddc69744864db8709a5a908efeaaeeb4a3b37abb949e287842f72310
```

The command creates one owned container with 2 CPUs and 3 GB memory, mounts the
prepared carrier read-only, and stops/removes that container on exit. Select a
fresh output directory under an existing private parent. Host DuckDB 2.0.0
writes storage version 999, which this image's DuckDB 1.0.0 cannot read. The
command exports that file as Parquet and imports it with the image CLI before
sealing the receipt, so no separate storage rewrite is required. The receipt
then records storage version 64 and this image reference.

```sh
ashlar configure-puppy-immutable-export \
  --export-report /absolute/private/export-report.json \
  --export-report-sha256 ORIGINAL_EXPORT_REPORT_SHA256 \
  --operator-configuration /absolute/private/operator.json \
  --output /absolute/private/puppy.json
ashlar query-puppy-immutable-export --configuration /absolute/private/puppy.json
```

Setup verifies the report digest and actual paired release/custody owner, then
writes a fresh private configuration after closing checks. It starts no engine
and grants no source authority. Keep both settings files private: they contain
the local engine password. The existing fully specified query configuration
remains valid for callers that already retain their selectors.

The command validates the paired files before runtime effects, prepares their
complete canonical carriers, and compares seven Cypher queries with independent
original-node/edge bags. Those queries cover nodes, directed edges, singleton,
a bounded list, degrees, two-hop edge occurrences and path/distinct-target counts.
Separate `MATCH` clauses retain reuse of an edge across the two hop positions.
The source graph must be nonempty and have at most 100 nodes and 100 edges.

`result.json` is written only after query, custody and owned cleanup succeed.
On failure, retain partial output; no successful result is published. Property
JSON stays exact opaque text. This command does not qualify numeric property
filters, live source authority or source ACK operations.

For Gremlin, install `pip install '.[puppy-gremlin]'`. Use the same configuration
with `profile` set to `ashlar-local-immutable-puppy-corpus/0.2`, add
`"language": "Gremlin"` and `"gremlin_port": 18182`, and select a third free
loopback port distinct from the HTTP and Bolt ports. The command remains the same.
The original 0.1 configuration continues to select Cypher.

Gremlin compares the same seven independent source bags, retaining parallel
edge identities and edge reuse. Only the distinct-target count deduplicates.
Both native projections verify complete canonical rows, identities and endpoints
before and after the corpus. Incoming GraphSON frames are retained before strict
decoding; duplicate keys and unsupported scalar families refuse. Count conversion
accepts exact signed 64-bit SDK values without changing graph identity strings.

Readiness alone may retry temporary backend errors within the selected deadline.
Model submission and graph queries are never retried. Incoming GraphSON frames
are retained before strict decoding.
