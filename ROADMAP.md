# Roadmap

Open work, not commitments. Support claims in the README match what CI tests.

## Next release (0.1.1)

- Publish `umf-ashlar` to PyPI with trusted publishing (`release.yml`).
- Move dependencies from exact GitHub-asset pins to ranges on released PyPI packages
  (`umf-core`, `umf-access`, `umf-weft`, `umf-truss`), require Python 3.11 or later, and
  add a stack-smoke job that installs those releases. Blocked on the upstream releases.
- Delete the adapters for UMF SDK 0.5.8, 0.10.0 and 0.10.1 with local installation profiles
  0.2 to 0.4, and the adapter for Weft 0.4.53.

## Later

- Make the release cohort's profile the one `run-configured-local` creates, then retire
  profile 0.1.
- Rename or merge the `weft_056`, `truss052` and `truss053` modules when the default extras
  move to the next cohort.
- Databricks / Unity Catalog: a periodic live check needs a dedicated workspace and secret;
  until then the managed path stays experimental and is only unit-tested with mocks.
- Fabric Graph GQL: run the shared graph corpus against a real tenant; currently only
  generated mappings and fakes are tested.
- Broader Weft query support beyond the documented subsets in the query gallery.
- Scale path: one measured full materialization of the 1B-node / 5B-edge workload. Not attempted.
