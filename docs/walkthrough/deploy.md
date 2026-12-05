# Deploy the Databricks bundle: a walkthrough

This page shows how the Bronze and Silver notebooks become one Databricks job
that is deployed from a reviewed file, and how a version tag deploys it from
GitHub Actions. The earlier pages ([first ingest](first_ingest.md),
[Bronze on Delta](bronze_delta.md), [Silver with MERGE](silver_merge.md)) run
locally; this one needs a Databricks workspace. The sample file needs no
ENTSO-E token; the default scheduled input does (see the schedule page).

## 1. What the bundle declares

`databricks.yml` at the repository root declares a Databricks Asset Bundle
named `swiss-grid-lakehouse`:

- variables: `catalog` (default `workspace`), `schema` (default `swiss_grid`),
  `source` (a Volume path to an XML file, or `api`, the default) and
  `schedule_cron` (the Quartz cron of the schedule);
- one job, `ch-load`, with four tasks on serverless compute, in this order:
  `bronze` runs `notebooks/bronze_entsoe_ch_load.py` and writes the ENTSO-E
  load to a Bronze table; `silver` runs `notebooks/silver_ch_load.py` after it
  and merges Bronze into the Silver table; `gold` runs `notebooks/gold_marts.py`
  after `silver` and builds the Gold marts; `run_history` runs
  `notebooks/run_history.py` and writes the run ledger row even when an earlier
  task failed (`run_if: ALL_DONE`). The variables are passed to the notebooks as
  parameters. This job has no Swissgrid Bronze task, so it loads the ENTSO-E
  source only;
- one target, `dev`, in development mode and the default target;
- a second target, `azure`, with its own job, `ch-load-azure`, that covers both
  sources and the daily reconcile, described in [Azure Databricks](azure.md).
  Its six tasks, in dependency order: `bronze_entsoe` runs
  `notebooks/bronze_entsoe_ch_load.py` on the recorded ENTSO-E XML and writes
  the hourly load to a Bronze table; `bronze_swissgrid` runs
  `notebooks/bronze_swissgrid_energy.py` on the recorded Swissgrid CSV and
  writes the quarter-hour energy series to a Bronze table; `silver` runs
  `notebooks/silver_ch_load.py` after both and merges the two sources into the
  Silver table; `reconcile` runs `notebooks/reconcile_daily.py` after `silver`
  and checks the daily totals against the published daily figures; `gold` runs
  `notebooks/gold_marts.py` after `reconcile` and builds the Gold marts;
  `run_history` runs `notebooks/run_history.py`, waits for all five and writes
  the run ledger row even when one of them failed (`run_if: ALL_DONE`).

The job that was started by hand in the Databricks UI is now this file.

## 2. Prerequisites

1. The Databricks CLI, version 1.18.0 or later, on your `PATH`.
2. A schema in your workspace. The defaults are catalog `workspace` and schema
   `swiss_grid`:

   ```sh
   databricks schemas create swiss_grid workspace
   ```

3. A Volume named `raw` in that schema:

   ```sh
   databricks volumes create workspace swiss_grid raw MANAGED
   ```

4. The recorded ENTSO-E XML in the Volume, under its committed name
   `entsoe_ch_load_2026-08-30.xml`:

   ```sh
   databricks fs cp tests/fixtures/entsoe_ch_load_2026-08-30.xml \
     dbfs:/Volumes/workspace/swiss_grid/raw/entsoe_ch_load_2026-08-30.xml
   ```

   The `ch-load-azure` job of the `azure` target reads this file: its
   `bronze_entsoe` task takes `${var.raw_volume}/entsoe_ch_load_2026-08-30.xml`
   as its `source`. The `ch-load` job of the `dev` target reads the ENTSO-E API
   by default and reads the file only when you pass its Volume path as `source`.

Before any login, the bundle can be checked against the CLI's own JSON schema.
This needs the CLI but no workspace and no token:

```sh
pip install pyyaml jsonschema
python scripts/check_bundle.py
```

It prints `BUNDLE schema ok`, and exits with status 1 when the file has schema
errors.

## 3. Validate, deploy, run

Log in once (`databricks auth login --host <workspace url>`), then:

```sh
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run -t dev ch_load
```

With the default `source=api` the run reads the ENTSO-E token from the secret
scope `entsoe` (see [Schedule and run history](schedule.md), step H0). To run
from the recorded file instead, pass its Volume path with
`--params source=<path>`. The run prints the output of the notebooks. The first
run of a fresh table shows:

```
wrote 48 rows to workspace.swiss_grid.entsoe_ch_load_bronze batch_id=...
GATE: PASS checks=6
merged inserted=48 updated=0 rows=48
```

Running the job again skips the Bronze rows it has already seen and merges
nothing (`skipped 48 rows ...`, then `merged inserted=0 updated=0 rows=48`).

## 4. Deploy from GitHub Actions

This part needs a workspace that issues personal access tokens. It is a
one-time setup.

1. Create a token that lasts 90 days:

   ```sh
   databricks tokens create --lifetime-seconds 7776000 --comment github-deploy
   ```

2. In the GitHub repository, open Settings, then Environments, and create an
   environment named `dev`.
3. Under Settings, then Secrets and variables, then Actions, add two
   repository secrets: `DATABRICKS_HOST` (the workspace URL) and
   `DATABRICKS_TOKEN` (the token from step 1). Paste the values in the GitHub
   form only; they do not belong in a file, a commit or a log.
4. Push a version tag:

   ```sh
   git tag v<major>.<minor>.<patch> && git push origin v<major>.<minor>.<patch>
   ```

   The tag v0.3.0 already exists, so the next release picks a higher number.

The `Deploy` workflow (`.github/workflows/deploy.yml`) runs on the tag, or by
hand from the Actions tab. Its `bundle-check` job always runs the offline schema
check and tests whether both secrets are set. Its `deploy` job runs
`databricks bundle validate -t dev` and `databricks bundle deploy -t dev` only
when they are. Without the secrets, for example in a fork, that job is skipped
and the run stays green. A manual run can also start the job by ticking
`run_job`.

The token expires after 90 days; create a new one and replace the secret.

## Design decisions

- **Deploy is separate from CI.** `ci.yml` stays local-Spark and holds no
  secret, so every pull request and every fork gets the same checks. Only a tag
  reaches the workspace, and only where the secrets exist.
- **Serverless compute.** The job declares no cluster: there is nothing to size,
  patch or leave running, and it matches the environment the notebooks were run
  in.
- **A schedule, with a reason.** An earlier version had none, because its input
  was one fixed sample file and a trigger would only have repeated the same rows.
  The scheduled job now reads the ENTSO-E API (`source=api`), so each run sees
  new data, and every run leaves one row in the `pipeline_runs` ledger. The
  schedule, the run limit and the ledger task are described in
  [Schedule and run history](schedule.md).
- **Development mode.** The `dev` target prefixes the deployed job with the
  user name, so a deploy cannot collide with someone else's copy of the job.
  Development mode pauses schedules by default; `ch-load` sets
  `pause_status: UNPAUSED` itself, so check on the Jobs page that its schedule
  shows as active after a deploy.
