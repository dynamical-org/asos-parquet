# Deployment Guide

Deploy ASOS Parquet for continuous data updates using Modal - a serverless platform that runs Python functions in the cloud.

## Cost

Measured from Modal's hourly billing report for the deployed
`asos-parquet-update` app from 2026-09-29 15:00Z to 2026-09-30 13:00Z, the
first day on the 6 h lookback and daily reconcile. The 2026 partition held ~44M
rows (~450 MB) at the time. The week before, on the old code, came to ~$34/month.

| Function | Runs | Request | Measured per run | Cost/month |
|----------|------|---------|------------------|-----------:|
| `update_asos_data` | 48/day | 1 CPU, 4 GiB | ~420 core-seconds; ~18–26 GiB average memory | ~$32 ($24 memory, $8 CPU) |
| `reconcile_asos_data` (scheduled) | 1/day | 1 CPU, 64 GiB | ~5 min, billed at the 64 GiB request | ~$1.35 |
| **Total** | | | | **~$33** |

Modal bills the higher of the request and actual usage, at $0.0000131 per
core-second and $0.00000222 per GiB-second. The hourly run's memory is well
above its 4 GiB request because it reads, merges and rewrites the whole
current-year partition, so memory is most of the bill. The average-memory range
divides billed GiB-seconds by billed CPU-seconds (low end) and by logged run
time (high end). Modal reports no peak.

Cost tracks the size of the current-year partition: it grows through the year
and drops after January 1, when the new partition starts empty. This app alone
is above the Starter plan's $30/month credit. To re-measure:

```bash
uv run modal billing report --for "last week" --show-resources
```

## Prerequisites

1. **Initial data load** - Run on your local machine:
   ```bash
   make load                    # Load all years (1940-present)
   ./scripts/upload_s3.sh       # Upload to S3
   ```

2. **S3 bucket** configured with your AWS credentials

## Setup

```bash
# 1. Install Modal CLI
pip install modal

# 2. Authenticate (opens browser)
modal setup

# 3. Create secrets with your AWS credentials (from source.coop)
modal secret create source-coop-asos-s3 \
    ASOS_AWS_ACCESS_KEY_ID=your_access_key \
    ASOS_AWS_SECRET_ACCESS_KEY=your_secret_key \
    ASOS_AWS_SESSION_TOKEN=your_session_token \
    ASOS_AWS_DEFAULT_REGION=us-east-1 \
    ASOS_S3_BUCKET=your-bucket-name \
    ASOS_S3_PREFIX=asos-parquet

# 4. Create the observability secret (see Monitoring below)
modal secret create sentry-asos-parquet \
    SENTRY_DSN=https://xxxx@oNNNN.ingest.us.sentry.io/NNNN

# 5. Deploy (runs at :20 and :50 each hour)
modal deploy modal_app.py
```

`make deploy` runs only `uv run modal deploy modal_app.py`. It uses the existing
`source-coop-asos-s3` and `sentry-asos-parquet` secrets; it does not read `.env`
or create or replace secrets. Create those secrets separately during initial
setup, and manage credential changes separately from code deployments. The
command keeps Modal's default environment selection (`main` in this setup).
When deliberately replacing `source-coop-asos-s3`, preserve its complete key
set, including keys used by other apps sharing the secret; `--force` replaces
the secret rather than patching individual keys.

## Apps

Two Modal apps, deployed separately on purpose:

| App | File | Publishes | Deployed by |
|-----|------|-----------|-------------|
| `asos-parquet-update` | `modal_app.py` | legacy `asos-parquet` dataset | CI, on every push to main |
| `obs-parquet-update` | `modal_obs_app.py` | `obs-parquet/v1` (MSC SWOB capture, year backfill) | by hand |

Deploying an app registers every cron in its file. Keeping obs-parquet in its
own app means work-in-progress ingest cannot go live on merge, cannot stall the
ASOS publisher, and cannot report its failures against the ASOS deployment.

`modal_obs_app.py` is deliberately absent from `.github/workflows/deploy.yml`.
Deploy it when you mean to:

```bash
uv run modal deploy modal_obs_app.py
```

## Testing

```bash
# Run the update once manually (without waiting for schedule)
modal run modal_app.py::main --lookback 6

# View logs
modal app logs asos-parquet-update

# Check deployment status
modal app list
```

### Manual reconcile

To heal a gap older than the daily reconcile's 72 hours, re-fetch explicit UTC
windows (`[start, end)`, each endpoint with a zone; comma-separate several):

```bash
modal run modal_app.py::reconcile --windows 2026-02-10T02:00Z/2026-02-10T16:00Z
modal run modal_app.py::reconcile --windows START/END[,START/END...] --restore-retired-metadata
```

Manual runs are strict: a failed fetch chunk or station network aborts the run,
and an acceptance gate (diff against the base, written-file schema) must pass
before the conditional PUT. Nothing is published on either failure.
`--restore-retired-metadata` restores the recorded last-known metadata for
re-keyed stations' old IDs (see `src/asos_parquet/station_aliases.py`).

## Updating

```bash
# Redeploy after code changes
modal deploy modal_app.py
```

## Monitoring

View runs and logs in the Modal dashboard: https://modal.com/apps

Observability via [Sentry](https://sentry.io) (errors, logs, cron monitoring),
configured in `obs.py` / `modal_app.py`:

- **Logs** — `INFO`+ log records stream to Sentry Logs for the `asos-parquet`
  project.
- **Errors** — unhandled exceptions are captured via the Sentry SDK into the
  `asos-parquet` project.
- **Cron monitoring** — `update_asos_data` sends a Sentry cron check-in
  (`asos-parquet-update` monitor) around each run, alerting on a missed or
  overrunning run in addition to raised exceptions. The scheduled daily
  reconcile checks in to a separate `asos-parquet-reconcile` monitor; manual
  reconciles do not check in.
- **Station discovery** — the twice-hourly update saves each successful network
  list with its UTC timestamp in `<ASOS_S3_PREFIX>/_stations/v1.json` and reuses
  it for about a day. Each network has its own refresh time, spread evenly over
  the day, so a normal run looks up one or two networks. A network without a
  usable saved list is looked up on every run until one is saved. A failed
  refresh keeps the old list and its timestamp, and the next run tries again.
  Reusing a current list is normal: the run logs how many were reused and how
  many were due, and returns `success`. Observations are fetched on every run.
  Refreshes use a conditional write so overlapping runs cannot overwrite each
  other. After a write conflict, the next run refreshes the lists still due.
  A response with
  fewer than half the previous online stations triggers an error and fallback.
  A smaller drop is saved with a warning, and the network is looked up on every
  run until two lookups in a row return the same online stations.
  A valid empty or all-offline response saves a dated confirmation only if
  the network has no entry or already has a valid confirmation. Only a live
  list with online stations can replace a damaged entry.
  A timeout or malformed response falls back to the saved list or
  confirmation only if it has a valid timestamp.
  The run logs the failed refresh with the network and age and returns
  `degraded` on recovery. Failed refreshes for more than half the networks
  trigger a Sentry error.
  So does using a list older than two days or dated in the future. A stale list
  can miss new stations or request retired ones. A new station can take about a
  day to appear; the daily reconciliation fetches its last 72 hours. Published
  station metadata wins over cached values. Daily reconciliation uses every
  successful live lookup, even if the list shrank by more than half. It uses
  the same fallback and age alerts on lookup failure and leaves the saved
  lists unchanged. Manual reconciliation requires live lists.
- **Loud failures** — an unrecovered network failure (including a missing cache),
  a failed observation chunk or zero observations fails the run. Scheduled runs
  still publish what they fetched before failing.
- **Coverage check** — after publishing, a run logs an error when a recent hour
  has fewer than 50% of the usual number of US stations. This is advisory: it
  does not fail the run.

`modal_obs_app.py` checks in to a separate `obs-parquet-swob-update` monitor.
While the obs app is undeployed that monitor gets no check-ins, so disable it
in Sentry until SWOB ingest is deployed for real — otherwise it alerts hourly
on missed runs.

`SENTRY_DSN` lives in the `sentry-asos-parquet` Modal secret. When unset (e.g.
local `make load`), `obs.py` degrades to plain stdout logging with no network
calls.

## How It Works

The Modal function runs at :20 and :50 each hour and:

1. Downloads current year partition from S3 (if exists)
2. Refreshes the station lists that are due and fetches recent observations from
   Iowa Mesonet (last 6 hours)
3. Merges new data with existing, deduplicating on (station, timestamp) and keeping the newest fetch
4. Uploads updated partition back to S3 with a conditional PUT

A daily reconcile at 05:35 UTC does the same over the last 72 hours, picking up
reports IEM publishes up to ~48 hours late. Older gaps need a
[manual reconcile](#manual-reconcile).

This ensures the current year's data stays up-to-date with minimal compute costs.

## New Year Rollover

Scheduled windows cross January 1 00:00 UTC. A run splits them per year and
publishes each year partition separately, the new year first. The previous
year's tail keeps healing for 6 hours (hourly runs) and 72 hours (daily
reconcile) into January.

A scheduled run creates the new year's partition (`year=YYYY/data.parquet`,
a conditional create with `If-None-Match: *`) once IEM returns its first rows,
typically at 00:50 or 01:20 UTC. A new-year fetch with no rows is not an error
while the same run also published the previous year. After that, an empty
fetch fails the run as usual.

A missing partition is created only in the first 7 days of January
(`NEW_PARTITION_GRACE_DAYS`), and only when the previous year's partition
exists. Any other missing partition is refused ("Missing legacy ASOS
partition ... refusing to replace its history"), so a deleted partition is
never silently rebuilt from a few hours of data. If one year fails, the run
still publishes the other and then fails.

Manual reconcile windows must still fit one year; reconcile each side of
January 1 separately.

## Troubleshooting

### Reset a confirmed station list change

Two days is an alert threshold only. An update keeps using the saved list
while the live list has fewer than half as many distinct online station IDs.

1. Check the network in the alert against repeated successful responses from
   `https://mesonet.agron.iastate.edu/geojson/network/<NETWORK_ID>.geojson`.
   Compare distinct `properties.sid` values where `properties.online` is true
   with the saved online IDs. Confirm retirements or transfers with IEM before
   resetting a network. A truncated response can look like a real contraction.
2. Download `<ASOS_S3_PREFIX>/_stations/v1.json` from the configured bucket and
   keep the original bytes and ETag from that GET. Remove only the affected
   top-level network key from a copy. Verify all other entries are unchanged.
3. Write the edited copy to the same key with `If-Match` set to the original
   ETag. On a 412, read the latest object and reassess before editing again.
   Never delete the shared object.
4. Check the next twice-hourly run. It looks the network up straight away and
   should save the new list or confirm
   that the network is inactive. Until either is saved,
   a failed request for that network will fail the update.

### Other problems

**Function timing out:**
- Check Modal logs for the specific error
- Iowa Mesonet may be slow/overloaded - the function has exponential backoff built in

**No data being fetched:**
```bash
# Check Iowa Mesonet is reachable
curl -I https://mesonet.agron.iastate.edu/
```

**AWS credentials error:**
```bash
# Recreate the secret
modal secret create source-coop-asos-s3 ...
```
