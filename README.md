# Ad network warehouse

A daily PySpark job builds one row per shown ad slot (`fid`) for analytics and training. Across 62 deliveries, 2,552,611 renders produced **2,123,218 slots** and 429,393 additional renders. October 3 has no delivery.

## Run locally

Tested with Python 3.11, Java 17 and Spark 4.0.1. Install Java and curl, then run from the project root. Supply the original dataset archive and allow internet access for the first FX download.

```bash
python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
unzip -n /path/to/falcon_de_dataset.zip -d data
python -m unittest discover -s tests

spark-submit --master 'local[4]' --driver-memory 5g --conf spark.sql.shuffle.partitions=8 pipeline.py --config config/full.json --date 2026-08-24 --through 2026-10-25
spark-submit --master 'local[4]' --driver-memory 5g --conf spark.sql.shuffle.partitions=8 verify.py --config config/full.json --repeat 2026-08-25
```

Omit `--through` to process one delivery. Start on August 24 in an empty warehouse, then load in order. The verifier expects the full period. Omit `--repeat` for a read-only check of the warehouse. Reports go to `output/run/reports`.

Set paths relative to [the config](config/full.json). On a cluster use a shared filesystem mounted at the same path on the driver and executors. Make the Python modules and dependencies available to the job. Set the Spark master and resources at submission.

## Follow one delivery

```text
pipeline.run
  for each delivery in date order
    staging.stage_day      → retain all input rows and check manifest counts
    dimensions.build_day   → prepare lookups for the day
    facts.make_day         → write requests, renders, slots, clicks and postbacks
  refresh_outputs          → join all slots with outcomes and write both outputs
```

All tables use Parquet. The first three layers use delivery folders `dt=YYYY-MM-DD`. The two outputs use UTC show date `shown_day`.

| Table | What one row represents |
|---|---|
| staging | One supplied row in each of 15 tables. Source keys may repeat. Orders use site and order ID, events use their event ID, lookups use ID. Raw JSON and original CSV fields are retained. |
| dimensions/placement | One placement per snapshot, joined to site, publisher, platform and category. |
| dimensions/banner | One banner per snapshot, joined to campaign, advertiser and category. |
| dimensions/site_enrichment, campaign_enrichment | One fetch per snapshot, entity ID and start time. Use the latest fetch at request time. Break ties by source ID and serialized fields. |
| daily/requests | One request ID, including requests without shows. Prefer the payload. A fallback order must be unique for that site and order ID, and already available. |
| daily/renders | One input render with its impression ID and any reason for exclusion. |
| daily/slots | One fid. Decode request ID and position from base64url. Keep the earliest valid render in the first delivery, breaking time ties by impression ID. |
| daily/clicks, postbacks | One click ID or postback ID across deliveries. Keep unmatched events for later matching. |
| current/impressions | One fid with binary outcomes and revenue summed over distinct postbacks. |
| current/training | Same slots and labels with request-time features. Keep identifiers and partition dates out of model inputs. |

## Timing and data quality

The October 4 delivery contains 24,041 requests from October 3. These use the October 2 snapshot and exclude orders delivered on the 4th. Supplied snapshots may contain present-day attributes, which limits historical evaluation.

Publisher CVR divides converted slots by shown slots over the preceding 7 or 28 complete UTC days. Both the show and its delivery must precede the request day. A conversion counts only after both event and delivery dates have passed. Partial windows use available observations. Empty windows yield null. A late postback updates the label while earlier features stay fixed.

[Frankfurter](https://api.frankfurter.dev) supplies currency units per USD. Divide by the latest available rate strictly before the request date and round to cents. USD uses 1. The job caches rates and leaves uncovered amounts null. The holidays package uses the request country. Unsupported countries yield null. Device, OS and browser are heuristic.

Twenty malformed requests lack IDs and stay in staging. Dimension lookups pick a deterministic representative for duplicate keys. Left joins kept 24,638 slots without a matched banner and 609 without a matched request. Of 6,226 postbacks, 6,176 have distinct IDs.

## Replay and limits

A retry overwrites that day's tables using only earlier deliveries as history. The job then rebuilds both outputs from all loaded days, including later ones. Run one writer and read after success. Writes are not transactional. Retry an interrupted range from its first unfinished day. For corrected inputs or schema changes, rebuild in a clean output root.

The [daily log](reports/full-run.log) reconciles every render. The [quality report](reports/data-quality.csv) gives counts, hashed examples and actions. [Table counts](reports/table-counts.json) come from Parquet. The [repeat check](reports/repeat.json) compares both outputs in both directions with duplicate rows preserved. Order amounts repeat per slot, so their sum is only a regression check.

At 100× volume, index fid by show date, maintain event IDs and publisher aggregates by arrival cutoff, and update affected partitions transactionally instead of scanning the entire history.
