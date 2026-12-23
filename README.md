# Banking data lakehouse

A batch pipeline that loads data from five simulated banking sources into Delta Lake and PostgreSQL, processing only
what changed since the last run, and serves it through a FastAPI service with role-based access.

All data is synthetic, generated from a fixed seed with deliberate quality problems (mixed date formats, duplicates,
strings such as `R 1,250.50`, missing values, orphan keys).

```
REST APIs (customers, transactions) ┐
SQL table (accounts)                ├─> raw batches -> silver -> gold -> PostgreSQL -> FastAPI
CSV (payments), JSON (loans)        ┘                    └─> quarantine
```

## Run it

```bash
pip install -e ".[dev]"
lakehouse demo --customers 1000    # no external services needed
lakehouse serve                    # http://127.0.0.1:8000/docs
pytest
```

The demo loads the data, re-runs with no changes, simulates a day of source activity and runs again. On that last run
it picks up 534 new and 72 updated transactions and recomputes 293 of the customers, not all of them.

## Incremental loading

- API and database sources keep an inclusive `updated_at` watermark, moved only after the raw batch is written.
  Files are tracked by name and SHA-256.
- Each silver row has a hash of its business columns. Unchanged rows and older versions are skipped before the Delta
  `MERGE`, so re-running a batch does nothing.
- Gold tables are recomputed only for the customers, accounts and dates that changed. A test checks that this gives
  the same result as a full rebuild.
- Rows whose parent has not arrived are quarantined and retried on later runs.

## API access

Four roles: analyst, data_engineer, auditor, admin. Contact details, dates of birth and beneficiary accounts are masked
for analyst and data_engineer. Login returns a JWT, the role is re-read from the database on each request, and calls
are written to an audit table.

## Limitations

- Local only. Delta tables are on disk (delta-rs), and Spark runs in local mode on the transaction step alone.
- `--engine spark` falls back to pandas whenever quarantined orphans are being retried. Some generated orphans
  never resolve, so in the demo that is every later run, and the run record still says `spark`.
- Orphans have no retry limit.
- Delta tables are read into pandas and filtered there, so writes are incremental but reads are not.
- The watermark state is a single-writer JSON file.
- Tested up to about 66,000 transactions. The Docker image has not been built and CI has not run.
