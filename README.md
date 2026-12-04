# Electric Vehicle Population Pipeline

An end-to-end ETL pipeline that ingests the **Washington State Electric Vehicle Population** dataset, cleans and splits it by data completeness, and loads it into **Google BigQuery** — orchestrated with an **Apache Airflow** TaskFlow DAG.

The project ships two versions of the same workflow:

| File | Purpose |
| --- | --- |
| `airflow_pipeline.py` | Production DAG (`extract → transform → load`) for Airflow |
| `electric_vehicle_population.ipynb` | Notebook prototype of the same logic, used for development and inspection |

---

## Overview

The pipeline pulls the full EV registration dataset from the Washington State Department of Licensing via the [Socrata Open Data API](https://data.wa.gov/resource/f6w7-q2d2.csv), pages through it in batches, stores a raw Parquet snapshot in Google Cloud Storage, normalises the data, separates complete rows from rows containing nulls, and loads both partitions into their own BigQuery tables.

**Source:** Washington State Department of Licensing — *Electric Vehicle Population Data* (`f6w7-q2d2` on data.wa.gov)

---

## Architecture

```mermaid
flowchart LR
    A[data.wa.gov<br/>Socrata API] -->|paged CSV, 50k rows/request| B(extract)
    B -->|raw/*.parquet| C[(GCS bucket)]
    C --> D(transform)
    D -->|transformed/clean_*.parquet| C
    D -->|transformed/null_*.parquet| C
    C --> E(load · dynamic task mapping)
    E --> F[(BigQuery<br/>clean_ev_population)]
    E --> G[(BigQuery<br/>null_ev_population)]
```

---

## Repository structure

```
electric_vehicle_population_pipeline/
├── airflow_pipeline.py                # Airflow TaskFlow DAG (extract / transform / load)
├── electric_vehicle_population.ipynb  # Notebook prototype of the pipeline
├── requirements.txt                   # Pinned dependencies
├── LICENSE                            # MIT
├── .gitignore
└── README.md
```

---

## Pipeline stages

### 1. Extract
- Downloads the dataset from `https://data.wa.gov/resource/f6w7-q2d2.csv`.
- Pages with `$limit` / `$offset` (50,000 rows per request) using a single reused `requests.Session`, stopping when a page comes back empty or short.
- Reads each page from memory into a DataFrame with **explicit dtypes**, so identifier-like columns (ZIP code, VIN prefix, legislative district, census tract, DOL vehicle ID) stay strings instead of being coerced to numbers.
- Concatenates the pages and writes a single Parquet file to:
  ```
  gs://<bucket>/raw/<YYYY-MMon> raw_ev_population_data.parquet
  ```
  e.g. `raw/2026-Dec raw_ev_population_data.parquet`

### 2. Transform
- Reads the raw Parquet file directly from GCS.
- Lower-cases and trims every string column.
- Enforces an allow-list on `ev_type` and `cafv_type`; any value outside the accepted set is replaced with `not defined`, and both columns are cast to `category`.
- Converts `geocoded_column` from **WKT** text to **WKB** bytes (matching the `BYTES` BigQuery type).
- Logs the share of rows containing at least one null value.
- Splits the data into two Parquet files:
  ```
  gs://<bucket>/transformed/<YYYY-MMon> clean_ev_population.parquet
  gs://<bucket>/transformed/<YYYY-MMon> null_ev_population.parquet
  ```
  `clean` holds rows with no missing values, `null` holds the rest.

### 3. Load
- Uses `GCSToBigQueryOperator` with **dynamic task mapping** (`partial(...).expand_kwargs(...)`), creating one load task per transformed file.
- Schema is declared explicitly (see below), with `WRITE_TRUNCATE` — each run replaces the table contents, so the tables always mirror the latest snapshot.

---

## Schema

| Column | Pandas dtype | BigQuery type |
| --- | --- | --- |
| `vin_1_10` | string | STRING |
| `county` | string | STRING |
| `city` | string | STRING |
| `state` | string | STRING |
| `zip_code` | string | STRING |
| `model_year` | int32 | INTEGER |
| `make` | string | STRING |
| `model` | string | STRING |
| `ev_type` | category | STRING |
| `cafv_type` | category | STRING |
| `electric_range` | float32 | FLOAT |
| `legislative_district` | string | STRING |
| `dol_vehicle_id` | string | STRING |
| `geocoded_column` | bytes (WKB) | BYTES |
| `electric_utility` | string | STRING |
| `_2020_census_tract` | string | STRING |

Accepted values after normalisation:

- **`ev_type`** — `battery electric vehicle (bev)`, `plug-in hybrid electric vehicle (phev)`, `not defined`
- **`cafv_type`** — `clean alternative fuel vehicle eligible`, `eligibility unknown as battery range has not been researched`, `not eligible due to low battery range`, `not defined`

---

## Setup

### Requirements

- Python 3.12+ (the DAG uses same-quote nesting inside f-strings)
- Apache Airflow 3.x with:
  - `apache-airflow-providers-google`
  - the `ObjectStoragePath` API (`airflow.sdk`)
- `pandas`, `geopandas`, `pyarrow`, `pendulum`, `requests`
- A GCS bucket and a BigQuery dataset
- A Google Cloud connection configured in Airflow with write access to both

Install the pinned dependency set:

```bash
pip install -r requirements.txt
```

### Configuration

The DAG reads the target bucket from an Airflow **Variable**:

```bash
airflow variables set gcs_bucket_ev_population <your-bucket-name>
```

Values that are hard-coded in `airflow_pipeline.py` and will need changing for a different environment:

| Setting | Current value |
| --- | --- |
| GCS bucket variable | `gcs_bucket_ev_population` |
| BigQuery project.dataset | `data-engineer-project-506916.ev_population_data` |
| Target tables | `clean_ev_population`, `null_ev_population` |

### Deploying

Copy `airflow_pipeline.py` into your Airflow `dags/` folder. The DAG `electric_vehicle_population` is created with `schedule=None`, so it only runs when triggered manually:

```bash
airflow dags trigger electric_vehicle_population
```

### Running locally

Executing the file directly runs the DAG once in-process for debugging:

```bash
python airflow_pipeline.py
```

---

## Notebook

`electric_vehicle_population.ipynb` reproduces the same extract → transform flow using the Google Cloud Storage client directly instead of Airflow's `ObjectStoragePath`, writing Parquet bytes with `blob.upload_from_string`. It is useful for:

- inspecting the raw data (`df.head()`, `df.info()`),
- checking the null rate before committing to a split strategy,
- iterating on the cleaning rules without spinning up Airflow.

Outputs go to `logs/execution <YYYY-MMon>.log` (git-ignored).

---

## Notes and limitations

- **Full refresh only.** `WRITE_TRUNCATE` means there is no incremental/history table; each run overwrites the previous load. Historical raw snapshots remain in GCS under their month-stamped object names, so a run in a new month does not overwrite the previous month's file.
- **Volume.** The source dataset is large and grows monthly; the extract step downloads every row on each run.
- **Notebook divergence.** The notebook writes to a fixed bucket name and differs slightly from the DAG in file naming (`ev_population_raw_data.parquet` vs `raw_ev_population_data.parquet`) and page size (100,000 vs 50,000 rows).

---

## Data source

Washington State Department of Licensing, *Electric Vehicle Population Data*, published on the Washington State Open Data portal: <https://data.wa.gov/Vehicles-and-Transit/Electric-Vehicle-Population-Data/f6w7-q2d2>

---

## License

Released under the [MIT License](LICENSE).
