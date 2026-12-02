# Electric Vehicle Population ETL pipeline (Airflow TaskFlow API).
#
# Flow: extract -> transform -> load
#   extract   : download the Washington State EV population dataset page by
#               page and store it as a raw Parquet file in Google Cloud Storage.
#   transform : normalise the raw data, split it into "clean" and "null" rows
#               and store both as Parquet files in Google Cloud Storage.
#   load      : load each transformed file into its own BigQuery table.
#
# Requires the Airflow Variable `gcs_bucket_ev_population` (target GCS bucket).

import io
import logging

import geopandas
import pandas as pd
import pendulum
import requests
from airflow.providers.google.cloud.transfers.gcs_to_bigquery import (
    GCSToBigQueryOperator,
)
from airflow.sdk import ObjectStoragePath, Variable, dag, task

# Module-level logger; messages show up in the Airflow task logs.
logger = logging.getLogger(__name__)

def upload_to_gcs_parquet(data, mode: str, path: ObjectStoragePath):
    """
    #### Upload to GCS
    Uploads the transformed data to Google Cloud Storage.
    """  
    # Write straight to the bucket through ObjectStoragePath, so no local
    # temporary file is needed.
    with path.open(mode) as file:
        data.to_parquet(file)

    logger.info(f'Successfully upload {path.name} to Google cloud storage')
    
# DAG definition: schedule=None means it never runs on a timer and has to be
# triggered manually (UI, CLI or API).
@dag(
    schedule=None,
    start_date=pendulum.datetime(2021, 1, 1, tz="UTC"),
    tags=['electric_vehicle', 'project', 'ETL']
)
def electric_vehicle_population():

    # ------------------------------------------------------------------
    # Extract: download the full dataset and save it as raw Parquet in GCS.
    # ------------------------------------------------------------------
    @task()
    def extract():
        # Root of the target bucket; the bucket comes from an Airflow Variable.
        BASE_PATH = ObjectStoragePath(
            Variable.get('gcs_bucket_ev_population'),
            protocol='gs'
        )
        # Washington State open data endpoint (Socrata API), CSV output.
        URL = "https://data.wa.gov/resource/f6w7-q2d2.csv"

        # Paging: LIMIT rows per request, OFFSET rows already downloaded.
        LIMIT = 50_000
        OFFSET = 0

        # One DataFrame per downloaded page; concatenated after the loop.
        chunks = []
        # Explicit column types so pandas does not guess them. Identifier-like
        # columns (zip code, vehicle id, district, census tract) stay strings
        # so they are not turned into numbers.
        dtype = {
            'vin_1_10': 'string',
            'county': 'string',
            'city': 'string',
            'state': 'string',
            'zip_code': 'string',
            'model_year': 'int32',
            'make': 'string',
            'model': 'string',
            'ev_type': 'string',
            'cafv_type': 'string',
            'electric_range': 'float32',
            'legislative_district': 'string',
            'dol_vehicle_id': 'string', 
            'geocoded_column': 'string', 
            'electric_utility': 'string',
            '_2020_census_tract': 'string'
        }

        logger.info('Starting data load from https://data.wa.gov/resource/f6w7-q2d2.csv')
        # One Session reuses the same HTTP connection for every page request.
        with requests.Session() as session:
            while True:
                response = session.get(
                    URL,
                    params={
                        '$limit': LIMIT,
                        '$offset': OFFSET,
                    },
                    timeout=600,
                )
                # Fail the task on an HTTP error status. raise_for_status()
                # returns None on success, so this logs "None" at debug level.
                logger.debug(response.raise_for_status())

                # Parse this page of CSV from memory.
                chunk = pd.read_csv(io.BytesIO(response.content), dtype=dtype)

                # An empty page means the previous page was the last one.
                if chunk.empty:
                    logger.info('No more rows to download.')
                    break

                chunks.append(chunk)

                # Move the offset forward by the number of rows just received.
                OFFSET += len(chunk)

                logger.info(f'Retrieved {OFFSET:,} rows')

                # A page shorter than LIMIT is the last one, so stop here and
                # skip the extra request that would return nothing.
                if len(chunk) < LIMIT:
                    logger.info('No more rows to download.')
                    break

        # Combine all pages into one DataFrame with a fresh 0..n-1 index.
        df = pd.concat(chunks, ignore_index=True)

        logger.info('Data load success')

        # Object name includes year and month, e.g.
        # "raw/2026-Dec raw_ev_population_data.parquet", so a rerun in the same
        # month overwrites that month's file.
        # Reusing single quotes inside the f-string needs Python 3.12+.
        raw_file_path = f'raw/{pendulum.now().year}-{pendulum.now().strftime('%b')} raw_ev_population_data.parquet'
        full_path = BASE_PATH / raw_file_path

        upload_to_gcs_parquet(df, 'wb', full_path)

        # Return only the path (passed to transform via XCom), not the data.
        return raw_file_path

    # ------------------------------------------------------------------
    # Transform: clean the raw file and split it into clean / null outputs.
    # ------------------------------------------------------------------
    @task()
    def transform(raw_file_path: str):
        # Same bucket root as in extract.
        BASE_PATH = ObjectStoragePath(
                    Variable.get('gcs_bucket_ev_population'),
                    protocol='gs'
        )

        full_path = BASE_PATH / raw_file_path

        # Allowed values (already lower-cased) for the two categorical columns.
        # Any other value is replaced with 'not defined' further down.
        categories = {
            'cafv_type': {
                'clean alternative fuel vehicle eligible',
                'eligibility unknown as battery range has not been researched',
                'not eligible due to low battery range', 
                'not defined'
            },
            'ev_type': {
                'battery electric vehicle (bev)', 
                'plug-in hybrid electric vehicle (phev)',
                'not defined'
            }}
        
        # Read the raw Parquet file written by the extract task.
        with full_path.open("rb") as f:
            df = pd.read_parquet(f)

        # Lower-case and trim every string column; other columns are untouched.
        df = df.apply(lambda x: x.str.lower().str.strip() if x.dtype.name == 'string' else x)
        logger.info('Normalize string success')

        # For each categorical column: find the values outside the allowed
        # set, replace them with 'not defined', then convert the column to the
        # pandas category dtype.
        for key, val in categories.items():
            diff = set(df[key].unique()) - val
            
            df.loc[df[key].isin(diff), key] = 'not defined'

            df[key] = df[key].astype('category')
            logger.info(f'Convert {key} to category data type success')

        # Convert the location from WKT text to WKB bytes, which matches the
        # BYTES type of geocoded_column in the BigQuery schema below.
        df.geocoded_column = geopandas.GeoSeries.from_wkt(df.geocoded_column).to_wkb()
        logger.info('Convert geocoded_column to wkb success')

        # Share of rows that have at least one missing value.
        logger.info(f'Null percentage in the data: {((df.isnull().any(axis=1).sum() / len(df)) * 100.0).round(2)}%')

        # Boolean mask: True for rows with at least one missing value.
        null = df.isnull().any(axis=1)

        # Output object names, one file for complete rows and one for rows
        # with missing values (same year-month naming as the raw file).
        clean_file_path = f'transformed/{pendulum.now().year}-{pendulum.now().strftime('%b')} clean_ev_population.parquet'
        null_file_path = f'transformed/{pendulum.now().year}-{pendulum.now().strftime('%b')} null_ev_population.parquet'

        clean_full_path = BASE_PATH / clean_file_path
        null_full_path = BASE_PATH / null_file_path

        # Rows with missing values go to the "null" file, the rest to "clean".
        upload_to_gcs_parquet(df[null], 'wb', null_full_path)
        upload_to_gcs_parquet(df[~null], 'wb', clean_full_path)

        logger.info('Data transformation success')

        # One dict per load task. The keys are GCSToBigQueryOperator arguments,
        # consumed by expand_kwargs() below.
        return [
        {"source_objects": [clean_file_path],
         "destination_project_dataset_table": "data-engineer-project-506916.ev_population_data.clean_ev_population"},
        {"source_objects": [null_file_path],
         "destination_project_dataset_table": "data-engineer-project-506916.ev_population_data.null_ev_population"},
        ]

    # ------------------------------------------------------------------
    # Load: copy each transformed Parquet file from GCS into BigQuery.
    # Dynamic task mapping: partial() holds the arguments shared by every
    # load task, expand_kwargs() creates one task per dict returned by
    # transform (one for the clean table, one for the null table).
    # ------------------------------------------------------------------
    GCSToBigQueryOperator.partial(
        task_id='load',
        # Jinja template, resolved from the Airflow Variable at run time.
        bucket= '{{ var.value.gcs_bucket_ev_population }}',
        # Explicit BigQuery table schema, same columns as the extract dtypes.
        schema_fields=[
        {"name": "vin_1_10", "type": "STRING", "mode": "NULLABLE"},
        {"name": "county", "type": "STRING", "mode": "NULLABLE"},
        {"name": "city", "type": "STRING", "mode": "NULLABLE"},
        {"name": "state", "type": "STRING", "mode": "NULLABLE"},
        {"name": "zip_code", "type": "STRING", "mode": "NULLABLE"},
        {"name": "model_year", "type": "INTEGER", "mode": "NULLABLE"},
        {"name": "make", "type": "STRING", "mode": "NULLABLE"},
        {"name": "model", "type": "STRING", "mode": "NULLABLE"},
        {"name": "ev_type", "type": "STRING", "mode": "NULLABLE"},
        {"name": "cafv_type", "type": "STRING", "mode": "NULLABLE"},
        {"name": "electric_range", "type": "FLOAT", "mode": "NULLABLE"},
        {"name": "legislative_district", "type": "STRING", "mode": "NULLABLE"},
        {"name": "dol_vehicle_id", "type": "STRING", "mode": "NULLABLE"},
        {"name": "geocoded_column", "type": "BYTES", "mode": "NULLABLE"},
        {"name": "electric_utility", "type": "STRING", "mode": "NULLABLE"},
        {"name": "_2020_census_tract", "type": "STRING", "mode": "NULLABLE"}
        ],
        source_format="PARQUET",
        # WRITE_TRUNCATE replaces the table contents on every run.
        write_disposition="WRITE_TRUNCATE"
    ).expand_kwargs(transform(extract()))

# Calling the decorated function builds the DAG so Airflow can register it.
evp = electric_vehicle_population()

# Running this file directly executes the DAG once locally, for debugging.
if __name__ == "__main__":
    evp.test()