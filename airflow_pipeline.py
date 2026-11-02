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

logger = logging.getLogger(__name__)

def upload_to_gcs_parquet(data, mode: str, path: ObjectStoragePath):
    """
    #### Upload to GCS
    Uploads the transformed data to Google Cloud Storage.
    """  
    with path.open(mode) as file:
        data.to_parquet(file)

    logger.info(f'Successfully upload {path.name} to Google cloud storage')
    
@dag(
    schedule=None,
    start_date=pendulum.datetime(2021, 1, 1, tz="UTC"),
    tags=['electric_vehicle', 'project', 'ETL']
)
def electric_vehicle_population():

    @task()
    def extract():
        BASE_PATH = ObjectStoragePath(
            Variable.get('gcs_bucket_ev_population'),
            protocol='gs'
        )
        URL = "https://data.wa.gov/resource/f6w7-q2d2.csv"

        LIMIT = 50_000
        OFFSET = 0

        chunks = []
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
                logger.debug(response.raise_for_status())

                chunk = pd.read_csv(io.BytesIO(response.content), dtype=dtype)

                if chunk.empty:
                    logger.info('No more rows to download.')
                    break

                chunks.append(chunk)

                OFFSET += len(chunk)

                logger.info(f'Retrieved {OFFSET:,} rows')

                if len(chunk) < LIMIT:
                    logger.info('No more rows to download.')
                    break

        df = pd.concat(chunks, ignore_index=True)

        logger.info('Data load success')

        raw_file_path = f'raw/{pendulum.now().year}-{pendulum.now().strftime('%b')} raw_ev_population_data.parquet'
        full_path = BASE_PATH / raw_file_path

        upload_to_gcs_parquet(df, 'wb', full_path)

        return raw_file_path

    @task()
    def transform(raw_file_path: str):
        BASE_PATH = ObjectStoragePath(
                    Variable.get('gcs_bucket_ev_population'),
                    protocol='gs'
        )

        full_path = BASE_PATH / raw_file_path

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
        
        with full_path.open("rb") as f:
            df = pd.read_parquet(f)

        df = df.apply(lambda x: x.str.lower().str.strip() if x.dtype.name == 'string' else x)
        logger.info('Normalize string success')

        for key, val in categories.items():
            diff = set(df[key].unique()) - val
            
            df.loc[df[key].isin(diff), key] = 'not defined'

            df[key] = df[key].astype('category')
            logger.info(f'Convert {key} to category data type success')

        df.geocoded_column = geopandas.GeoSeries.from_wkt(df.geocoded_column).to_wkb()
        logger.info('Convert geocoded_column to wkb success')

        logger.info(f'Null percentage in the data: {((df.isnull().any(axis=1).sum() / len(df)) * 100.0).round(2)}%')

        null = df.isnull().any(axis=1)

        clean_file_path = f'transformed/{pendulum.now().year}-{pendulum.now().strftime('%b')} clean_ev_population.parquet'
        null_file_path = f'transformed/{pendulum.now().year}-{pendulum.now().strftime('%b')} null_ev_population.parquet'

        clean_full_path = BASE_PATH / clean_file_path
        null_full_path = BASE_PATH / null_file_path

        upload_to_gcs_parquet(df[null], 'wb', null_full_path)
        upload_to_gcs_parquet(df[~null], 'wb', clean_full_path)

        logger.info('Data transformation success')

        return [
        {"source_objects": [clean_file_path],
         "destination_project_dataset_table": "data-engineer-project-506916.ev_population_data.clean_ev_population"},
        {"source_objects": [null_file_path],
         "destination_project_dataset_table": "data-engineer-project-506916.ev_population_data.null_ev_population"},
        ]

    GCSToBigQueryOperator.partial(
        task_id='load',
        bucket= '{{ var.value.gcs_bucket_ev_population }}',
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
        write_disposition="WRITE_TRUNCATE"
    ).expand_kwargs(transform(extract()))

evp = electric_vehicle_population()

if __name__ == "__main__":
    evp.test()