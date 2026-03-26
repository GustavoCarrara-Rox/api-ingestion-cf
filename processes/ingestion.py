
# 1. Standard library imports (Python built-ins)
from datetime import datetime as dt
import importlib
import logging
import os
import re

# 2. Third-party imports
from google.cloud import bigquery
from sqlalchemy import text

# 3. Local application/library specific imports
from processes.utils import create_sys_cols, reoder_cols, map_schema, stringnify_columns, upload_string_to_bucket, upload_polars_to_parquet, check_table_exists
from processes.connections import insert_monitoring_events, connection_mysql

GCP_PROJECT_ID = os.environ.get("GCP_PROJECT_ID")
projeto_regiao = os.environ.get("PROJETO_REGIAO")
bigquery_svc = os.environ.get("BIGQUERY_SVC")
PARTITION_FIELD = os.environ.get("PARTITION_FIELD","ingestion_timestamp")
periodicidade_minutos = os.environ.get("PERIODICIDADE_MINUTOS")



LANDING_BUCKET = os.environ.get("LANDING_BUCKET")
BRONZE_BUCKET = os.environ.get("BRONZE_BUCKET")

bq_client = bigquery.Client()

def create_external_table(dataset_id: str, table_id: str, bucket_uri: str, project_id: str = GCP_PROJECT_ID) -> bool:
    """Cria uma tabela externa no BigQuery apontando para o arquivo no GCS."""

    client = bigquery.Client(project=project_id)
    table_id = f"{project_id}.{dataset_id}.{table_id}"

    external_config = bigquery.ExternalConfig("PARQUET")
    external_config.source_uris = [bucket_uri]

    table = bigquery.Table(table_id)
    table.external_data_configuration = external_config

    try:
        client.create_table(table, exists_ok=True)
        logging.info(f"Tabela externa '{table_id}' criada com sucesso.")
    except Exception as e:
        logging.error(f"Erro ao criar tabela externa '{table_id}': {e}")
        raise


def data_ingestion(code: str, system: str, base_url: str, endpoint: str, load_type: str, table_pk: str, ingestion_timestamp: dt, batch_id: str) -> bool:
    table_id = re.sub(r'[{}]', '', endpoint.strip('/'))
    table_id = re.sub(r'[^a-zA-Z0-9]+', '_', table_id)
    table_id = f"{system}_{table_id}"
    
    bucket_land  = "grupo-pereira-vuon-landing/" + system.lower() + "/" + table_id
    bucket_bronze = "grupo-pereira-vuon-bronze/" + system.lower() + "/" + table_id
    
    land_dataset_id = f"LANDING_{system.upper()}"
    bronze_dataset_id = f"BRONZE_{system.upper()}"
    silver_dataset_id = f"SILVER_{system.upper()}"
    
    try:
        logging.info("Ingesting data to table: %s", table_id)
        
        module = importlib.import_module(f"processes.APIs.{system.lower()}")
        extract_data = getattr(module, "extract_data")
        
        df = extract_data(base_url, endpoint, load_type)
        
        if df.shape[0] == 0:
            logging.warning("No data to process for table: %s", table_id)
            return {table_id: 0}
        
        row_count = df.height
        
        #Ordena as colunas da tabela em ordem alfabética
        df = reoder_cols(df, table_id)
        
        #Salva as colunas da tableas em uma lista
        column_names_list = sorted(df.columns)
        column_names_str = ",".join(column_names_list)
        
        #Gera um json para mapear o schema da tabela
        schema = map_schema(df, table_id)
        
        schema_load_path = f"schemas/{system}/{table_id}_schema.json"
        
        #Carrega o schema no bucket
        upload_string_to_bucket(
            LANDING_BUCKET,
            schema,
            schema_load_path
        )
        
        df = stringnify_columns(df, table_id)
        df = create_sys_cols(df, table_id, ingestion_timestamp, batch_id)
        
        
        try:
            logging.info("Loading parquet file into bucket for table: %s", table_id)
            parquet_load_path = f"land/{system}/{table_id}/{table_id}.parquet"
            upload_polars_to_parquet(df, LANDING_BUCKET, parquet_load_path)
            insert_monitoring_events('LOAD INTO BUCKET', f'{land_dataset_id}.{table_id}', code, 'OK', control_session, row_count)
        except Exception as e:
            logging.error(f"Error loading parquet file into bucket {LANDING_BUCKET} for table {table_id}. Error: {e}")
            insert_monitoring_events('LOAD INTO BUCKET', f'{land_dataset_id}.{table_id}', code, 'ERROR', control_session)
            raise e
        
        
        try:
            land_table = check_table_exists(bq_client, land_dataset_id, table_id)           
            if not land_table:
                logging.info("Creating external table: %s", table_id)
                bucket_uri = f"gs://{LANDING_BUCKET}/{parquet_load_path}"
                target = f"{GCP_PROJECT_ID}.{land_dataset_id}_{table_id}"
                create_external_table(land_dataset_id, table_id, bucket_uri)
                insert_monitoring_events('CREATE TABLE', f'{land_dataset_id}.{table_id}', code, 'OK', control_session)
            else:
                logging.info("Tables already exists.: %s", table_id)
        except Exception as e:
            logging.error(f"Error creating table {table_id} into {land_dataset_id} dataset. Error: {e}")
            insert_monitoring_events('CREATE TABLE', f'{land_dataset_id}.{table_id}', code, 'ERROR', control_session)
            raise e
        
        # Updating control table with the ingestion metadata
        try:
            control_session = connection_mysql()
            logging.info(f"Updating table controle with table id {table_id}.")
            update_query = text("UPDATE controle SET dt_carga_ini=now(), dt_carga_fim=now(), bucket_land=:bucket_land, bucket_bronze=:bucket_bronze, bigquery_dataset_land=:bigquery_dataset_land, bigquery_dataset_bronze=:bigquery_dataset_bronze, bigquery_dataset_silver=:bigquery_dataset_silver , tabela_colunas_origem=:tabela_colunas_origem, bigquery_partition='ingestion_timestamp', bigquery_clustered=:tabela_origem_pk, tipo_carga=:tipo_carga, projeto_regiao=:projeto_regiao, bigquery_svc=:bigquery_svc, projeto=:projeto WHERE codigo=:codigo_tabela ")
            update_data = {'codigo_tabela': code,  'bucket_land': bucket_land, 'bucket_bronze': bucket_bronze, 'bigquery_dataset_land': land_dataset_id, 'bigquery_dataset_bronze': bronze_dataset_id, 'bigquery_dataset_silver': silver_dataset_id, 'tabela_colunas_origem': column_names_str , 'projeto_regiao':projeto_regiao, 'tabela_origem_pk': table_pk, 'periodicidade_minutos':periodicidade_minutos, 'bigquery_svc':bigquery_svc, 'projeto':GCP_PROJECT_ID}
            control_session.execute(update_query, update_data)
            control_session.commit()
            logging.info(f"Successfulyy updated table controle with table id {table_id}.")

            insert_monitoring_events('UPDATE', 'controle', code, 'OK', control_session)
        except Exception as e:
            logging.error(f"Error updating table {table_id} with table id {table_id}. Error: {e}")
            insert_monitoring_events('UPDATE', 'controle', code, 'ERROR', control_session)
            raise e
        
        
        logging.info("%s rows inserted on %s", row_count, target)
        return {table_id: row_count}
        
    except Exception as erro:
        logging.exception(f"Error ingesting data to table {table_id}: {erro}")
        return {table_id: None}