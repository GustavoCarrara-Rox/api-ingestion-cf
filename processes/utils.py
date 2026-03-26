# 1. Standard library imports (Python built-ins)
import os
import io
import logging
from datetime import datetime as dt
import json

# 2. Third-party imports
from google.cloud import secretmanager
import google.auth
import google.auth.transport.requests
from google.cloud import storage
import polars as pl


GCP_PROJECT_ID = os.environ.get("GCP_PROJECT_ID")

BQ_TO_POLARS_TYPE_MAP = {
    # Numéricos inteiros
    "INT64": pl.Int64,
    "INTEGER": pl.Int64,
    "SMALLINT": pl.Int32,
    "BIGINT": pl.Int64,
 
    # Números com ponto flutuante
    "FLOAT64": pl.Float64,
    "FLOAT": pl.Float64,
    "DOUBLE": pl.Float64,
    "NUMERIC": pl.Decimal(38, 9),   # BigQuery NUMERIC
    "BIGNUMERIC": pl.Decimal(76, 38),  # Alta precisão
 
    # Strings e texto
    "STRING": pl.Utf8,
    "CHAR": pl.Utf8,
    "VARCHAR": pl.Utf8,
 
    # Booleanos
    "BOOL": pl.Boolean,
    "BOOLEAN": pl.Boolean,
 
    # Datas e tempos
    "DATE": pl.Date,
    "DATETIME": pl.Datetime,
    "TIME": pl.Time,
    "TIMESTAMP": pl.Datetime,   # Representa UTC
    "INTERVAL": pl.Duration("us"),  # se estiver representado como intervalo de tempo
 
    # Dados binários
    "BYTES": pl.Binary,
 
    # Estruturas complexas
    "ARRAY": pl.List,       # pode precisar de cast dinâmico (ex: pl.List(pl.Utf8))
    "STRUCT": pl.Struct,    # mapeamento direto, mas geralmente mantido como Dict/Struct
    "GEOGRAPHY": pl.Utf8,   # pode converter para WKT/WKB string
    "JSON": pl.Utf8,        # mantém JSON como string — parse opcional depois
}

def get_secret(secret_id: str, project_id: str = GCP_PROJECT_ID) -> str:
    try:
        client = secretmanager.SecretManagerServiceClient()
        name = f"projects/{project_id}/secrets/{secret_id}/versions/latest"
        response = client.access_secret_version(name=name)
        return response.payload.data.decode("UTF-8")
    except Exception as e:
        logging.error(f"Error accessing secret '{secret_id}': {e}")
        raise

def upload_to_bucket(bucket_name, source_file_name, destination_blob_name):
    try:
        storage_client = storage.Client()
        bucket = storage_client.bucket(bucket_name)
        blob = bucket.blob(destination_blob_name)

        # Faz o upload do arquivo local
        blob.upload_from_filename(source_file_name)

        logging.info(f"File {source_file_name} was uploaded sucessfully to path {destination_blob_name}")
    except Exception as e:
        print(f"Error uploading file: {e}")
          
def upload_string_to_bucket(bucket_name, content, destination_blob_name):
    """Faz o upload de uma string diretamente para o bucket como um arquivo."""
    try:
        storage_client = storage.Client()
        bucket = storage_client.bucket(bucket_name)
        blob = bucket.blob(destination_blob_name)

        # Faz o upload da string especificando o tipo de conteúdo como JSON
        blob.upload_from_string(
            data=content,
            content_type='application/json'
        )

        logging.info(f"Schema JSON enviado com sucesso para gs://{bucket_name}/{destination_blob_name}")
    except Exception as e:
        logging.error(f"Erro ao fazer upload do schema: {e}")

def upload_polars_to_parquet(df: pl.DataFrame, bucket_name: str, destination_blob_name: str):
    """
    Converte um DataFrame Polars para Parquet em memória e envia para o GCS.
    """
    try:
        buffer = io.BytesIO()
        df.write_parquet(buffer)
        buffer.seek(0)

        storage_client = storage.Client()
        bucket = storage_client.bucket(bucket_name)
        blob = bucket.blob(destination_blob_name)

        # upload_from_file aceita o buffer de bytes
        blob.upload_from_file(buffer, content_type='application/octet-stream')

        print(f"DataFrame salvo com sucesso em gs://{bucket_name}/{destination_blob_name}")
        return True
    except Exception as e:
        print(f"Erro ao salvar parquet no bucket: {e}")
        return False

def map_schema(df: pl.DataFrame, table_name: str) -> str:
    """
    Recebe um DataFrame Polars e retorna um JSON com o de-para 
    das colunas e seus respectivos tipos no BigQuery.
    Exemplo: {"id": "INT64", "data_nascimento": "DATE"}
    """
    logging.info("Exporting schema json file for table %s", table_name)
    schema_dict = {}
    
    for col_name, dtype in df.schema.items():
        base_type = dtype.base_type()
        
        # Faz o match no dicionário. 
        bq_type = BQ_TO_POLARS_TYPE_MAP.get(base_type, "STRING")
        schema_dict[col_name] = bq_type
        
    return json.dumps(schema_dict, indent=4)


def reoder_cols(df: pl.DataFrame, table_name: str) -> pl.DataFrame:
    logging.info("Reordering columns in data for table: %s", table_name)
    cols_order = sorted(df.columns)
    return df.select(cols_order)

def create_sys_cols(df: pl.DataFrame, table_name: str, ingestion_timestamp: dt, batch_id: str) -> pl.DataFrame:
    logging.info("Adding systemic columns in data for table: %s", table_name)
    
    df = df.with_columns(
        [
            pl.lit(batch_id).cast(pl.Utf8).alias("batch_id"),
            pl.lit(ingestion_timestamp).cast(pl.Datetime).alias("ingestion_timestamp"),
            
        ]
    )
    return df

def stringnify_columns(df: pl.DataFrame, table_name: str) -> pl.DataFrame:
    """
    Converts all columns to string
    """
    logging.info("Converting columns to string for table: %s", table_name)
    df = df.with_columns([
        pl.col(col).cast(pl.Utf8).alias(col)
        for col in df.columns
    ])
    return df

def check_table_exists(client, dataset_id, table_id) -> bool:
    """check if table exists in dataset"""
    table_ref = client.dataset(dataset_id).table(table_id)
    try:
        client.get_table(table_ref)
        return True
    except:
        return False
