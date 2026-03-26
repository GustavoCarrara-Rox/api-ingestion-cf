# 1. Standard library imports (Python built-ins)
import logging
import os
from datetime import datetime as dt
from urllib.parse import quote_plus

# 2. Third-party imports
from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker, Session

# 3. Local application/library specific imports
from processes.utils import get_secret


def connection_mysql() -> Session:

    MYSQL_DATABASE_USER = get_secret("mysql-ingestion-test-db-username")
    MYSQL_DATABASE_PASSWORD = quote_plus(get_secret("mysql-ingestion-test-db-password"))
    MYSQL_DATABASE_HOST = get_secret("mysql-ingestion-test-db-server-id")
    MYSQL_DATABASE_NAME = get_secret("mysql-ingestion-test-db-name")

    try:
        engine_mysql = create_engine(
            f'mysql+pymysql://{MYSQL_DATABASE_USER}:{MYSQL_DATABASE_PASSWORD}@{MYSQL_DATABASE_HOST}/{MYSQL_DATABASE_NAME}'
        )

        local_session = sessionmaker(bind=engine_mysql)
        session = local_session()
    
    except Exception as e:
        raise Exception(f"Failed to connect to mysql: {e}")
    logging.info(f"Successfully connected to MySQL instance")   
    return session


def insert_monitoring_events(operation: str, table: str, table_id: int, status: str, session: Session, rows: int = None) -> str: 
    today = dt.now()
    event = f"{operation} ON TABLE {table}"

    try:
        # Adicionamos "RETURNING id" (ou o nome da sua chave primária)
        query = text("""
            INSERT INTO public.monitoring_events (codigo_tabela, event, linhas_afetadas, status, event_datetime,) 
            VALUES (:codigo_tabela, :event, :linhas_afetadas, :status, :today) 
            RETURNING id_monitoring
        """)
        
        monitoring_data = {'codigo_tabela': table_id, 'event': event, 'linhas_afetadas': rows, 'status': status, 'today': today}
        
        result = session.execute(query, monitoring_data)
        inserted_id = result.scalar() 
        
        session.commit()
        return str(inserted_id)
    except Exception as e:
        logging.error(f"Error logging monitoring event: {e}")
        session.rollback()
        raise