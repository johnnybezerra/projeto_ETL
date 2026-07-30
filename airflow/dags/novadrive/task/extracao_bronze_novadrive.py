"""
novadrive/task/extracao_bronze_novadrive.py

Jornada Data Engineer & Analytics — Turma 03
Funções de extração PostgreSQL (NovaDrive) -> MinIO (Bronze)

Este arquivo é a versão em .py do notebook `extracao_bronze_novadrive.ipynb`.
Cada função aqui vira uma task na DAG `dag_novadrive.py`.
"""

import os
import io
import logging
import psycopg2
import pandas as pd
from minio import Minio
from datetime import datetime

logger = logging.getLogger(__name__)

# =============================================================
# Configurações — lidas das variáveis de ambiente do container
# (definidas no docker-compose.yml, vindas do .env)
# =============================================================

PG_CONFIG = {
    'host':     os.getenv('DB_HOST'),
    'port':     int(os.getenv('DB_PORT', 5432)),
    'dbname':   os.getenv('DB_NAME'),
    'user':     os.getenv('DB_USER'),
    'password': os.getenv('DB_PASSWORD'),
}

MINIO_ENDPOINT   = os.getenv('MINIO_ENDPOINT', 'http://minio:9000').replace('http://', '')
MINIO_ACCESS_KEY = os.getenv('MINIO_ACCESS_KEY')
MINIO_SECRET_KEY = os.getenv('MINIO_SECRET_KEY')
BUCKET           = os.getenv('BUCKET_NOVADRIVE', 'nova-drive')
CAMADA           = 'bronze'

TABELAS_ESTATICAS = ['veiculos', 'estados', 'cidades', 'concessionarias', 'vendedores']
TABELAS_DINAMICAS = ['clientes', 'vendas']
COLUNA_CONTROLE   = 'data_atualizacao'


# =============================================================
# Conexões
# =============================================================

def get_pg_conn():
    """Retorna uma conexão com o PostgreSQL (NovaDrive)."""
    return psycopg2.connect(**PG_CONFIG)


def get_minio_client() -> Minio:
    """Retorna um client MinIO."""
    return Minio(
        MINIO_ENDPOINT,
        access_key=MINIO_ACCESS_KEY,
        secret_key=MINIO_SECRET_KEY,
        secure=False
    )


# =============================================================
# Upload
# =============================================================

def salvar_parquet_minio(df: pd.DataFrame, object_key: str):
    """
    Converte DataFrame para Parquet e faz upload no MinIO.
    Sem criar arquivo local — tudo em memória.
    """
    client = get_minio_client()

    if not client.bucket_exists(BUCKET):
        client.make_bucket(BUCKET)
        logger.info(f'Bucket [{BUCKET}] criado!')

    buf = io.BytesIO()
    df.to_parquet(buf, index=False, engine='pyarrow')
    buf.seek(0)
    tamanho = buf.getbuffer().nbytes

    client.put_object(
        bucket_name=BUCKET,
        object_name=object_key,
        data=buf,
        length=tamanho,
        content_type='application/octet-stream'
    )

    logger.info(f'Salvo: s3://{BUCKET}/{object_key} | {len(df):,} linhas | {tamanho/1024:.1f} KB')


# =============================================================
# Carga FULL — tabelas estáticas + primeira carga das dinâmicas
# =============================================================

def carga_full(tabela: str, **context):
    """
    Extrai todos os registros da tabela e salva como Parquet na Bronze.
    Também salva o watermark inicial no XCom, para uso posterior
    pela task de carga incremental.
    """
    logger.info(f'[FULL] Iniciando extração — {tabela}')

    conn = get_pg_conn()
    try:
        df = pd.read_sql(f'SELECT * FROM {tabela}', conn)
        logger.info(f'[FULL] {tabela}: {len(df):,} registros extraídos')
        logger.info(f'[FULL] Colunas: {list(df.columns)}')

        timestamp  = datetime.now().strftime('%Y%m%d_%H%M%S')
        object_key = f'{CAMADA}/{tabela}/full/{tabela}_full_{timestamp}.parquet'

        salvar_parquet_minio(df, object_key)

        # Salva watermark inicial no XCom (usado pela carga incremental)
        if COLUNA_CONTROLE in df.columns and not df.empty:
            watermark = str(df[COLUNA_CONTROLE].max())
            logger.info(f'[FULL] Watermark inicial de {tabela}: {watermark}')

            ti = context['ti']
            ti.xcom_push(key=f'watermark_{tabela}', value=watermark)

    except Exception as e:
        logger.error(f'[FULL] Erro em {tabela}: {e}')
        raise
    finally:
        conn.close()


# =============================================================
# Carga INCREMENTAL — tabelas dinâmicas
# =============================================================

def carga_incremental(tabela: str, **context):
    """
    Extrai registros novos/alterados desde o último watermark.
    Usa > (maior que) para não reprocessar o último registro da carga anterior.

    O watermark é lido do XCom — gerado pela carga_full na primeira execução,
    ou pela própria carga_incremental nas execuções seguintes.
    """
    ti            = context['ti']
    watermark_key = f'watermark_{tabela}'

    # Busca o watermark mais recente salvo (de qualquer execução anterior)
    watermark = ti.xcom_pull(key=watermark_key, include_prior_dates=True)

    if not watermark:
        # Nunca rodou antes — usa a data de início da execução da DAG
        watermark = str(context['data_interval_start'])
        logger.info(f'[INC] Nenhum watermark anterior. Usando: {watermark}')

    logger.info(f'[INC] Carga incremental — {tabela}')
    logger.info(f'[INC] Watermark: {watermark}')

    query = f"""
        SELECT *
        FROM {tabela}
        WHERE {COLUNA_CONTROLE} > %(watermark)s
        ORDER BY {COLUNA_CONTROLE}
    """

    conn = get_pg_conn()
    try:
        df = pd.read_sql(query, conn, params={'watermark': watermark})
        logger.info(f'[INC] {tabela}: {len(df):,} registros novos encontrados')

        if df.empty:
            logger.info('[INC] Nenhum registro novo. Nada será salvo.')
            return

        agora      = datetime.now()
        timestamp  = agora.strftime('%Y%m%d_%H%M%S')
        object_key = (
            f'{CAMADA}/{tabela}/incremental/'
            f'ano={agora.year}/mes={agora.month:02d}/dia={agora.day:02d}/'
            f'{tabela}_inc_{timestamp}.parquet'
        )

        salvar_parquet_minio(df, object_key)

        # Atualiza o watermark no XCom para a próxima execução
        novo_watermark = str(df[COLUNA_CONTROLE].max())
        ti.xcom_push(key=watermark_key, value=novo_watermark)
        logger.info(f'[INC] Watermark atualizado: {watermark} -> {novo_watermark}')

    except Exception as e:
        logger.error(f'[INC] Erro em {tabela}: {e}')
        raise
    finally:
        conn.close()

