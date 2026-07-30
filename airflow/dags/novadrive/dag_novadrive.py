"""
novadrive/dag_novadrive.py

Jornada Data Engineer & Analytics — Turma 03
DAG: NovaDrive — Extração Bronze

Orquestra a extração do PostgreSQL (NovaDrive) para o MinIO (camada Bronze):
  1. Carga full das tabelas estáticas e primeira carga das dinâmicas
  2. Carga incremental das tabelas dinâmicas (clientes, vendas)

As tasks estão organizadas em task/extracao_bronze.py.
As etapas de Silver e Gold serão adicionadas nesta mesma DAG nas próximas aulas.
"""

from datetime import timedelta

from airflow.decorators import dag
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago
from airflow.utils.task_group import TaskGroup

from novadrive.task.extracao_bronze_novadrive import (
    carga_full,
    carga_incremental,
    TABELAS_ESTATICAS,
    TABELAS_DINAMICAS,
)

default_args = {
    'owner'           : 'johnny_ricardo',
    'depends_on_past' : False,
    'start_date'      : days_ago(1),
    'email_on_failure': False,
    'email_on_retry'  : False,
    'retries'         : 1,
    'retry_delay'     : timedelta(minutes=5),
}


@dag(
    dag_id='dag_novadrive',
    default_args=default_args,
    description='JDEA Turma 03 — NovaDrive: extração Bronze (full + incremental)',
    schedule_interval=None,  # ATIVIDADE: definir o schedule_interval ideal
    catchup=False,
    tags=['novadrive', 'bronze', 'extracao'],
)
def dag_novadrive():

    # -----------------------------------------------------------
    # Etapa 1: Bronze
    # -----------------------------------------------------------
    with TaskGroup('bronze', tooltip='Extração PostgreSQL -> MinIO (Bronze)') as grp_bronze:

        with TaskGroup('full', tooltip='Carga full das tabelas estáticas e primeira carga das dinâmicas') as grp_full:
            for tabela in TABELAS_ESTATICAS + TABELAS_DINAMICAS:
                PythonOperator(
                    task_id=f'full_{tabela}',
                    python_callable=carga_full,
                    op_args=[tabela],
                )

        with TaskGroup('incremental', tooltip='Carga incremental das tabelas dinâmicas') as grp_incremental:
            for tabela in TABELAS_DINAMICAS:
                PythonOperator(
                    task_id=f'incremental_{tabela}',
                    python_callable=carga_incremental,
                    op_args=[tabela],
                )

        # criar uma taskgroup da silver e uma para gold

        # A incremental só roda depois que a full de todas as tabelas terminar
        grp_full >> grp_incremental

    # -----------------------------------------------------------
    # Próximas etapas desta mesma DAG (adicionar nas próximas aulas):
    #
    # with TaskGroup('silver', ...) as grp_silver:
    #     ...
    #
    # with TaskGroup('gold', ...) as grp_gold:
    #     ...
    #
    # grp_bronze >> grp_silver >> grp_gold
    # -----------------------------------------------------------


dag_novadrive()
