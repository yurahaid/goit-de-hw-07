from airflow import DAG
from datetime import datetime
from airflow.sensors.sql import SqlSensor
from airflow.operators.mysql_operator import MySqlOperator
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.utils.trigger_rule import TriggerRule as tr
from airflow.utils.state import State
import random
import time

# Функція для примусового встановлення статусу DAG як успішного
def mark_dag_success(ti, **kwargs):
    dag_run = kwargs['dag_run']
    dag_run.set_state(State.SUCCESS)

def delay():
    time.sleep(5)

def pick_medal():
    return random.choice(['Bronze', 'Silver', 'Gold'])

def pick_medal_task_f(ti):
    medal = ti.xcom_pull(task_ids='pick_medal')

    return f"calc_{medal}"

# Аргументи за замовчуванням для DAG
default_args = {
    'owner': 'airflow',
    'start_date': datetime(2024, 8, 4, 0, 0),
}

# Назва з'єднання з базою даних MySQL
connection_name = "goit_mysql_db_yurii_haid"

# Визначення DAG
with DAG(
        'yurii_haid_hw7',
        default_args=default_args,
        schedule_interval=None,  #
        catchup=False,
        tags=["yurii_haid"]
) as dag:
    create_table = MySqlOperator(
        task_id='create_table',
        mysql_conn_id=connection_name,
        sql="""
            CREATE TABLE IF NOT EXISTS olympic_dataset.yurii_haid_hw_7 (
                    id         int auto_increment primary key,
                    medal_type text      null,
                    count      int       null,
                    created_at timestamp null
                );
            """
    )

    pick_medal = PythonOperator(
        task_id='pick_medal',
        python_callable=pick_medal
    )



    pick_medal_task = BranchPythonOperator(
        task_id='pick_medal_task',
        python_callable=pick_medal_task_f
    )


    calc_Bronze = MySqlOperator(
        task_id='calc_Bronze',
        mysql_conn_id=connection_name,
        sql="""
            INSERT INTO olympic_dataset.yurii_haid_hw_7 (medal_type, count, created_at)
            SELECT 'Bronze', COUNT(*), NOW()
            FROM olympic_dataset.athlete_event_results 
            WHERE medal = 'Bronze';
        """,
    )

    calc_Silver = MySqlOperator(
        task_id='calc_Silver',
        mysql_conn_id=connection_name,
        sql="""
            INSERT INTO olympic_dataset.yurii_haid_hw_7 (medal_type, count, created_at)
            SELECT 'Silver', COUNT(*), NOW()
            FROM olympic_dataset.athlete_event_results
            WHERE medal = 'Silver';
        """,
    )

    calc_Gold = MySqlOperator(
        task_id='calc_Gold',
        mysql_conn_id=connection_name,
        sql="""
            INSERT INTO olympic_dataset.yurii_haid_hw_7 (medal_type, count, created_at)
            SELECT 'Gold', COUNT(*), NOW() 
            FROM olympic_dataset.athlete_event_results
            WHERE medal = 'Gold';
        """,
    )

    generate_delay = PythonOperator(
        task_id='generate_delay',
        python_callable=delay,
        trigger_rule=tr.ONE_SUCCESS
    )

    check_for_correctness = SqlSensor(
        task_id='check_for_correctness',
        conn_id=connection_name,
        sql="""
            SELECT COUNT(id) 
            FROM olympic_dataset.yurii_haid_hw_7
            WHERE created_at >= NOW() - INTERVAL 30 SECOND;
        """,
        mode="poke",
        poke_interval=10,
        timeout=30
    )

    create_table >> pick_medal >> pick_medal_task >> [calc_Bronze, calc_Silver, calc_Gold] >> generate_delay >> check_for_correctness