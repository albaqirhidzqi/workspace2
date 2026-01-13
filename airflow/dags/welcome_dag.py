from __future__ import annotations
import pendulum
from datetime import datetime
from airflow import DAG

# ✅ gunakan provider standard
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.bash import BashOperator

# ✅ Airbyte tetap sama
from airflow.providers.airbyte.operators.airbyte import AirbyteTriggerSyncOperator

# ✅ MySQL hook tetap sama
from airflow.providers.mysql.hooks.mysql import MySqlHook

# ✅ EmailOperator pindah ke provider smtp
from airflow.providers.smtp.operators.smtp import EmailOperator

# --- PENGATURAN AWAL ---
START_DATE_DEFAULT = pendulum.now('Asia/Jakarta').subtract(days=1)

try:
    from perhitungan_persegi import hitung_persegi 
except ImportError:
    def hitung_persegi():
        print("hitung_persegi task berjalan (memerlukan file eksternal)")
        return {"area": 100}

# --- FUNGSI DENGAN PERBAIKAN BACKFILL ---

def print_welcome():
    print('Welcome to Airflow!')

def print_date(execution_date: str):
    # FIX: Menerima dan menggunakan Logical Date
    print(f'Logical Date Airflow adalah {execution_date}')

def print_lingkaran(execution_date: str):
    # FIX KRUSIAL: Menerima Logical Date, bukan datetime.today()
    day = pendulum.parse(execution_date).day
    
    number = int(day)
    luas_lingkaran = 3.14 * (number ** 2)
    keliling_lingkaran = 2 * 3.14 * number
    
    print(f"--- Logical Date: {execution_date} ---")
    print(f"Luas lingkaran dengan jari-jari {number} adalah {luas_lingkaran}")
    
    return {
        "radius": number,
        "luas": luas_lingkaran,
        "keliling": keliling_lingkaran,
        "execution_date": execution_date
    }

# FIX: Fungsi ini HARUS menerima execution_date
def save_to_mysql(execution_date: str, **kwargs):
    """Saves calculated circle properties to a MySQL database."""
    ti = kwargs['ti']
    result = ti.xcom_pull(task_ids='print_lingkaran')
    
    if result is None:
        print("Data calculation task did not return any data. Skipping database insertion.")
        return
    
    try:
        mysql_hook = MySqlHook(mysql_conn_id='my_database')
        
        # FIX: Query INSERT diubah untuk mencatat execution_date
        insert_sql = """
        INSERT INTO circle_data (radius, area, circumference, execution_date, created_at)
        VALUES (%s, %s, %s, %s, NOW())
        """
        
        # FIX: Meneruskan execution_date ke SQL
        mysql_hook.run(
            insert_sql, 
            parameters=(result['radius'], result['luas'], result['keliling'], execution_date)
        )
        print("Data berhasil disimpan di MySQL.")
        
    except Exception as e:
        print(f"An error occurred while saving to MySQL: {e}")
        raise 


# --- DEFINISI DAG ---
with DAG(
    dag_id='welcome_dag',
    default_args={'owner': 'airflow', 'start_date': START_DATE_DEFAULT}, 
    schedule='0 03 * * *',
    start_date=pendulum.datetime(2023, 1, 1, tz="Asia/Jakarta"),
    catchup=False,
    tags=['backfill_fix', 'data']
) as dag:

    print_welcome_task = PythonOperator(
        task_id='print_welcome',
        python_callable=print_welcome,
    )

    print_date_task = PythonOperator(
        task_id='print_date',
        python_callable=print_date,
        op_kwargs={'execution_date': '{{ ds }}'}, # FIX: Meneruskan Logical Date
    )

    print_lingkaran_task = PythonOperator(
        task_id='print_lingkaran',
        python_callable=print_lingkaran,
        op_kwargs={'execution_date': '{{ ds }}'}, # FIX: Meneruskan Logical Date
    )

    save_to_mysql_task = PythonOperator(
        task_id='save_to_mysql',
        python_callable=save_to_mysql,
        # FIX KRUSIAL: Meneruskan Logical Date ke parameter 'execution_date' di fungsi
        op_kwargs={'execution_date': '{{ ds }}'}, 
        # provide_context=True DIHAPUS
    )

    print_message_task = BashOperator(
        task_id='print_message',
        bash_command='echo "Pipeline untuk tanggal {{ ds }} telah dimulai." && echo "SUCCESS"',
    )

    hitung_persegi_task = PythonOperator(
        task_id='hitung_persegi',
        python_callable=hitung_persegi,
    )

    airbyte_sync_task = AirbyteTriggerSyncOperator(
        task_id='trigger_airbyte_sync',
        airbyte_conn_id='airbyte_connection', 
        connection_id='246a0c1d-7c21-4707-a210-0ed12b5f35bb' 
    )

    dbt_debug = BashOperator(
        task_id="dbt_debug",
        bash_command="dbt debug --project-dir /opt/airflow/dags/dbt_project/exp_dbt --profiles-dir /opt/airflow/dags/dbt_project/exp_dbt",
    )

    dbt_run = BashOperator(
    task_id="dbt_run_models",
    bash_command="dbt run --project-dir /opt/airflow/dags/dbt_project/exp_dbt \
    --profiles-dir /opt/airflow/dags/dbt_project/exp_dbt \
    --vars '{\"logical_date\": \"{{ ds }}\"}'",
    )

    dbt_test = BashOperator(
        task_id="dbt_test_models",
        bash_command="dbt test --project-dir /opt/airflow/dags/dbt_project/exp_dbt --profiles-dir /opt/airflow/dags/dbt_project/exp_dbt",
    )


    # --- URUTAN TASK (DEPENDENSI) ---
    (
        print_welcome_task 
        >> print_date_task 
        >> print_lingkaran_task 
        >> save_to_mysql_task 
        >> print_message_task 
        >> hitung_persegi_task 
        >> airbyte_sync_task 
        >> dbt_debug 
        >> dbt_run 
        >> dbt_test
    )