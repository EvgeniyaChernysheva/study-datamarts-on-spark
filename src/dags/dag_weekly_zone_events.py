from datetime import datetime
from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
import os

os.environ['HADOOP_CONF_DIR'] = '/etc/hadoop/conf'
os.environ['YARN_CONF_DIR'] = '/etc/hadoop/conf'
os.environ['JAVA_HOME']='/usr'
os.environ['SPARK_HOME'] ='/usr/lib/spark'
os.environ['PYTHONPATH'] ='/usr/local/lib/python3.8'
os.environ['PYSPARK_PYTHON'] = '/usr/bin/python3'

default_args = {
                'owner': 'airflow',
                'start_date': datetime(2020, 1, 1)
                }

date = '{{ ds }}'
depth = '30'
base_input_path = '/user/my_user/data/geo/events'
base_output_path = '/user/my_user/data/geo/analytics/zone_events'

with DAG (dag_id="dag_weekly_zone_events", 
          schedule_interval="0 2 * * 1", # Запускаем еженедельно в 02:00 ночи
          default_args=default_args, 
          catchup=False) as dag_weekly_zone_events: 

    # Загружаем события
    spark_calculate_zone_events = SparkSubmitOperator(
                                    task_id='spark_calculate_zone_events',
                                    dag=dag_weekly_zone_events,
                                    application ='/scripts/zone_events.py' ,
                                    conn_id= 'yarn_spark',
                                    application_args = [date,
                                                        depth,
                                                        base_input_path,
                                                        base_output_path],
                                    conf={
                                        "spark.sql.adaptive.enabled": "true",                                    
                                        "spark.dynamicAllocation.enabled": "true",
                                        "spark.dynamicAllocation.minExecutors": "2",
                                        "spark.dynamicAllocation.maxExecutors": "4"
                                        }
                                    )

    spark_calculate_zone_events 