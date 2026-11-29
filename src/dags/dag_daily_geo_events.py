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
                'start_date':datetime(2020, 1, 1)
                }

date = '{{ ds }}'
geo_cities_path = '/user/my_user/data/geo/analytics/cities/geo_timezones.csv'
base_input_path = '/user/master/data/geo/events'
base_output_path = '/user/my_user/data/geo/events'

with DAG (dag_id="dag_daily_geo_events", 
          schedule_interval="0 1 * * *", # Запускаем ежедневно в 01:00 ночи.
          default_args=default_args, 
          catchup=False) as dag_daily_geo_events: 

    # Загружаем события
    spark_copy_geo_events = SparkSubmitOperator(
                                task_id='spark_copy_geo_events',
                                dag=dag_daily_geo_events,
                                application ='/scripts/ds_with_zone_id.py' ,
                                conn_id= 'yarn_spark',
                                application_args = [date,
                                                    geo_cities_path,
                                                    base_input_path,
                                                    base_output_path],
                                conf={
                                    "spark.sql.adaptive.enabled": "true",                                    
                                    "spark.dynamicAllocation.enabled": "true",
                                    "spark.dynamicAllocation.minExecutors": "2",
                                    "spark.dynamicAllocation.maxExecutors": "4"
                                    }
                                )

    spark_copy_geo_events 