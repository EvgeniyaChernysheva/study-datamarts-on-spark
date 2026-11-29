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
depth = '90'
geo_cities_path = '/user/my_user/data/geo/analytics/cities/geo_timezones.csv'
base_input_path = '/user/my_user/data/geo/events'
base_output_path = '/user/my_user/data/geo/analytics/user_cities'

with DAG (dag_id="dag_monthly_user_cities", 
          schedule_interval="30 1 1 * *", # Запускаем ежемесячно по первым числам в 01:30 ночи
          default_args=default_args, 
          catchup=False) as dag_monthly_user_cities: 

    # Загружаем события
    spark_calculate_user_cities = SparkSubmitOperator(
                                    task_id='spark_calculate_user_cities',
                                    dag=dag_monthly_user_cities,
                                    application ='/scripts/user_cities.py' ,
                                    conn_id= 'yarn_spark',
                                    application_args = [date,
                                                        depth,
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

    spark_calculate_user_cities 