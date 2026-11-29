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
geo_cities_path = '/user/my_user/data/geo/analytics/cities/geo_timezones.csv'
base_input_path = '/user/my_user/data/geo/events'
base_output_path = '/user/my_user/data/geo/analytics/recommended_friends'

with DAG (dag_id="dag_daily_recommended_friends", 
          schedule_interval="30 2 * * *", # Запускаем ежедневно в 02:30 ночи
          default_args=default_args, 
          catchup=False) as dag_daily_recommended_friends: 

    # Загружаем события
    spark_calculate_recommended_friends = SparkSubmitOperator(
                                    task_id='spark_calculate_recommended_friends',
                                    dag=dag_daily_recommended_friends,
                                    application ='/scripts/recommended_friends.py' ,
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

    spark_calculate_recommended_friends 