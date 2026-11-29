# Джоба для определения zone_id событий.
import os
import sys
import logging

from pyspark import SparkContext, SparkConf
from pyspark.sql import SQLContext
from pyspark.sql.window import Window
import pyspark.sql.functions as F
from pyspark.sql.functions import regexp_replace
from pyspark.sql.types import DoubleType, IntegerType

os.environ['PYSPARK_PYTHON'] = '/usr/bin/python3'
os.environ['HADOOP_CONF_DIR'] = '/etc/hadoop/conf'
os.environ['YARN_CONF_DIR'] = '/etc/hadoop/conf'

log = logging.getLogger(__name__)   

def main():

    date = sys.argv[1] # Дата партиции
    geo_cities_path = sys.argv[2] # Путь к справочнику городов
    base_input_path = sys.argv[3] # Путь откуда читаем
    base_output_path = sys.argv[4] # Путь куда записываем

    conf = SparkConf().setAppName(f"EventsGeoPartitioningJob-{date}")
    sc = SparkContext(conf=conf)
    sql = SQLContext(sc)

    try:
    
        # Радиус Земли
        r = 6371

        log.info(f"Adding zone_id to events data...")

        # Загрузим события с геоданными за дату
        df_events = sql.read.parquet(f'{base_input_path}/date={date}')\
                        .withColumnRenamed("lat","lat_1")\
                        .withColumnRenamed("lon","lng_1")\
                        .withColumn("event_id", F.monotonically_increasing_id())

        # Загрузим справочник городов
        df_geo = sql.read.option("header",True)\
                    .option("delimiter",";")\
                    .csv(geo_cities_path)

        df_geo = df_geo.withColumn("lat",regexp_replace(F.col('lat'), ',', '.'))\
                        .withColumn("lat",F.col('lat').cast(DoubleType()))\
                        .withColumn("lng",regexp_replace(F.col('lng'), ',', '.'))\
                        .withColumn("lng",F.col('lng').cast(DoubleType()))\
                        .withColumnRenamed("lat","lat_2")\
                        .withColumnRenamed("lng","lng_2")\
                        .withColumn("id",F.col('id').cast(IntegerType()))\
                        .withColumnRenamed("id","zone_id")\
                        .drop("city","timezone")
                        
        # Для каждого события вычислим zone_id
        df_result = df_events.crossJoin(df_geo)\
                        .withColumn("distance",
                                            2*F.lit(r)*F.asin(
                                                F.sqrt(
                                                        F.pow(F.sin((F.col('lat_2') - F.col('lat_1'))/F.lit(2)),2) +
                                                        F.cos(F.col('lat_1'))*F.cos(F.col('lat_2'))
                                                        *F.pow(F.sin((F.col('lng_2') - F.col('lng_1'))/F.lit(2)),2)
                                                )
                                            )
                                        )\
                        .withColumn("rank", F.row_number().over(Window.partitionBy("event_id")\
                        .orderBy(F.asc_nulls_last("distance"))))\
                        .where("rank = 1")\
                        .drop("event_id","lat_2","lng_2","distance","rank")\
                        .withColumnRenamed("lat_1","lat")\
                        .withColumnRenamed("lng_1","lon")

        # Записываем датафрейм в новое место
        df_result\
            .write\
            .mode('overwrite')\
            .partitionBy('event_type')\
            .format('parquet')\
            .save(f'{base_output_path}/date={date}')
            
        result_count = df_result.count()
            
        log.info(f"Successfully saved {result_count} records to {base_output_path}.")

    except Exception as e:
        log.error(f"Error: {str(e)}")
        sys.exit(1)

if __name__ == "__main__":
        main()