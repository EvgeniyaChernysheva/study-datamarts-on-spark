# Джоба для сбора витрины для рекомендации друзей
import os
import sys
import logging


from pyspark import SparkContext, SparkConf
from pyspark.sql import SQLContext
import pyspark.sql.functions as F
from pyspark.sql.window import Window
from pyspark.sql.functions import regexp_replace
from pyspark.sql.types import LongType


os.environ['PYSPARK_PYTHON'] = '/usr/bin/python3'
os.environ['HADOOP_CONF_DIR'] = '/etc/hadoop/conf'
os.environ['YARN_CONF_DIR'] = '/etc/hadoop/conf'

log = logging.getLogger(__name__)   

def main():

    date = sys.argv[1] # Дата расчета
    geo_cities_path = sys.argv[2] # Путь к справочнику городов
    base_input_path = sys.argv[3] # Путь откуда читаем
    base_output_path = sys.argv[4] # Путь куда записываем

    conf = SparkConf().setAppName(f"RecommendedFriendsJob-{date}")
    sc = SparkContext(conf=conf)
    sql = SQLContext(sc)
    
    try:

        # Радиус Земли
        r = 6371

        log.info(f"Processing recommended_friends datamart on {date}...")

        # Загрузим события
        df_events = sql.read\
                            .option("basePath", base_input_path)\
                            .parquet(base_input_path)
                            
        # Загрузим справочник городов
        df_geo = sql.read.option("header",True)\
                        .option("delimiter",";")\
                        .csv(geo_cities_path)\
                        .withColumnRenamed("id","zone_id")\
                        .drop("lat","lng")

        # Окно для выявления последних событий
        window1 = Window.partitionBy(
                        F.col("user_id"),
                    )\
                    .orderBy(
                        F.col("time_utc").desc()  
                    )

        # Вычислим координаты последних событий для пользователей
        df_events_last = df_events\
                            .filter("lat is not null")\
                            .select(
                                F.coalesce(F.col("event.datetime"),
                                        F.col("event.message_ts")
                                        ).alias("time_utc"),
                                F.coalesce(F.col("event.reaction_from").cast(LongType()),
                                        F.col("event.user").cast(LongType()),
                                        F.col("event.message_from")
                                        ).alias("user_id"),
                                F.col("lat"),
                                F.col("lon"),
                                F.col("zone_id")
                            )\
                            .withColumn("rn",F.row_number().over(window1))\
                            .filter("rn = 1")\
                            .drop("rn")

        df_events_last1 = df_events_last\
                            .withColumnRenamed("time_utc","time_utc1")\
                            .withColumnRenamed("user_id","user_id1")\
                            .withColumnRenamed("lat","lat1")\
                            .withColumnRenamed("lon","lon1")\
                            .withColumnRenamed("zone_id","zone_id1")

        df_events_last2 = df_events_last\
                            .withColumnRenamed("time_utc","time_utc2")\
                            .withColumnRenamed("user_id","user_id2")\
                            .withColumnRenamed("lat","lat2")\
                            .withColumnRenamed("lon","lon2")\
                            .withColumnRenamed("zone_id","zone_id2")

        # Вычисляем пользователей, расстояние между которыми меньше километра
        df_events_users = df_events_last1.crossJoin(df_events_last2)\
                            .filter("zone_id1 == zone_id2 and user_id1 < user_id2")\
                            .withColumn("distance",
                                                    2*F.lit(r)*F.asin(
                                                        F.sqrt(
                                                                F.pow(F.sin((F.col('lat2') - F.col('lat1'))/F.lit(2)),2) +
                                                                F.cos(F.col('lat1'))*F.cos(F.col('lat2'))
                                                                *F.pow(F.sin((F.col('lon2') - F.col('lon1'))/F.lit(2)),2)
                                                        )
                                                    )
                                        )\
                            .filter("distance < 1")\
                            .withColumn("time_utc",F.greatest(F.col("time_utc1"),F.col("time_utc2")))\
                            .drop("lat1","lat2","lon1","lon2","time_utc1","time_utc2","zone_id2","distance")\
                            .withColumnRenamed("zone_id1","zone_id")\
                            .withColumnRenamed("user_id1","user_left")\
                            .withColumnRenamed("user_id2","user_right")

        # Выберем сообщения от пользователя к пользователю для исключения
        df_messages = df_events\
                            .where("event_type='message'")\
                            .filter("event.message_to is not null")\
                            .select(F.least("event.message_from","event.message_to").alias("user_left"),                            
                                    F.greatest("event.message_from","event.message_to").alias("user_right")
                                )\
                            .distinct()

        # Выявим пользователей, не переписывавшихся между собой
        df_users_nomsg = df_events_users\
                                .join(df_messages,["user_left","user_right"],"anti")



        # Выберем пользователей, подписанных на одни каналы
        df_sub_left = df_events\
                            .where("event_type='subscription'")\
                            .select(
                                    F.col("event.subscription_channel").alias("channel_id"),
                                    F.col("event.user").cast(LongType()).alias("user_left")
                                )\
                            .distinct()

        df_sub_right = df_sub_left\
                            .withColumnRenamed("user_left","user_right")

        df_sub_users = df_sub_left\
                            .join(df_sub_right,"channel_id","full_outer")\
                            .filter("user_left < user_right")\
                            .drop("channel_id")
                            

        # Выявим целевую аудиторию для рекомендаций
        df_sub_users_nomsg = df_sub_users\
                                .join(df_users_nomsg.hint("broadcast"),["user_left","user_right"],"inner")\
                                .select(
                                        F.col("user_left"),
                                        F.col("user_right"),
                                        F.col("zone_id"),
                                        F.col("time_utc")
                                        )\
                                .distinct()

        # Добавим в витрину местное время
        df_result = df_sub_users_nomsg.join(df_geo,"zone_id","inner")\
                        .withColumn("local_time",F.from_utc_timestamp(F.col("time_utc"),F.col('timezone')))\
                        .withColumn("processed_dttm",F.current_timestamp())\
                        .select(
                                F.col("user_left"),
                                F.col("user_right"),
                                F.col("processed_dttm"),
                                F.col("zone_id"),
                                F.col("local_time")
                            )
        
        # Записываем витрину
        df_result\
            .write\
            .mode('overwrite')\
            .format('parquet')\
            .save(f'{base_output_path}/date={date}')

        result_count = df_result.count()
        
        log.info(f"Successfully saved {result_count} records to {base_output_path}.")

    except Exception as e:
        log.error(f"Error: {str(e)}")
        sys.exit(1)

if __name__ == "__main__":
        main()