# Джоба для сбора витрины в разрезе пользователей
import os
import sys
import logging
import datetime


from pyspark import SparkContext, SparkConf
from pyspark.sql import SQLContext
import pyspark.sql.functions as F
from pyspark.sql.window import Window


os.environ['PYSPARK_PYTHON'] = '/usr/bin/python3'
os.environ['HADOOP_CONF_DIR'] = '/etc/hadoop/conf'
os.environ['YARN_CONF_DIR'] = '/etc/hadoop/conf'

log = logging.getLogger(__name__)   

# Формируем пути к партициям
def input_events_paths(date, depth, base_input_path):
    dt = datetime.datetime.strptime(date, '%Y-%m-%d')
    return [f"{base_input_path}/date={(dt - datetime.timedelta(days=x)).strftime('%Y-%m-%d')}" for x in
            range(int(depth))]

def main():

    date = sys.argv[1] # Дата партиции
    depth = sys.argv[2] # Глубина расчета в днях
    geo_cities_path = sys.argv[3] # Путь к справочнику городов
    base_input_path = sys.argv[4] # Путь откуда читаем
    base_output_path = sys.argv[5] # Путь куда записываем

    conf = SparkConf().setAppName(f"UserCitiesJob-{date}-depth{depth}")
    sc = SparkContext(conf=conf)
    sql = SQLContext(sc)
    
    try:

        log.info(f"Processing user_cities datamart on {date} {depth} days depth...")

        # Загрузим сообщения
        df_messages = sql.read\
                        .option("basePath", base_input_path)\
                        .parquet(*input_events_paths(date, depth, base_input_path))\
                        .where("event_type='message' and event.message_from is not null")\
                        .select(F.col("event.message_from").alias("user_id"),
                                F.coalesce(F.col("event.datetime"),F.col("event.message_ts")).alias("time_utc"),
                                F.col("zone_id")
                            )

        # Загрузим справочник городов
        df_geo = sql.read.option("header",True)\
                            .option("delimiter",";")\
                            .csv(geo_cities_path)\
                            .withColumnRenamed("id","zone_id")\
                            .drop("lat","lng")

        # Окно для выявления последнего сообщения
        window1 = Window.partitionBy(
                F.col("user_id")
            ).orderBy(
                F.desc("time_utc")
            )

        # Окно для выявления перемещений пользователей
        window2 = Window.partitionBy(
                F.col("user_id")
            ).orderBy(
                F.asc("time_utc")
            )

        # Окна для выявления домашнего адреса
        window3 = Window.partitionBy(
                F.col("user_id"),
                F.col("city")
            ).orderBy(
                F.asc("msg_date")
            )

        window4 = Window.partitionBy(
                F.col("user_id"),
                F.col("city"),
                
            ).orderBy(
                F.asc("rn")
            )

        # Делаем общую выборку сообщений с зонами
        df_join = df_messages.join(df_geo,"zone_id","inner")\
                        .withColumn("msg_local_time",F.from_utc_timestamp(F.col("time_utc"),F.col('timezone')))

        # Делаем выборку актуальных городов пользователей
        df_act_city = df_join\
                        .withColumn("act_city",F.first(F.col("city")).over(window1))\
                        .withColumn("local_time",F.first(F.col("msg_local_time")).over(window1))\
                        .select(F.col("user_id"),F.col("act_city"),F.col("local_time"))\
                        .distinct()

        # Делаем выборку с перемещениями пользователей
        df_relocation = df_join\
                        .select(F.col("user_id"),
                                F.col("zone_id"),
                                F.col("city"),
                                F.col("time_utc")
                            )\
                        .withColumn("prev_zone_id",F.lag("zone_id",1,-1).over(window2))\
                        .withColumn("relocation",F.when(
                                    (
                                    (F.col("zone_id") != F.col("prev_zone_id")) 
                                    & (F.col("prev_zone_id") != F.lit(-1))
                                    ), F.lit(1)                        
                                ).otherwise(F.lit(0))
                        )\
                        .drop("time_utc","zone_id","prev_zone_id")\
                        .filter("relocation = 1")\
                        .groupBy("user_id")\
                        .agg(
                            F.count("*").alias("travel_count"), 
                            F.collect_list("city").alias("travel_array")
                            )

        # Делаем выборку с домашними адресами
        df_home = df_join\
                    .withColumn("msg_date",F.to_date("time_utc"))\
                    .select(F.col("user_id"),
                            F.col("city"),
                            F.col("msg_date")
                        )\
                    .distinct()\
                    .withColumn("prev_msg_date",F.lag("msg_date",1).over(window3))\
                    .withColumn("rn",F.row_number().over(window3))\
                    .withColumn("island_id", 
                                F.sum(
                                        F.when(
                                                F.datediff(F.col("msg_date"),F.col("prev_msg_date")) == 1
                                                , F.lit(0)                        
                                            ).otherwise(F.lit(1))
                                        ).over(window4))\
                    .groupBy("user_id","city","island_id")\
                        .agg(
                            F.count("msg_date").alias("date_count")
                            )\
                    .filter("date_count >= 27")\
                    .groupBy("user_id")\
                        .agg(
                            F.first("city").alias("home_city")
                            )

        # Собираем витрину
        df_result = df_act_city.join(df_relocation,"user_id","left")\
                        .join(df_home,"user_id","left")\
                        .select(F.col("user_id"),
                                F.col("act_city"),
                                F.col("home_city"),
                                F.col("travel_count"),
                                F.col("travel_array"),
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