# Джоба для сбора витрины в разрезе зон
import os
import sys
import logging
import datetime

from pyspark import SparkContext, SparkConf
from pyspark.sql import SQLContext
import pyspark.sql.functions as F
from pyspark.sql.window import Window
from pyspark.sql.functions import regexp_replace

os.environ['PYSPARK_PYTHON'] = '/usr/bin/python3'
os.environ['HADOOP_CONF_DIR'] = '/etc/hadoop/conf'
os.environ['YARN_CONF_DIR'] = '/etc/hadoop/conf'

log = logging.getLogger(__name__) 

# Формируем пути к партициям
def input_events_paths(date, depth, base_input_path):
    # Тут вычитаем 1 день, чтобы не учитывалось начало недели
    dt = datetime.datetime.strptime(date, '%Y-%m-%d')-datetime.timedelta(days=1) 
    return [f"{base_input_path}/date={(dt - datetime.timedelta(days=x)).strftime('%Y-%m-%d')}" for x in
            range(int(depth))]


def main():

    date = sys.argv[1] # Дата партиции
    depth = sys.argv[2] # Глубина расчета в днях
    base_input_path = sys.argv[3] # Путь откуда читаем
    base_output_path = sys.argv[4] # Путь куда записываем

    conf = SparkConf().setAppName(f"ZoneEventsJob-{date}-depth{depth}")
    sc = SparkContext(conf=conf)
    sql = SQLContext(sc)
    
    try:

        log.info(f"Processing zone_events datamart on {date} {depth} days depth...")

        df_events = sql.read\
                        .option("basePath", base_input_path)\
                        .parquet(*input_events_paths(date, depth, base_input_path))
                    
        # Окно для агрегации по месяцу
        window1 = Window.partitionBy(
                        F.col("month"),
                        F.col("zone_id")
                    )

        # Окно для агрегации по первым сообщениям
        window2 = Window.partitionBy(
                        F.col("month"),
                        F.col("user_id"),
                    )\
                    .orderBy(
                        F.col("time_utc").asc()  
                    )

        # Делаем агрегацию для сообщений
        df_messages = df_events\
                            .where("event_type='message'")\
                            .select(regexp_replace(F.col("date").substr(1,7),"-","").alias("month"),
                                    F.weekofyear(F.col("date")).alias("week"),
                                    F.col("event.message_id").alias("message_id"),
                                    F.col("zone_id")
                                )\
                            .distinct()\
                            .groupBy(
                                F.col("month"),
                                F.col("week"),
                                F.col("zone_id")
                            )\
                            .agg(F.count("message_id").alias("week_message"))\
                            .withColumn("month_message",F.sum("week_message").over(window1))

        # Делаем агрегацию для реакций
        df_reactions = df_events\
                            .where("event_type='reaction'")\
                            .select(regexp_replace(F.col("date").substr(1,7),"-","").alias("month"),
                                    F.weekofyear(F.col("date")).alias("week"),
                                    F.col("event.reaction_from").alias("user_id"),
                                    F.col("event.message_id").alias("message_id"),
                                    F.col("zone_id")
                                )\
                            .distinct()\
                            .groupBy(
                                F.col("month"),
                                F.col("week"),
                                F.col("zone_id")
                            )\
                            .agg(F.count("user_id").alias("week_reaction"))\
                            .withColumn("month_reaction",F.sum("week_reaction").over(window1))

        # Делаем агрегацию для подписок
        df_subscriptions = df_events\
                            .where("event_type='subscription'")\
                            .select(regexp_replace(F.col("date").substr(1,7),"-","").alias("month"),
                                    F.weekofyear(F.col("date")).alias("week"),
                                    F.col("event.subscription_channel").alias("channel_id"),
                                    F.col("event.user").alias("user_id"),
                                    F.col("zone_id")
                                )\
                            .distinct()\
                            .groupBy(
                                F.col("month"),
                                F.col("week"),
                                F.col("zone_id")
                            )\
                            .agg(F.count("user_id").alias("week_subscription"))\
                            .withColumn("month_subscription",F.sum("week_subscription").over(window1))

        # Делаем агрегацию для пользователей
        df_users = df_events\
                        .where("event_type='message'")\
                        .select(regexp_replace(F.col("date").substr(1,7),"-","").alias("month"),
                                F.weekofyear(F.col("date")).alias("week"),
                                F.col("event.message_id").alias("message_id"),
                                F.col("event.message_from").alias("user_id"),
                                F.coalesce(F.col("event.datetime"),F.col("event.message_ts")).alias("time_utc"),
                                F.col("zone_id")
                        )\
                        .withColumn("rn",F.row_number().over(window2))\
                        .filter("rn = 1")\
                        .groupBy(
                            F.col("month"),
                            F.col("week"),
                            F.col("zone_id")
                        )\
                        .agg(F.count("user_id").alias("week_user"))\
                        .withColumn("month_user",F.sum("week_user").over(window1))

        # Собираем витрину
        df_result = df_messages\
                        .join(df_reactions, ["month","week","zone_id"], "full_outer")\
                        .join(df_subscriptions, ["month","week","zone_id"], "full_outer")\
                        .join(df_users, ["month","week","zone_id"], "full_outer")\
                        .select(
                            F.col("month"),
                            F.col("week"),
                            F.col("zone_id"),
                            F.col("week_message"),
                            F.col("week_reaction"),
                            F.col("week_subscription"),    
                            F.col("week_user"), 
                            F.col("month_message"),
                            F.col("month_reaction"),
                            F.col("month_subscription"),    
                            F.col("month_user")    
                        )\
                        .orderBy(
                            F.col("week").asc(),
                            F.col("zone_id").asc()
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