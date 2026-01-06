from pyspark.sql import DataFrame
from pyspark.sql.functions import window , col

#Xác định thời điểm github hoạt đônng mạnh nhất
def agg_activity_by_hour(df : DataFrame) -> DataFrame:
    df = (
        df.withWatermark("created_at","10 minutes")
        .groupBy("event_date","event_hour")
        .count()
        .withColumnRenamed("count","total_events")
    )
    return df

#repo đang hot theo thời gian thực
def agg_hot_repo(df : DataFrame) -> DataFrame:
    df= (
        df.withWatermark("created_at","10 minutes")
        .groupBy(window("created_at","5 minutes"),"repo_name")
        .count()
        .withColumnRenamed("count", "repo_event_count")

    )
    df = (
        df
        .withColumn("window_start", col("window.start"))
        .withColumn("window_end", col("window.end"))
        .drop("window")
    )

    return df


#developer hoạt động nhiều nhất theo khung giờ
def agg_active_developers(df):
    df = (
        df
        .withWatermark("created_at", "10 minutes")
        .groupBy("event_hour", "actor_login")
        .count()
        .withColumnRenamed("count", "activity_count")
    )
    return df

#Loại sự kiện chiếm đa số
def agg_event_type_distribution(df):
    df = (
        df.withWatermark("created_at", "10 minutes")
        .groupBy("event_type")
        .count()
        .withColumnRenamed("count", "event_count")
    )
    return df