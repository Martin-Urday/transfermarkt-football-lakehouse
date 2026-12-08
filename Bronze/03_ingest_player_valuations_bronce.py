# Databricks notebook source
dbutils.widgets.text("P_data_source", "player_valuations_bronze")
dbutils.widgets.text("P_season", "2018")

data_source = dbutils.widgets.get("P_data_source")
season = dbutils.widgets.get("P_season")
print(f"Fuente: {data_source} | Temporada: {season}")

# COMMAND ----------

# MAGIC %run /Workspace/Users/martin_urday@hotmail.com/transfermarket-football/includes/configuration

# COMMAND ----------

# MAGIC %run /Workspace/Users/martin_urday@hotmail.com/transfermarket-football/includes/common_functions

# COMMAND ----------

# MAGIC %fs ls /Volumes/dbw_footballskillers/raw_skillers/football_volume

# COMMAND ----------

# MAGIC %fs ls /Volumes/dbw_footballskillers/raw_skillers/football_volume/player_valuations

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType
from pyspark.sql.functions import col, lit, to_date, year

valuations_schema = StructType([
    StructField("player_id", IntegerType(), True),
    StructField("date", StringType(), True),
    StructField("market_value_in_eur", DoubleType(), True),
    StructField("current_club_id", IntegerType(), True),
    StructField("player_club_domestic_competition_id", StringType(), True)
])

df_val_raw = (
    spark.read
    .option("header", "true")
    .schema(valuations_schema)
    .csv(f"{raw_volume_path}/player_valuations/player_valuations_{season}.csv")
)

df_val_final = add_ingestion_date(
    df_val_raw
    .withColumn("event_date", to_date(col("date")))
    .withColumn("season", year(col("event_date")))
    .withColumn("data_source", lit(data_source))
)

merge_delta_partition(
    input_df=df_val_final,
    db_name="dbw_footballskillers.bronce_skillers",
    table_name="player_valuations",
    merge_condition_cols=["player_id", "date", "season"],
    partition_column="season",
    folder_path=bronce_folder_path
)

dbutils.notebook.exit("Success")