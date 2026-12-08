# Databricks notebook source
dbutils.widgets.text("P_data_source", "appearances_bronze")
dbutils.widgets.text("P_season", "2018")

# COMMAND ----------

data_source = dbutils.widgets.get("P_data_source")
season = dbutils.widgets.get("P_season")
print(f"Fuente: {data_source} | Temporada: {season}")

# COMMAND ----------

# MAGIC %run /Workspace/Users/martin_urday@hotmail.com/transfermarket-football/includes/configuration

# COMMAND ----------

# MAGIC %run /Workspace/Users/martin_urday@hotmail.com/transfermarket-football/includes/common_functions

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, StringType, IntegerType
from pyspark.sql.functions import col, lit, to_date, year

appearances_schema = StructType([
    StructField("appearance_id", StringType(), False),
    StructField("game_id", IntegerType(), True),
    StructField("player_id", IntegerType(), True),
    StructField("player_club_id", IntegerType(), True),
    StructField("player_current_club_id", IntegerType(), True),
    StructField("date", StringType(), True),
    StructField("player_name", StringType(), True),
    StructField("competition_id", StringType(), True),
    StructField("yellow_cards", IntegerType(), True),
    StructField("red_cards", IntegerType(), True),
    StructField("goals", IntegerType(), True),
    StructField("assists", IntegerType(), True),
    StructField("minutes_played", IntegerType(), True)
])

df_appearances_raw = (
    spark.read
    .option("header", "true")
    .schema(appearances_schema)
    .csv(f"{raw_volume_path}/appearances/appearances_{season}.csv")
)

display(df_appearances_raw.limit(5))

# COMMAND ----------

df_appearances_transformed = (
    df_appearances_raw
    .withColumn("event_date", to_date(col("date")))
    .withColumn("season", year(col("event_date")))
    .withColumn("data_source", lit(data_source))
)

df_appearances_final = add_ingestion_date(df_appearances_transformed)

merge_delta_partition(
    input_df=df_appearances_final,
    db_name="dbw_footballskillers.bronce_skillers",
    table_name="appearances",
    merge_condition_cols=["appearance_id", "season"],
    partition_column="season",
    folder_path=bronce_folder_path
)

dbutils.notebook.exit("Success")