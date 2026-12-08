# Databricks notebook source
dbutils.widgets.text("P_data_source", "players_bronze")
data_source = dbutils.widgets.get("P_data_source")
print(f"Fuente: {data_source}")

# COMMAND ----------

# MAGIC %run /Workspace/Users/martin_urday@hotmail.com/transfermarket-football/includes/configuration

# COMMAND ----------

# MAGIC %run /Workspace/Users/martin_urday@hotmail.com/transfermarket-football/includes/common_functions

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, StringType, IntegerType
from pyspark.sql.functions import col, lit

players_schema = StructType([
    StructField("player_id", IntegerType(), False),
    StructField("first_name", StringType(), True),
    StructField("last_name", StringType(), True),
    StructField("name", StringType(), True),
    StructField("last_season", IntegerType(), True),
    StructField("current_club_id", IntegerType(), True),
    StructField("player_code", StringType(), True),
    StructField("country_of_birth", StringType(), True),
    StructField("city_of_birth", StringType(), True),
    StructField("country_of_citizenship", StringType(), True),
    StructField("date_of_birth", StringType(), True),
    StructField("sub_position", StringType(), True),
    StructField("position", StringType(), True),
    StructField("foot", StringType(), True),
    StructField("height_in_cm", IntegerType(), True),
    StructField("market_value_in_eur", IntegerType(), True),
    StructField("highest_market_value_in_eur", IntegerType(), True),
    StructField("current_club_domestic_competition_id", StringType(), True),
    StructField("current_club_name", StringType(), True),
    StructField("image_url", StringType(), True),
    StructField("url", StringType(), True)
])

df_players_raw = (
    spark.read
    .option("header", "true")
    .schema(players_schema)
    .csv(f"{raw_volume_path}/players/players_1.csv")
)

df_players_final = add_ingestion_date(
    df_players_raw.withColumn("data_source", lit(data_source))
)

merge_delta_no_partition(
    input_df=df_players_final,
    db_name="dbw_footballskillers.bronce_skillers",
    table_name="players",
    merge_condition_cols=["player_id"],
    folder_path=bronce_folder_path
)

dbutils.notebook.exit("Success")

# COMMAND ----------

# MAGIC %fs ls /Volumes/dbw_footballskillers/raw_skillers/football_volume/players