# Databricks notebook source
dbutils.widgets.text("P_data_source", "appearances_silver")
dbutils.widgets.text("P_season", "2018")

data_source = dbutils.widgets.get("P_data_source")
season = int(dbutils.widgets.get("P_season"))
print(f"Fuente: {data_source} | Temporada: {season}")

# COMMAND ----------

# MAGIC %run /Workspace/Users/martin_urday@hotmail.com/transfermarket-football/includes/configuration

# COMMAND ----------

# MAGIC %run /Workspace/Users/martin_urday@hotmail.com/transfermarket-football/includes/common_functions

# COMMAND ----------

from pyspark.sql.functions import col, lit

df_app_silver = (
    spark.read.table("dbw_footballskillers.bronce_skillers.appearances")
    .filter(col("season") == season)
    .dropna(subset=["appearance_id", "player_id"])
    .fillna(0, subset=["goals", "assists", "minutes_played", "yellow_cards", "red_cards"])
    .withColumn("data_source", lit(data_source))
)

df_app_silver_final = add_ingestion_date(df_app_silver)

merge_delta_partition(
    input_df=df_app_silver_final,
    db_name="dbw_footballskillers.silver_skillers",
    table_name="appearances",
    merge_condition_cols=["appearance_id", "season"],
    partition_column="season",
    folder_path=silver_folder_path
)

dbutils.notebook.exit("Success")