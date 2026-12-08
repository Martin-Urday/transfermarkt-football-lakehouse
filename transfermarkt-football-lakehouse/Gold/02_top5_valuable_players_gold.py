# Databricks notebook source
dbutils.widgets.text("P_data_source", "gold_top5_valuable")
dbutils.widgets.text("P_season", "2018")

data_source = dbutils.widgets.get("P_data_source")
season = int(dbutils.widgets.get("P_season"))
print(f"Fuente: {data_source} | Temporada: {season}")

# COMMAND ----------

# MAGIC %run /Workspace/Users/martin_urday@hotmail.com/transfermarket-football/includes/configuration

# COMMAND ----------

# MAGIC %run /Workspace/Users/martin_urday@hotmail.com/transfermarket-football/includes/common_functions

# COMMAND ----------

from pyspark.sql.functions import col, lit, dense_rank
from pyspark.sql.window import Window

df_players = (
    spark.read.table("dbw_footballskillers.silver_skillers.players")
    .filter((col("season") == season) & col("nationality").isNotNull() & col("avg_market_value_eur").isNotNull())
    .select("season", "player_id", "player_name", "nationality", "position", "current_club_name", "avg_market_value_eur")
)

window_val = Window.partitionBy("nationality").orderBy(col("avg_market_value_eur").desc())

df_top5 = (
    df_players
    .withColumn("value_rank", dense_rank().over(window_val))
    .filter(col("value_rank").between(1, 5))
    .withColumn("data_source", lit(data_source))
)

df_top5_final = add_ingestion_date(df_top5)

merge_delta_partition(
    input_df=df_top5_final,
    db_name="dbw_footballskillers.gold_skillers",
    table_name="top5_valuable_players",
    merge_condition_cols=["player_id", "season"],
    partition_column="season",
    folder_path=gold_folder_path
)

dbutils.notebook.exit("Success")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT DISTINCT season FROM dbw_footballskillers.gold_skillers.player_season_stats;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM dbw_footballskillers.gold_skillers.player_season_stats;  

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM dbw_footballskillers.gold_skillers.top5_valuable_players