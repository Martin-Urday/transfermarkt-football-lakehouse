# Databricks notebook source
dbutils.widgets.text("P_data_source", "gold_player_stats")
dbutils.widgets.text("P_season", "2018")

data_source = dbutils.widgets.get("P_data_source")
season = int(dbutils.widgets.get("P_season"))
print(f"Fuente: {data_source} | Temporada: {season}")

# COMMAND ----------

# MAGIC %run /Workspace/Users/martin_urday@hotmail.com/transfermarket-football/includes/configuration

# COMMAND ----------

# MAGIC %run /Workspace/Users/martin_urday@hotmail.com/transfermarket-football/includes/common_functions

# COMMAND ----------

from pyspark.sql.functions import col, lit, sum as _sum, count, dense_rank
from pyspark.sql.window import Window

df_players = spark.read.table("dbw_footballskillers.silver_skillers.players").filter(col("season") == season)
df_app = spark.read.table("dbw_footballskillers.silver_skillers.appearances").filter(col("season") == season)

df_joined = (
    df_players.alias("p")
    .join(df_app.alias("a"), on=["player_id", "season"], how="inner")
    .groupBy(
        "p.season",
        "p.player_id",
        "p.player_name",
        "p.nationality",
        "p.position",
        "p.current_club_name",
        "p.avg_market_value_eur"
    )
    .agg(
        count("a.appearance_id").alias("matches_played"),
        _sum("a.goals").alias("total_goals"),
        _sum("a.assists").alias("total_assists"),
        _sum("a.minutes_played").alias("total_minutes")
    )
)

window_spec = Window.partitionBy("season", "nationality").orderBy(
    col("total_goals").desc(),
    col("total_assists").desc()
)

df_gold = (
    df_joined
    .withColumn("country_goal_rank", dense_rank().over(window_spec))
    .withColumn("data_source", lit(data_source))
)

df_gold_final = add_ingestion_date(df_gold)

merge_delta_partition(
    input_df=df_gold_final,
    db_name="dbw_footballskillers.gold_skillers",
    table_name="player_season_stats",
    merge_condition_cols=["player_id", "season"],
    partition_column="season",
    folder_path=gold_folder_path
)

dbutils.notebook.exit("Success")