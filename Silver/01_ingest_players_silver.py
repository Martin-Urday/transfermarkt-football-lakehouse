# Databricks notebook source
dbutils.widgets.text("P_data_source", "players_silver")
dbutils.widgets.text("P_season", "2018")

# COMMAND ----------

data_source = dbutils.widgets.get("P_data_source")
season = int(dbutils.widgets.get("P_season"))
print(f"Fuente: {data_source} | Temporada: {season}")

# COMMAND ----------

# MAGIC %run /Workspace/Users/martin_urday@hotmail.com/transfermarket-football/includes/configuration

# COMMAND ----------

# MAGIC %run /Workspace/Users/martin_urday@hotmail.com/transfermarket-football/includes/common_functions

# COMMAND ----------

from pyspark.sql.functions import col, lit, avg, round

# 1. Leer players desde bronce y seleccionar columnas limpias
df_players = (
    spark.read.table("dbw_footballskillers.bronce_skillers.players")
    .select(
        col("player_id"),
        col("name").alias("player_name"),
        col("country_of_citizenship").alias("nationality"),
        col("date_of_birth"),
        col("position"),
        col("sub_position"),
        col("foot"),
        col("height_in_cm"),
        col("current_club_id"),
        col("current_club_name")
    )
    .dropna(subset=["player_id", "player_name"])
)

# 2. Leer player_valuations filtrado por la temporada del widget y promediar su valor
df_valuations_avg = (
    spark.read.table("dbw_footballskillers.bronce_skillers.player_valuations")
    .filter(col("season") == season)
    .groupBy("player_id", "season")
    .agg(
        round(avg("market_value_in_eur"), 2).alias("avg_market_value_eur")
    )
)

# 3. Cruzar (join) jugadores con su valoración promedio de la temporada
df_players_silver = (
    df_players.join(df_valuations_avg, on="player_id", how="inner")
    .withColumn("data_source", lit(data_source))
)

display(df_players_silver.limit(5))

# COMMAND ----------

df_players_silver_final = add_ingestion_date(df_players_silver)

merge_delta_partition(
    input_df=df_players_silver_final,
    db_name="dbw_footballskillers.silver_skillers",
    table_name="players",
    merge_condition_cols=["player_id", "season"],
    partition_column="season",
    folder_path=silver_folder_path
)

dbutils.notebook.exit("Success")