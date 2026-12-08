# Databricks notebook source
from pyspark.sql.functions import current_timestamp
from delta.tables import DeltaTable

# 1. Agrega columna de auditoría con fecha/hora de carga
def add_ingestion_date(input_df):
    return input_df.withColumn("ingestion_date", current_timestamp())

# 2. Mueve la columna de partición al final del DataFrame
def re_arrange_partition_column(input_df, partition_column):
    column_list = [col_name for col_name in input_df.schema.names if col_name != partition_column]
    column_list.append(partition_column)
    return input_df.select(column_list)

# 3. Guarda o actualiza tablas CON partición (ej. por temporada/año)
def merge_delta_partition(input_df, db_name, table_name, merge_condition_cols, partition_column, folder_path):
    
    input_df = re_arrange_partition_column(input_df, partition_column)
    full_table_name = f"{db_name}.{table_name}"
    
    if spark.catalog.tableExists(full_table_name):
        deltaTable = DeltaTable.forName(spark, full_table_name)
        condition = " AND ".join([f"target.{c} = source.{c}" for c in merge_condition_cols])
        (deltaTable.alias("target")
            .merge(input_df.alias("source"), condition)
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute())
    else:
        (input_df.write.mode("overwrite")
            .partitionBy(partition_column)
            .format("delta")
            .option("path", f"{folder_path}/{table_name}")
            .saveAsTable(full_table_name))

# 4. Guarda o actualiza tablas SIN partición (ej. jugadores, clubes)
def merge_delta_no_partition(input_df, db_name, table_name, merge_condition_cols, folder_path):
    full_table_name = f"{db_name}.{table_name}"
    
    if spark.catalog.tableExists(full_table_name):
        deltaTable = DeltaTable.forName(spark, full_table_name)
        condition = " AND ".join([f"target.{c} = source.{c}" for c in merge_condition_cols])
        (deltaTable.alias("target")
            .merge(input_df.alias("source"), condition)
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute())
    else:
        (input_df.write.mode("overwrite")
            .format("delta")
            .option("path", f"{folder_path}/{table_name}")
            .saveAsTable(full_table_name))

# COMMAND ----------

