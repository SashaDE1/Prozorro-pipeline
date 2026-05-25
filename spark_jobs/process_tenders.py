from pyspark.sql import SparkSession
from pyspark.sql.functions import col, explode
import os
import glob
import shutil

def process_tenders_data():
    data_path = "/opt/airflow/data/tenders_full_*.json"
    files_to_process = glob.glob(data_path)
    
    if not files_to_process:
        return

    spark = SparkSession.builder \
        .appName("Prozorro_Data_Transformation") \
        .config("spark.jars.packages", "com.google.cloud.spark:spark-bigquery-with-dependencies_2.12:0.34.0") \
        .config("spark.sql.caseSensitive", "false") \
        .getOrCreate()
    raw_df = spark.read.option("multiline", "true").json(data_path)
    
    exploded_df = raw_df.select(
        col("id").alias("tender_id"),
        col("procurementMethod").alias("method"),
        col("tenderPeriod.startDate").alias("start_date"),
        col("tenderPeriod.endDate").alias("end_date"),
        col("value.amount").alias("total_amount"),
        col("value.currency").alias("currency"),
        explode("items").alias("item") 
    )

    final_df = exploded_df.select(
        "tender_id",
        "method",
        "start_date",
        "end_date",
        "total_amount",
        "currency",
        col("item.classification.id").alias("cpv_code"),
        col("item.description").alias("item_desc"),
        col("item.quantity").alias("quantity")
    )
    final_df = final_df.dropDuplicates(["tender_id", "cpv_code", "item_desc"])
    bq_table = "prozorro-project-pyspark.prozorro_data.fact_tenders"
    
    final_df.write \
        .format("bigquery") \
        .option("table", bq_table) \
        .option("credentialsFile", "/opt/airflow/keys/gcp-key.json") \
        .option("parentProject", "prozorro-project-pyspark") \
        .option("writeMethod", "direct") \
        .mode("append") \
        .save()
        
    archive_dir = "/opt/airflow/data/archive"
    os.makedirs(archive_dir, exist_ok=True)
    
    for file_path in files_to_process:
        file_name = os.path.basename(file_path)
        shutil.move(file_path, os.path.join(archive_dir, file_name))
        
    spark.stop()

if __name__ == "__main__":
    process_tenders_data()