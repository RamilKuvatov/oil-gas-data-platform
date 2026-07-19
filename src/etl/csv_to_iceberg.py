import os
import sys
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp, when, to_date
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType

def create_spark_session():
    spark = SparkSession.builder \
        .appName("OilGas ETL") \
        .getOrCreate()
    return spark

def read_csv(spark, file_path):
    schema = StructType([
        StructField("id", IntegerType(), True),
        StructField("region", StringType(), True),
        StructField("oil_production", DoubleType(), True),
        StructField("gas_production", DoubleType(), True),
        StructField("date", StringType(), True)
    ])
    return spark.read.option("header", "true").schema(schema).csv(file_path)

def transform(df):
    return df \
        .withColumn("production_date", to_date(col("date"), "yyyy-MM-dd")) \
        .withColumn("total_production", col("oil_production") + col("gas_production")) \
        .withColumn("oil_share", col("oil_production") / (col("oil_production") + col("gas_production"))) \
        .withColumn("load_timestamp", current_timestamp()) \
        .withColumn("status", when(col("total_production") > 3000, "high").when(col("total_production") > 2000, "medium").otherwise("low")) \
        .drop("date")

def save_to_csv(df, output_path):
    df.toPandas().to_csv(output_path, index=False)
    print(f"Данные сохранены в {output_path}")

def main():
    file_path = os.path.join(os.path.dirname(__file__), "../../data/test_data.csv")
    
    if not os.path.exists(file_path):
        print(f"Файл не найден: {file_path}")
        sys.exit(1)
    
    spark = create_spark_session()
    df = read_csv(spark, file_path)
    df_transformed = transform(df)
    df_transformed.show(5)
    
    output_path = os.path.join(os.path.dirname(__file__), "../../data/output.csv")
    save_to_csv(df_transformed, output_path)
    
    print("Готово!")

if __name__ == "__main__":
    main()