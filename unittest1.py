
import os
import sys
from pyspark.sql import DataFrame
from pyspark.sql.functions import col, initcap
from pyspark import SparkConf, SparkContext
from pyspark.sql.functions import *
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, IntegerType,StringType

os.environ[ "PYSPARK_PYTHON"] = "C:/Users/Sonu Kumar Singh/AppData/Local/Programs/Python/Python310/python.exe"  # or "python" depending on your Python executable


spark=SparkSession.Builder() \
      .appName("spark-program") \
      .master("local[*]") \
      .getOrCreate()

def clean_data(df: DataFrame) -> DataFrame:
    return (df.withColumn("name_cleaned", initcap(col("name")))
              .filter((col("age").isNotNull()) & (col("age")>18)))