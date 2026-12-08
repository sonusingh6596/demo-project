from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, lit
from pyspark.sql.types import StructType, StructField, IntegerType, StringType
from pyspark import SparkContext

spark = SparkSession.Builder() \
    .appName("spark-program") \
    .master("local[*]") \
    .getOrCreate()

# ddlschema = "id int,name string,salary int,city string"

try:
    pgschema = StructType([
        StructField("id", IntegerType(), nullable=True),
        StructField("name", StringType(), nullable=True),
        StructField("salary", IntegerType(), nullable=True),
        StructField("city", StringType(), nullable=True)
    ])
    def readingdata():
        return spark.read \
           .format("csv") \
           .option("header", True) \
           .option("path", "D:/Sonu Study Meterials/CSV test file/orders.csv") \
           .load()
# df.select(col("id"), col("name"), col("salary"), col("city"),
#               when(col("salary") > 500, lit("Rich")).otherwise(lit("Poor")).alias("status")).show()

    def statusMethod(df):
           return df.select(
               col("id"),
               col("name"),
               col("salary"),
               col("city"),
               when(col("salary")>800,lit("rich"))
               .when((col("salary")>500) & (col("salary")<=800),lit("medium"))
               .otherwise(lit("poor"))
               .alias("status")
           )

    df2 = readingdata()
    df2.createOrReplaceTempView("sonu")
    spark.sql(""
              "Select * from sonu"
              "")
    statusMethod(df2).show()


except FileNotFoundError as e:
           print("file not found")
except Exception as e:
    print("any error",e)

finally:
    print("closing connectiton")
    spark.stop()