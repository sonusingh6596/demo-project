from pyspark import SparkConf, SparkContext
import os
#from pyspark.pandas import options

os.environ["PYSPARK_PYTHON"] = "C:/Users/Sonu Kumar Singh/AppData/Local/Programs/Python/Python310/python.exe"

from pyspark.sql import SparkSession, Window
from pyspark.sql.functions import col, when, lit, lag
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, Row

spark = SparkSession.Builder() \
    .appName("spark-program") \
    .master("local[*]") \
    .getOrCreate()
#
# # ddlschema = "id int,name string,salary int,city string"
#
# try:
#     pgschema = StructType([
#
#         StructField("id", IntegerType(), nullable=True),
#         StructField("name", StringType(), nullable=True),
#         StructField("salary", IntegerType(), nullable=True),
#         StructField("city", StringType(), nullable=True)
#     ])
#
#     def readingData():
#         return spark.read \
#             .format("csv") \
#             .option("header", True) \
#             .option("path", "D:/Sonu Study Meterials/CSV test file/orders.csv") \
#             .load()
#
#
#
#
#     def statusMethod(df):
#         return df.select(col("id"), col("name"), col("salary"), col("city"),when(col("salary") > 500, lit("Rich")).otherwise(lit("Poor")).alias("status"))
#
#
#     def status2method(df):
#         return df.select(
#             col("id"),
#         col("name"),
#         col("salary"),
#         col("city"),
#         when(col("salary") > 800, lit("Rich"))
#         .when((col("salary") > 500) & (col("Salary") <= 800), lit("medium"))
#         .otherwise(lit("poor"))
#         .alias("status")
#        )
#
#
#     df2 = readingData()
#     statusMethod(df2).show()
#     status2method(df2).show()
#
# except  FileNotFoundError as e:
#     print("file not found")
#
# except  Exception as e:
#     print("error", e)
#
# finally:
#     print("clsoing connections")
#     spark.stop()
# schema = StructType([
#     StructField("id", IntegerType(), nullable=True),
#     StructField("first_name", StringType(), nullable=True),
#     StructField("last_name", StringType(), nullable=True),
#     StructField("department", StringType(), nullable=True),
#     StructField("city", StringType(), nullable=True),
#     StructField("email", StringType(), nullable=True),
#     StructField("phone", StringType(), nullable=True)
# ])
#
#
#
# data =[
#       Row(1, "Rahul", "Sharma", "IT", "Delhi", "rahul.sharma@example.com", "9876543210"),
#       Row(2, "Priya", "Reddy", "HR", "Hyderabad", "priya.reddy@example.com", "9876500000"),
#       Row(3, "Arjun", "Patel", "Finance", "Mumbai", "arjun.patel@example.com", "9876512345"),
#       Row(4, "Sneha", "Kumar", "IT", "Pune", "sneha.kumar@example.com", "9876522222"),
#       Row(5, "Vikram", "Singh", "Finance", "Chennai", "vikram.singh@example.com", "9876533333"),
#       Row(6, "Kavya", "Menon", "HR", "Kochi", "kavya.menon@example.com", "9876544444"),
#       Row(7, "Manoj", "Verma", "IT", "Noida", "manoj.verma@example.com", "9876555555"),
#       Row(8, "Anita", "Iyer", "Finance", "Nagpur", "anita.iyer@example.com", "9876566666"),
#       Row(9, "Ravi", "Nair", "HR", "Bangalore", "ravi.nair@example.com", "9876577777"),
#       Row(10, "Divya", "Joshi", "IT", "Lucknow", "divya.joshi@example.com", "9876588888"),
#       Row(11, "Sameer", "Khan", "IT", "Delhi", "sameer.khan@example.com", "9876599999"),
#       Row(12, "Meera", "Kapoor", "Finance", "Hyderabad", "meera.kapoor@example.com", "9876600000"),
#       Row(13, "Rohit", "Shukla", "HR", "Mumbai", "rohit.shukla@example.com", "9876611111"),
#       Row(14, "Anjali", "Desai", "IT", "Pune", "anjali.desai@example.com", "9876622222"),
#       Row(15, "Aditya", "Gupta", "Finance", "Chennai", "aditya.gupta@example.com", "9876633333"),
#       Row(16, "Neha", "Bhatt", "HR", "Kochi", "neha.bhatt@example.com", "9876644444"),
#       Row(17, "Harsh", "Malhotra", "IT", "Noida", "harsh.malhotra@example.com", "9876655555"),
#       Row(18, "Pooja", "Shah", "Finance", "Nagpur", "pooja.shah@example.com", "9876666666"),
#       Row(19, "Vishal", "Mehta", "HR", "Bangalore", "vishal.mehta@example.com", "9876677777"),
#       Row(20, "Shruti", "Chopra", "IT", "Lucknow", "shruti.chopra@example.com", "9876688888")
# ]
#
# df = spark.createDataFrame(
#     spark.sparkContext.parallelize(data),schema)
# df.show()
#
# #
# # data.show(5,truncate=False)
#
# data = [
#       (1,"kitkat",1000,"2021-01-01"),
# (1,"kitkat",2000,"2021-01-02"),
# (1,"kitkat",1000,"2021-01-03"),
# (1,"kitkat",2000,"2021-01-04"),
# (1,"kitkat",3000,"2021-01-05"),
# (1,"kitkat",1000,"2021-01-06"),
# (1,"kitkat",4000,"2021-01-07")
# ]
#
# df = spark.createDataFrame(
#       data,["id","name","price","date"]
# )
# df.withColumn("price_diff",
#       col("price")-lag(col("price"),1).over(Window.partitionBy(col("id")).orderBy(col("date")))
# ).show()
#############################################################################################################################################
# print("Jai Sri RAM")



