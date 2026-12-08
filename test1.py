from pyspark import SparkConf, SparkContext
import os
#from pyspark.pandas import options

os.environ["PYSPARK_PYTHON"] = "C:/Users/Sonu Kumar Singh/AppData/Local/Programs/Python/Python310/python.exe"
# os.environ["PYARROW_IGNORE_TIMEZONE"] = "1"
# sc = SparkContext("local[4]", "spark-program")
# print(sc.uiWebUrl)
#
# rdd1 = sc.textFile("D:/Sonu Study Meterials/text file/data1.txt")
# rdd2 = rdd1.flatMap(lambda x: x.split(" "))
# rdd3 = rdd2.map(lambda x: (x, 1))
# rdd4 = rdd3.reduceByKey(lambda x, y: x + y)
# rdd5 = rdd4.sortBy(lambda x:x[1], False)
import time
#
# for i in rdd5.take(5):
#     print(i)
# time.sleep(300)
sc= SparkContext("local[4]","JAI_SRI_RAM")
rdd1 =sc.textFile("D:/Sonu Study Meterials/text file/data1.txt")
rdd2 = rdd1.flatMap(lambda X:X.split(" "))
rdd3= rdd2.map(lambda x:(x,1))
rdd4= rdd3.reduceByKey(lambda x,y:x+y)
for i in rdd4.take(5):
    print(i)
print(sc.uiWebUrl)
# time.sleep(300)


# sc = SparkContext("local[*]","spark-program")
# rdd = sc.textFile("D:/Sonu Study Meterials/text file/data1.txt")
# rdd2 = rdd.flatMap(lambda x:x.split(" "))
#
# rdd3 = rdd2.map(lambda x:(x,1))
# rdd4= rdd3.reduceByKey(lambda x,y:x+y)
#
# rdd4.sortBy(lambda x:x[1],False)
#
# for i in rdd4.take(2):
#     print(i)

# Lists = (3,4,5,4,5,1,3,2,32,32)
#
# Sc = SparkContext("local[*]", "spark-program")
#
# Input = Sc.parallelize(Lists)
#
# # even = Input.filter(lambda x:x%2==0)
# dist = Input.distinct()
# for i in dist.collect():
#     print(i)

# List = [2,2,3,3,4,5,4,5,6,7,75,6]
#
# sc = SparkContext("local[*]","spark-program")
#
# l2 = sc.parallelize(List)
# L3 = l2.map(lambda x:(x,1))
# l4 = L3.reduceByKey(lambda x,y:x+y)
# l5 = l4.sortBy(lambda x:x[1],False)
# for i in l5.take(2):
#     print(i)

# sc = SparkContext("local[*]","spark-program")
# # list1 = ["A","B"]
# # list2 = [20,30,40,50]
# # input1= sc.parallelize(list1)
# # input2= sc.parallelize(list2)
# # result = input1.cartesian(input2)
# list1 = ["Sonu","monu","Dipu","Singh"]
# serch = "on"
#
# input1 = sc.parallelize(list1)
# result = input1.filter(lambda x:serch in x)
# for i in result.collect():
#     print(i)
#

# from pyspark.sql import SparkSession
# # from pyspark.sql import SparkSession
# saprk = SparkSession.Builder() \
#     .appName("saprk-program") \
#     .master("local[*]") \
#     .getOrCreate()
#
# df = saprk.read \
#     .format("csv") \
#     .option("header",True) \
#     .option("path","D:/Sonu Study Meterials/CSV test file/Salaries.csv") \
#     .load()
#
# df.show(10,True)

# from pyspark.sql import SparkSession
# Spakr = SparkSession.Builder() \
#         .appName("Spark-Program") \
#         .master("local[*]") \
#         .getOrcreate()

# df = Spakr.read \
#     .format("CSV")\
#     .option("Header", True) \
#     .option("Path","D:\csv/orders.csv") \
#     .load()
# #
# df.show()
# sc = SparkContext("local[*]","spark-program")
# rdd = sc.textFile("D:/Sonu Study Meterials/text file/test1.txt")
# rdd1 = rdd.flatMap(lambda x:x.split(","))
# rdd2 = rdd1.flatMap(lambda x:x.split(" "))
# rdd3 = rdd2.map(lambda x:(x,1))
# rdd4 = rdd3.reduceByKey(lambda x,y:(x+y))
# for i in rdd4.collect():
#     print(i)

# from pyspark.sql import SparkSession
#
# spark = SparkSession.Builder() \
#     .appName("Spark-program") \
#     .master("local[*]") \
#     .getOrCreate()
#
# df = spark.read \
#     .format("csv") \
#     .option("path","D:/csv/orders.csv") \
#     .load()
#
# df.show(3)


# from pyspark.sql import SparkSession
# Saprk = SparkSession.Builder() \
#     .appName("Saprk-program") \
#     .master("local[*]") \
#     .getOrCreate()
#
# df = Saprk.read \
#     .format("csv") \
#     .option("HEADER","TRUE")\
#     .option("path","D:/Sonu Study Meterials/CSV test file/Salaries.csv") \
#     .load()
#
# df.show(5,False)


# df = Saprk.read \
#     .format("")
#
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, lit, reverse
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, Row

# spark = SparkSession.Builder() \
#     .appName("spark-program") \
#     .master("local[*]") \
#     .getOrCreate()
#
# # # ddlschema = "id int,name string,salary int,city string"
#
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


# from pyspark.sql.types import StructType, StructField, StringType, IntegerType
# from pyspark.sql import Row
#
# schema = StructType([
#     StructField("id", StringType(), nullable=True),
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
# data =spark.createDataFrame([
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
# ])
#
# df = spark.createDataFrame(spark.sparkContext.parallelize(data),schema)
#
# df.limit(5)


# df5 = df.withColumn("Reverse_first_name", reverse(col("first_name")))
#        .withColumn("lPadding_first_name", lpad(col("first_name"),10,"*"))
#       .withColumn("RPadding_last_name", rpad(col("last_name"),12,"*"))
#       .withColumn("trim_first_nane",ltrim(col("first_name")))
#       .withColumn("trim_last_name",rtrim(col("last_name")))
#       .withColumn("mail_@_contain",col("email").contains("@"))
#       .withColumn("numberstart_with_98765 ",col("phone").startsWith("98765"))
#       .withColumn("Lenght_of_string", length(col("first_name"))
#       )