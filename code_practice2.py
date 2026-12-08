from symtable import Class

from pyspark.sql.functions import lower,udf

print("Jai Sri RAM")
import  os
os.environ["PYSPARK_PYTHON"] = "C:/Users/Sonu Kumar Singh/AppData/Local/Programs/Python/Python310/python.exe"
from pyspark.sql.window import *
from pyspark.sql import SparkSession
from pyspark import SparkContext, SparkConf
from pyspark.sql.functions import *
#
spark= SparkSession.Builder()\
    .appName("test2")\
    .master("local[*]")\
    .getOrCreate()


# # Sample Data
# customers_data = [
#     (1, "john@example.com", "New York"),
#     (2, "sarah@gmail.com", "London"),
#     (3, "mike@yahoo.com", "New York"),
#     (4, "lisa@example.com", "Paris"),
#     (5, "dave@outlook.com", "London"),
#     (6, "anna@gmail.com", "Berlin")
# ]
# customers = Spark.createDataFrame(customers_data, ["customer_id", "email", "city"])
# df1 = customers.groupby("city").count().orderBy(desc("count"))
#
# df1.show()

 #Sample Data
# sales_data = [
#     (1001, "A101", 25.99),
#     (None, "B202", 49.99),
#     (1003, None, 15.49),
#     (1004, "C303", 75.00)
# ]
# sales = Spark.createDataFrame(sales_data, ["invoice_id", "product_id", "amount"])
#
# sales.dropna(subset=["invoice_id"]).show()
#
# mail_domain= customers.withColumn("Email_domain",split("email","@").getItem(0))
# mail_domain.show()

 #Sample Data
# inventory_data = [
# ("P100", "Phone", 0),
# ("P200", "Laptop", 12),
# ("P300", "Tablet", 0),
# ("P400", "Monitor", 5)
# ]
#
# inventory = Spark.createDataFrame(inventory_data, ["product_id", "product_name", "quantity_sold"])
# zero_quality = inventory.select(
#     "product_name"
# ).where(col("quantity_sold")==0).show()

# count the ocurrance of alphabtes in text
#
# text1= "SonusssSSS"
# count =0
# for i in text1:
#     if i=='S':
#         count+=1
# print(count)

# to check the  occurance of word in text

# text1 = "Sonu is good man is has good name sonu"
#
# text2 = text1.lower().split(" ")
# words= {}
# for wd in text2:
#     if wd in words:
#         words[wd]+=1
#     else:
#         words[wd]=1
# print(words)


# find the first non-repetive alphabates
# from collections import Counter
# # word = "ssassdsW"
# count= Counter(word)
# # for i ,char in enumerate(word):
# #     if count[char]==1:
# #         print({char},{i})
# #     else:
# #         print(" there is repititve data is there")
#
# # text1 ="sonuss"
# #
# # w= Counter(text1)
# # print(w)
#
#
# txt1 = "ssmshs"
#
# c= Counter(txt1)
# for i , ch in enumerate(c):
#     if c[ch]==1:
#         print({ch},{i})

# orders_data = [(101, 1, "2023-10-01"), (102, 3, "2023-10-05")]
# orders = Spark.createDataFrame(orders_data, ["order_id", "customer_id", "order_date"])
# cus_NO_orders= customers.join(orders,"customer_id","left_anti")
# cus_NO_orders.show()


 #Sample Data
# transactions_data = [
#     (5001, 1, 9500.0),
#     (5002, 2, 12000.0),
#     (5003, 3, 8500.0),
#     (5004, 4, 15000.0)
# ]
# transactions = Spark.createDataFrame(transactions_data, ["txn_id", "customer_id", "amount"])
# transactions.where(col("amount")>10000).show()

# Sample Data
# region_sales_data = [ ("North", "Phone", 150),
#     ("North", "Laptop", 200),
#     ("South", "Phone", 300),
#     ("South", "Tablet", 100),
#     ("East", "Laptop", 250),
#     ("West", "Phone", 180)
# ]
# region_sales = Spark.createDataFrame(region_sales_data, ["region", "product", "sales"])
# winsec= Window.partitionBy("region").orderBy(desc("sales"))
#
# Product_per_region= region_sales.withColumn(
#     "product_per_region", rank().over(winsec)
# ).where(col("product_per_region")==1)
#
# Product_per_region.show()

# users_data = [(1, 17), (2, 25), (3, 32), (4, 16),
#     (5, 45), (6, 67), (7, 28), (8, 14)
# ]
# users = Spark.createDataFrame(users_data, ["user_id", "age"])
# agecategori= users.withColumn("agecat",
#     when(col("age")<12,"child")
#     .when(col("age")<21, "teen")
#     .otherwise("Adult")
# ).show()

# patients_data = [
#     ("P001", "John Doe", "ABC Insurance"),
#     ("P002", "Jane Smith", None),
#     ("P003", "Bob Lee", "XYZ Insurance"),
#     ("P004", "Alice Kim", None)
# ]
# patients = Spark.createDataFrame(patients_data, ["patient_id", "name", "insurance"])
# patients_missing_insurance= patients.filter(col("insurance").isNull()).select(
#     "patient_id","name"
# ).show()
# Sample Data
# daily_sales_data = [
# ("2023-10-01", 120), ("2023-10-02", 150), ("2023-10-03", 180),
# ("2023-10-04", 90), ("2023-10-05", 200), ("2023-10-06", 170),
# ("2023-10-07", 210), ("2023-10-08", 190)
# ]
# daily_sales = Spark.createDataFrame(daily_sales_data, ["date", "sales"])
#
# winsc= Window.orderBy("date").rowsBetween(-6,0)
# daily_sales_movning_avg = daily_sales.withColumn(
#     "avg",avg("sales").over(winsc)
# ).show()


# transactions = Spark.createDataFrame([
#     (123, "2025-01-01", 100),
#     (123, "2025-01-02", 200),
#     (123, "2025-01-03", 300),
#     (456, "2025-01-01", 400),
#     (789, "2025-01-01", 500)
# ], ["customer_id", "txn_date", "amount"])
#
# customers = Spark.createDataFrame([
#     (123, "Alice"),
#     (456, "Bob"),
#     (789, "Charlie")
# ], ["customer_id", "name"])
#
# transactions_salted= transactions.withColumn(
#     "salt",(rand()*3).cast("int")
# )
#
# salt_range= [0,1,2]
#
# customers_salted= customers.withColumn("sale",lit(0))
# for s in salt_range[1:]:
#     customers_salted=customers_salted.union(customers.withColumn("salt",lit(s))).show()

# orders = Spark.createDataFrame([
#     (101, "O1", 500),
#     (101, "O2", 600),
#     (101, "O3", 700),
#     (202, "O4", 800),
#     (303, "O5", 900)
# ], ["customer_id", "order_id", "amount"])
#
# # Customers dataset
# customers = Spark.createDataFrame([
#     (101, "Alice"),
#     (202, "Bob"),
#     (303, "Charlie")
# ], ["customer_id", "name"])
#
# orders_sal=orders.withColumn("salt",(rand()*5).cast("int"))
#
# customers_salted = customers.withColumn("salt_array", array([lit(i) for i in range(5)])) \
#                             .withColumn("salt", explode(col("salt_array"))) \
#                             .drop("salt_array")
# joined = orders_sal.join(customers_salted, on=["customer_id", "salt"], how="inner")
#
# joined.show()

# sc = SparkContext("local[4]", "spark-program")
# #
# rdd1 = sc.textFile("D:/Sonu Study Meterials/text file/data1.txt")
# rdd2 = rdd1.flatMap(lambda x: x.split(" "))
# rdd3 = rdd2.map(lambda x: (x, 1))
#
# rdd4 = rdd3.reduceByKey(lambda x, y: x + y)
# rdd5 = rdd4.sortBy(lambda x:x[1], False)
#
# for i in rdd5.take(5):
#     print(i)

# sentence = ["Spark makes data processing easy and Spark is fast park makes data processing "]
#
# df = Spark.createDataFrame(sentence, "string").toDF("line")
#
# df.select(explode(split(df.line," ")).alias("word"))\
#     .groupby("word").agg(count("*")).show()

# machine_logs_data = [
# ("M001", "2025-06-22 08:00:00", "failure"),
# ("M001", "2025-06-22 12:00:00", "failure"),
# ("M001", "2025-06-21 09:00:00", "failure"),
# ("M002", "2025-06-22 10:00:00", "failure")
# ]
# machine_logs = Spark.createDataFrame(machine_logs_data, ["machine_id", "timestamp", "status"])
#
# winsc= Window.partitionBy("machine_id").orderBy("timestamp")
#
# faiilure_count= machine_logs.withColumn("prev_failur", lag("timestamp").over(winsc))\
#     .withColumn("timedff",(col("timestamp").cast("long")-col("prev_failur").cast("long"))/3600)\
#     .filter(col("timedff")<=24)\
#     .groupby("machine_id")\
#     .agg(count("*").alias("failur_count"))\
#     .filter(col("failur_count")>=2).show()

# raw_sales_data = [
#     (1001, "2023-10-01", "P100", 2, 25.99),
#     (1002, "2023-10-01", "P200", 1, 49.99),
#     (1003, "2023-10-02", "P100", 3, 25.99)
# ]
# raw_sales = Spark.createDataFrame(raw_sales_data, ["order_id", "date", "product_id", "qty", "price"])
#
# silver_layer = raw_sales.dropna().filter(col("qty")>0)
#
# goad_sale= silver_layer.groupby("date", "product_id")\
#     .agg(
#     sum("qty").alias("total_quantity"),
#     sum(col("price")*col("qty")).alias("totoal_sales")
# )
#
# goad_sale.show()

# sensor_data = [
#     ("S001", "2023-10-01 08:05:00", 25.5),
#     ("S001", "2023-10-01 08:10:00", 26.0),
#     ("S001", "2023-10-01 08:15:00", 25.8),
#     ("S001", "2023-10-01 08:20:00", 26.2)
# ]
# sensor_logs = Spark.createDataFrame(sensor_data, ["sensor_id", "timestamp", "value"]) \
#     .withColumn("timestamp", to_timestamp(col("timestamp")))
#
# agg_15_min = sensor_logs.groupby("sensor_id",
#                                  window("timestamp","15 minutes"))\
#     .agg(
#     avg("value").alias("avg_val")
# ).show()
# from pyspark.sql import SparkSession

# spark = SparkSession.builder \
#     .appName("HDFS-Hive-Spark Pipeline") \
#     .enableHiveSupport() \
#     .getOrCreate()
#
# # Read Hive table into Spark DataFrame
# orders_df = spark.sql("SELECT * FROM orders_hive")
# orders_df.show()

# dim_customers = spark.createDataFrame([
#     (1, "Alice", "Delhi"),
#     (2, "Bob", "Mumbai"),
#     (3, "Charlie", "Pune")
# ], ["customer_id", "name", "city"])
# #
# #
# src_customers = spark.createDataFrame([
#     (2, "Bob", "Bangalore"),   # City changed
#     (3, "Charlie", "Pune"),    # No change
#     (4, "David", "Chennai")    # New record
# ], ["customer_id", "name", "city"])
# #
# # #there four step
# # updated_reacord = dim_customers.alias("T").join(src_customers.alias("S"),col("t.customer_id")==col("T.customer_id"),"inner")\
# #     .filter(col("S.city")!=col("T.city"))\
# #     .select(
# #     col("S.name"),col("S.Customer_id"),col("S.city")
# # ).show()
#
# #Unchange_reacord
#
# # src_customers.explain()


# Misssing number using spark

# 1. Find the missing values using spark.
#
# data = [ (1, ),(2,), (3,), (6,), (7,), (8,)]
#
# df =spark.createDataFrame(data,["Value"])
# # df.show()
#
# df1= spark.range(df.agg({"Value":"min"}).collect()[0][0],
# df.agg({"Value":"Max"}).collect()[0][0]+1).toDF("Value")
#
# # df1.show()
#
# DF2= spark.range(df.agg({"Value":"min"}).collect()[0][0],
#                  df.agg({"Value":"max"}).collect()[0][0]+11).toDF("Value")
# DF2.show()

df1 = spark.read \
    .format("csv") \
    .option("path", "D:/Sonu Study Meterials/CSV test file/employees.csv") \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .load()

df1.show()
























