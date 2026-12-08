import  os

from Tools.scripts.dutree import display

from pyspark.sql.functions import lower, to_date, when, months_between, current_date, floor, year,max

# from test2 import spark

os.environ["PYSPARK_PYTHON"] = "C:/Users/Sonu Kumar Singh/AppData/Local/Programs/Python/Python310/python.exe"
from pyspark.sql.functions import coalesce,lit,col
from pyspark.sql.session import SparkSession,SparkContext,SparkConf
from pyspark.sql.types import *
from pyspark.sql.window import Window
import datetime
import random

spark = SparkSession.Builder() \
    .appName("test_practice") \
    .master("local[*]")\
    .getOrCreate()

# print("Spark UI running on port:",sc.sparkContext.uiWebUrl)
# import time
# time.sleep(2)

# sc = SparkContext("local[*]", "Text1")
# rdd= sc.textFile("/D:/Sonu Study Meterials/text file/info.txt")
# rdd2= rdd.flatMap(lambda x:x.split())
# rdd3 =rdd2.map(lambda X:(X,1))
# rdd4 =rdd3.reduceByKey(lambda X,y:(X+y))
# for i in rdd4.collect():
#     print(i)
# rdd4.repartition(8)

# print(rdd4.getNumPartitions())
# df= spark.read\
#     .format("csv")\
#     .option("header",True)\
#     .option("path","D:/Sonu Study Meterials/CSV test file/employees.csv")\
#     .load()
# df.show(200,truncate=False)
# file format in spark:
# def validate_schema(actual_df, expected_schema):
#     actual_fields = {f.name: f.dataType for f in actual_df.fields}
#     expected_fields = {f.name: f.dataType for f in expected_schema.fields}
#
#     # Check for missing columns
#     missing_cols = set(expected_fields.keys()) - set(actual_fields.keys())
#     if missing_cols:
#         raise ValueError(f"Missing columns: {missing_cols}")
#
#     # Check data type mismatches
#     for col_name, expected_type in expected_fields.items():
#         if actual_fields[col_name] != expected_type:
#             raise TypeError(f"Column '{col_name}' has type {actual_fields[col_name]}, expected {expected_type}")
#
#     print("✅ Schema validation passed!")
# from pydeequ.checks import Check, CheckLevel
# from pydeequ.verification import VerificationResult

# from pydeequ.checks import Check, CheckLevel
# from pydeequ.verification import VerificationSuite
#
# check = Check(spark, CheckLevel.ERROR, "schema and data checks") \
#     .hasSize(lambda x: x >= 3) \
#     .containsColumn("salary") \
#     .isComplete("name") \
#     .isNonNegative("age") \
#     .isContainedIn("department", ["Engineering", "Marketing", "HR"])
#
# verification_result = VerificationSuite(spark) \
#     .onData(df) \
#     .addCheck(check) \
#     .run()
# # View results
# print(verification_result.successMetrics())
#
# customers_data = [
#     (1, "john@example.com", "New York"),
#     (2, "sarah@gmail.com", "London"),
#     (3, "mike@yahoo.com", "New York"),
#     (4, "lisa@example.com", "Paris"),
#     (5, "dave@outlook.com", "London"),
#     (6, "anna@gmail.com", "Berlin")
# ]
# customers = spark.createDataFrame(customers_data, ["customer_id", "email", "city"])
#
# top= customers.groupBy(col("city")).agg(count("customer_id").alias("count")).orderBy(desc("count"))
# top.show(5)

# # Sample Data
# sales_data = [
#     (1001, "A101", 25.99),
#     (None, "B202", 49.99),
#     (1003, None, 15.49),
#     (1004, "C303", 75.00)
# ]
# sales = spark.createDataFrame(sales_data, ["invoice_id", "product_id", "amount"])
# sales.dropna(subset="invoice_id").show()
# email_domain= customers.withColumn("Domain", split(col("email"),"@").getItem(0))
# email_domain.select(
#     col("email"),col("Domain")
# ).show()
# Sample Data
# inventory_data = [
# ("P100", "Phone", 0),
# ("P200", "Laptop", 12),
# ("P300", "Tablet", 0),
# ("P400", "Monitor", 5)
# ]
# inventory = spark.createDataFrame(inventory_data, ["product_id", "product_name", "quantity_sold"])
#
#
# inventory.groupBy("product_name").agg(max("quantity_sold")).show()

# inventory.select("product_name").where(col("quantity_sold")==0).show()
# # Sample Data
# orders_data = [(101, 1, "2023-10-01"), (102, 3, "2023-10-05")]
# orders = spark.createDataFrame(orders_data, ["order_id", "customer_id", "order_date"])
#
# customers.join(orders,"customer_id","leftanti")\
#     .select(col("customer_id")).show()
# # Sample Data
# orders_data = [(101, 1, "2023-10-01"), (102, 3, "2023-10-05")]
# orders = spark.createDataFrame(orders_data, ["order_id", "customer_id", "order_date"])
# orders.show()

# Sample Data
# transactions_data = [
#     (5001, 1, 9500.0),
#     (5002, 2, 12000.0),
#     (5003, 3, 8500.0),
#     (5004, 4, 15000.0)
# ]
# transactions = spark.createDataFrame(transactions_data, ["txn_id", "customer_id", "amount"])
# transactions.show()

# transactions.filter(col("amount")>=10000).show()
# transactions.select(
#     col("txn_id"), col("customer_id")).where(col("amount")>10000).show()

# region_sales_data = [
# ("North", "Phone", 150),
#     ("North", "Laptop", 200),
#     ("South", "Phone", 300),
#     ("South", "Tablet", 100),
#     ("East", "Laptop", 250),
#     ("West", "Phone", 180)
# ]
#
# region_sales_data1=spark.createDataFrame(region_sales_data,["region", "Product","sales"])
# region_sales_data1.show()
#
# winsc= Window.partitionBy("region").orderBy(desc("sales"))
#
# rr= region_sales_data1.withColumn(
#     "rank",row_number().over(winsc)
# ).filter(col("rank")==1)
#
# rr.show()

# shipments_data = [
#     ("USA", "S1001", 120),
#     ("USA", "S1002", 85),
#     ("UK", "S2001", 45),
#     ("DE", "S3001", 210)
# ]
# shipments = spark.createDataFrame(shipments_data, ["country", "shipment_id", "weight_kg"])
# shipments.groupBy("country").agg(sum(col("weight_kg")).alias("weight per country")).show()

# users_data= [(1, 17), (2, 25), (3, 32), (4, 16),
#     (5, 45), (6, 67), (7, 28), (8, 14)
# ]
# users = spark.createDataFrame(users_data, ["user_id", "age"])
# users.withColumn(
#     "age_AGROUP", when(col("age")<12,"child").when(col("age")<21,"teen").otherwise("adulat")
# ).show()

# tickets_data = [
#     ("T001", "2023-10-01 09:00:00", "2023-10-01 10:30:00"),
#     ("T002", "2023-10-02 14:00:00", "2023-10-03 15:00:00"),
#     ("T003", "2023-10-03 11:00:00", "2023-10-03 11:45:00")
# ]
# tickets = spark.createDataFrame(tickets_data, ["ticket_id", "created_time", "resolved_time"]) \
#     .withColumn("created_time", to_timestamp(col("created_time"))) \
#     .withColumn("resolved_time", to_timestamp(col("resolved_time")))
# tickets.withColumn("resolution_time", datediff(col("resolved_time"),col("created_time"))).filter(col("resolution_time")<=24).show()

# patients_data = [
#     ("P001", "John Doe", "ABC Insurance"),
#     ("P002", "Jane Smith", None),
#     ("P003", "Bob Lee", "XYZ Insurance"),
#     ("P004", "Alice Kim", None)
# ]
# patients = spark.createDataFrame(patients_data, ["patient_id", "name", "insurance"])
# patients.filter(col("insurance").isNull()).select(
#     col("patient_id"),col("name")
# ).show()

# daily_sales_data = [
# ("2023-10-01", 120), ("2023-10-02", 150), ("2023-10-03", 180),
# ("2023-10-04", 90), ("2023-10-05", 200), ("2023-10-06", 170),
# ("2023-10-07", 210), ("2023-10-08", 190)
# ]
# daily_sales = spark.createDataFrame(daily_sales_data, ["date", "sales"])
#
# winsec= Window.partitionBy("date").rowsBetween(-6,0)
#
# daily_sales.withColumn("7dayMoving", round(avg(col("sales")).over(winsec),2)).show()

# machine_logs_data = [
# ("M001", "2025-06-22 08:00:00", "failure"),
# ("M001", "2025-06-22 12:00:00", "failure"),
# ("M001", "2025-06-21 09:00:00", "failure"),
# ("M002", "2025-06-22 10:00:00", "failure")
# ]
# machine_logs = spark.createDataFrame(machine_logs_data, ["machine_id", "timestamp", "status"])
#
# winsac= Window.partitionBy("machine_id").orderBy("timestamp")
#
# Machine_failure= machine_logs.withColumn(
#     "pre_failur", lag("timestamp").over(winsac))\
#     .withColumn("time_diff",(col("timestamp").cast("long")-col("pre_failur").cast("long"))/3600)\
#     .filter(col("time_diff")<=24)\
#     .groupBy("machine_id")\
#     .agg(count("*").alias("failure_count"))\
#     .filter(col("failure_count")>=2)
#
# Machine_failure.show()

# #Sample Data
# purchases_data = [
#     ("C001", "2023-10-01"), ("C001", "2023-10-06"),
#     ("C002", "2023-10-02"), ("C003", "2023-10-01"),
#     ("C003", "2023-10-06"), ("C003", "2023-10-08")
# ]
# purchases = spark.createDataFrame(purchases_data, ["customer_id", "purchase_date"]) \
#     .withColumn("purchase_date", to_date(col("purchase_date")))
# purchases= purchases.withColumn("week", weekofyear("purchase_date"))
# purchases.groupBy("week").agg(count("*").alias("visits")).filter(col("visits")>1).show()

 #Sample Data
# employees_data = [
#     ("E001", datetime.date(2020, 5, 15)),
#     ("E002", datetime.date(2022, 1, 10)),
#     ("E003", datetime.date(2018, 11, 20))
# ]
# employees = spark.createDataFrame(employees_data, ["employee_id", "join_date"])
# employees.withColumn("Emp_tenure", year(current_date())-year(col("join_date")))
#
# tenure= employees.withColumn("tenure_month",months_between(current_date(),col("join_date")))
# tenure.show()

# Sample Data
# bookings_data = [("B001", "Paris", 2), ("B002", "Tokyo", 3)]
# packages_data = [("Paris", 1200), ("Tokyo", 1500)]
# bookings = spark.createDataFrame(bookings_data, ["booking_id", "destination", "num_travelers"])
# packages = spark.createDataFrame(packages_data, ["destination", "price_per_person"])
#
# bookings.show()
# packages.show()

# Sample Data
# trips_data = [
# ("D001", "completed"), ("D001", "canceled"), ("D001", "completed"),
# ("D002", "completed"), ("D002", "completed"), ("D003", "canceled")
# ]
# trips = spark.createDataFrame(trips_data, ["driver_id", "status"])
# total_trips= trips.groupBy("driver_id").agg(count("*").alias("total_trip"))
# cenncel_trip= trips.groupBy("driver_id").agg(count(when(col("status")=="canceled",1)).alias("Cencal_trip"))
# Tripcencel_rate= total_trips.join(cenncel_trip,"driver_id", "inner").withColumn("cencal_triprate", round(100*col("Cencal_trip")/col("total_trip"),2)).show()

# emp = [
# (1, "Ramesh Kumar", "IT-IND", "2023-01-15", 85000.0, 91),
# (2, "Suresh Patel", "HR-IND", "2022-06-10", 62000.0, 78),
# (3, "Anita Sharma", "FINANCE-IND", "2021-03-25", 98000.5, 88),
# (4, "Vikram Singh", "IT-IND", "2024-02-01", 72000.0, 65),
# (5, "Neha Verma", "HR-IND", "2020-11-18", -54000.0, 82),
# (6, None, "IT-IND", "2023-09-05", 56000.0, 95),
# (7, "Amit Joshi", "FINANCE-IND", "2019-07-12", 110000.0, 72)
# ]
# emp1= spark.createDataFrame(emp,["emp_id","emp_name","dept_country","joining_date","salary","performance_score"])
# # #1 .Replace NULL values in the emp_name column with "UNKNOWN" while keeping all non-NULL names unchanged.
# emp1.fillna({"emp_name":"UNKNOWN"}).show()
# emp1.withColumn("emp_name",coalesce(col("emp_name"),lit("UNKNOWN"))).show()

#. Convert the joining_date column from string format to a proper date data type.

# emp1.withColumn("joining_date",to_date("joining_date","yyyy-MM-dd")).show()

# emp1.withColumn("Sal_categories",
#                 when(col("salary")>=90000,"High")
#                 .when((col("salary")>=70000) & (col("salary")<90000),"medium")
#                 .otherwise("Low")
#                 ).show()

# emp_with_experience = emp1.withColumn(
#     "years_of_experience",
#     floor(months_between(current_date(), col("joining_date")) / 12)
# ).show()

# withincrme= emp1.withColumn("Increment_percentage",
#                 when(col("performance_score")>=90,20)
#                 .when((col("performance_score")>=80) & (col("performance_score")<=89),15)
#                 .when((col("performance_score")>=70) & (col("performance_score")<=79),10)
#                 .otherwise(5)
#                 ).withColumn("updated_salary",col("salary")*(1+col("Increment_percentage"))/100)
# withincrme.show()

# emp_with_category = emp1.withColumn(
#     "employee_category",
#     when(year(col("joining_date")) < 2021, "OLD")
#     .when(year(col("joining_date")).between(2021, 2023), "MID")
#     .otherwise("NEW")  # i.e., year > 2023
# )
# emp1.rdd.getNumPartitions()
# ll = list(rancodege(1, 10))
#
# print(list(i for i in ll))

# print(list(range(5))
a= list(range(1))
# a = list(range(-2, 3))

print(a)


import sys
print(sys.executable)
print(sys.version)