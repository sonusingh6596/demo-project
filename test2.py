from sqlite3 import Date
from sys import excepthook
import os
from datetime import date
from setuptools.command.alias import alias

#from pyspark.pandas import options

os.environ["PYSPARK_PYTHON"] = "C:/Users/Sonu Kumar Singh/AppData/Local/Programs/Python/Python310/python.exe"
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, lit, initcap, count, sum, avg, max, min, round, current_date
from pyspark.sql.types import StructType, StructField, IntegerType, StringType


spark = SparkSession.Builder() \
    .appName("spark-program") \
    .master("local[*]") \
    .getOrCreate()
#
# # ddlschema = "id int,name string,salary int,city string"
#
# try:
#     pgschema = StructType([
#         StructField("id", IntegerType(), nullable=True),
#         StructField("name", StringType(), nullable=True),
#         StructField("salary", IntegerType(), nullable=True),
#         StructField("city", StringType(), nullable=True)
#     ])
#     def readingdata():
#         return spark.read \
#            .format("csv") \
#            .option("header", True) \
#            .option("path", "D:/Sonu Study Meterials/CSV test file/orders.csv") \
#            .load()
# # df.select(col("id"), col("name"), col("salary"), col("city"),
# #               when(col("salary") > 500, lit("Rich")).otherwise(lit("Poor")).alias("status")).show()
#
#     def statusMethod(df):
#            return df.select(
#                col("id"),
#                col("name"),
#                col("salary"),
#                col("city"),
#                when(col("salary")>800,lit("rich"))
#                .when((col("salary")>500) & (col("salary")<=800),lit("medium"))
#                .otherwise(lit("poor"))
#                .alias("status")
#            )
#
#     df2 = readingdata()
#     statusMethod(df2).show()
#
#
# except FileNotFoundError as e:
#            print("file not found")
# except Exception as e:
#     print("any error",e)
#
# finally:
#     print("closing connectiton")
#     spark.stop()
#-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------
#
# data = [(1, "AJAY", 28),(2, "VIJAY", 35),(3, "MANOJ", 15)]
# schema = ["id", "name", "age"]
#
# df = spark.createDataFrame(data,schema)
#
# df2 = df.withColumn("Is_AUDULT",
#                     when(
#                         col("age") >=15, lit("TRUE")
#                     ).otherwise(lit("False"))
#                     )

# customers = spark.createDataFrame([
#     (1, "john@gmail.com"),
#     (2, "jane@yahoo.com"),
#     (3, "doe@hotmail.com")
# ]).toDF("customer_id", "email")
#
# df = customers.withColumn("Email_Provider",
#                           when(col("email").contains("gmail"), lit("Gmail"))
#                           .when(col("email").contains("yahoo"), lit("Yahoo"))
#                           .otherwise("Other")
#                           ).show()
#
# employees = spark.createDataFrame([
#     ("karthik", 62),
#     ("neha", 50),
#     ("priya", 30),
#     ("mohan", 65),
#     ("ajay", 40),
#     ("vijay", 47),
#     ("veer", 55),
#     ("aatish", 30),
#     ("animesh", 75),
#     ("nishad", 60)
# ]).toDF("name", "hours_worked")
#
#
# df2 = employees.select(
#     initcap(col("name")).alias ("Name"), col("hours_worked"),
# when(
#     (col("hours_worked") > 60), lit("Excessive Overtime")
# )
# .when(
#     (col("hours_worked") >= 40) & (col("hours_worked") <= 60), lit("Standard Overtime")
# )
# .otherwise("No overtime").alias ("overtime_status")
# ).groupBy("overtime_status").agg(count(col("name")))
# df2.show()

# customers = spark.createDataFrame([
#   ("karthik", 22),
#   ("neha", 28),
#   ("priya", 40),
#   ("mohan", 55),
#   ("ajay", 32),
#   ("vijay", 18),
#   ("veer", 47),
#   ("aatish", 38),
#   ("animesh", 60),
#   ("nishad", 25)
# ]).toDF("name", "age")
#
#
# df2 = customers.select(
#     initcap(col("name")).alias("name"),col("age"),
# when(
#     (col("age") <25),lit("adust")
# )
# .when(
#     (col("age")<=45) & (col("age")>=25),lit("adult")
#         )
# .otherwise("senior").alias("age group")
# ).groupBy("age group").agg(count(col("name")))
#
# df2.show()
#
# vehicles = spark.createDataFrame([
#   ("CarA", 30),
#   ("CarB", 22),
#   ("CarC", 18),
#   ("CarD", 15),
#   ("CarE", 10),
#   ("CarF", 28),
#   ("CarG", 12),
#   ("CarH", 35),
#   ("CarI", 25),
#   ("CarJ", 16)
# ]).toDF("vehicle_name", "mileage")
#
# df2 = vehicles.select(
#     col("vehicle_name"),col("mileage"),
#     when(
#         (col("mileage")>25),lit("hight eficicency")
#       )
#     .when(
#         (col("mileage")>=15) & (col("mileage")<=25), lit("Modrate eff")
#         )
#     .otherwise("low eff").alias("milageeff")
#     ).show()

# students = spark.createDataFrame([
#       ("karthik", 95),
#       ("neha", 82),
#       ("priya", 74),
#       ("mohan", 91),
#       ("ajay", 67),
#       ("vijay", 80),
#       ("veer", 85),
#       ("aatish", 72),
#       ("animesh", 90),
#       ("nishad", 60)
#     ]).toDF("name", "score")
#
# df2 =students.select(
#     col("name"),col("score"),
# when(
#     (col("score")>=90),lit("Excellent")
#   )
# .when(
#     (col("score")<=90) & (col("score")<=75),lit("good")
#     )
# .otherwise("Need approvement").alias("Grade certification")
# ).groupBy("Grade certification").agg(count(col("name")))
#
# df2.show()
#
# inventory = spark.createDataFrame([
#     ("ProductA", 120),
#     ("ProductB", 95),
#     ("ProductC", 45),
#     ("ProductD", 200),
#     ("ProductE", 75),
#     ("ProductF", 30),
#     ("ProductG", 85),
#     ("ProductH", 100),
#     ("ProductI", 60),
#     ("ProductJ", 20)
# ]).toDF("product_name", "stock_quantity")
#
#
# df2 = inventory.select(
#     col("product_name"), col("stock_quantity"),
#     when(
#         (col("stock_quantity") >= 100), lit("Overstocked")
#     )
#     .when(
#         (col("stock_quantity") <= 100) &  (col("stock_quantity") >= 50), lit("normal")
#     )
#     .otherwise("Low stock"). alias("Stocks_levels")
# ).groupBy("Stocks_levels").agg(sum(col("stock_quantity"))).alias("Totalstockcount")
#
# df2.show()
# employees1 =spark.createDataFrame([
#       ("karthik", "Sales", 85),
#       ("neha", "Marketing", 78),
#       ("priya", "IT", 90),
#       ("mohan", "Finance", 65),
#       ("ajay", "Sales", 55),
#       ("vijay", "Marketing", 82),
#       ("veer", "HR", 72),
#       ("aatish", "Sales", 88),
#       ("animesh", "Finance", 95),
#       ("nishad", "IT", 60)
#     ]).toDF("name", "department","performance_score")
#
# df2 = employees1.select(
#     (col("name")),(col("department")),(col("performance_score")),
#   when(
#       (col("department").isin("Sales","Marketing")) & (col("performance_score")>=80),.20*100
#   )
#     .when(
#       (col("performance_score")>=70),.15*100
#     )
#     .otherwise("no-bonas").alias("bonas acclocation")
# ).groupBy("department").agg(sum(col("bonas acclocation")))
#
# df2.show()
# inventory =spark.createDataFrame ([
#       ("ProductA", 120),
#       ("ProductB", 95),
#       ("ProductC", 45),
#       ("ProductD", 200),
#       ("ProductE", 75),
#       ("ProductF", 30),
#       ("ProductG", 85),
#       ("ProductH", 100),
#       ("ProductI", 60),
#       ("ProductJ", 20)
#     ]).toDF("product_name", "stock_quantity")
#
# df2 = inventory.select(
#     (col("product_name")),(col("stock_quantity")),
#       when(
#           (col("stock_quantity")>=100),lit("Overstocked")
#       )
#         .when(
#           (col("stock_quantity")<=100) & (col("stock_quantity")>=50),lit("normal")
#         )
#         .otherwise("Low stock").alias("Stocks_levels")
#     ).groupBy("Stocks_levels").agg(sum(col("stock_quantity"))).alias("Totalstockcount")
#
# df2.show()
# employees =spark.createDataFrame ([
#       ("karthik", "Sales", 85),
#       ("neha", "Marketing", 78),
#       ("priya", "IT", 90),
#       ("mohan", "Finance", 65),
#       ("ajay", "Sales", 55),
#       ("vijay", "Marketing", 82),
#       ("veer", "HR", 72),
#       ("aatish", "Sales", 88),
#       ("animesh", "Finance", 95),
#       ("nishad", "IT", 60)
#     ]).toDF("name", "department", "performance_score")
#
# df2 = employees.select(
#     (col("name")),(col("department")),(col("performance_score")),
#     when(
#         (col("department").isin("Sales","Marketing")) & (col("performance_score")>=80),.20*100
#   )
#     .when(
#             (col("performance_score")>=70),.15*100
#     )
#         .otherwise("no-bonas").alias("bonas acclocation")
#     ).groupBy("department").agg(sum(col("bonas acclocation")))
#
# df2.show()
#
# products = spark.createDataFrame([
#     ("Laptop", "Electronics", 120, 45),
#     ("Smartphone", "Electronics", 80, 60),
#     ("Tablet", "Electronics", 50, 72),
#     ("Headphones", "Accessories", 110, 47),
#     ("Shoes", "Clothing", 90, 55),
#     ("Jacket", "Clothing", 30, 80),
#     ("TV", "Electronics", 150, 40),
#     ("Watch", "Accessories", 60, 65),
#     ("Pants", "Clothing", 25, 75),
#     ("Camera", "Electronics", 95, 58)
# ]).toDF("product_name", "category", "return_count", "satisfaction_score")
#
# df2 = products.select(
#     col("category"),
#     when(
#         (col("return_count") >= 100) & (col("satisfaction_score") < 50), lit("high RR")
#     )
#     .when(
#         (col("return_count") <= 100)  & (col("return_count") >= 50)  &
#         (col("satisfaction_score") >= 70)  & (col("satisfaction_score") <= 50), lit("Moderate Return Rate")
#     )
#     .otherwise("Low Return Rate").alias ("retruen_rate")
# ).groupBy("category").agg(count(col("retruen_rate")).alias ("count_of_rate"))
# df2.show()

# customers =spark.createDataFrame([
#   ("karthik", "Premium", 1050, 32),
#   ("neha", "Standard", 800, 28),
#   ("priya", "Premium", 1200, 40),
#   ("mohan", "Basic", 300, 35),
#   ("ajay", "Standard", 700, 25),
#   ("vijay", "Premium", 500, 45),
#   ("veer", "Basic", 450, 33),
#   ("aatish", "Standard", 600, 29),
#   ("animesh", "Premium", 1500, 60),
#   ("nishad", "Basic", 200, 21)
# ]).toDF("name", "membership", "spending", "age")
# df2 =customers.select(
#     (col("spending")),
#     when(
#         (col("spending")>=1000) & (col("membership")=="Premium"),lit("high_spender")
#       )
#     .when(
#         (col("spending")<=1000) & (col("spending")>=500) &
#         (col("membership")=="Standard"),lit("low_spender")
#     ).otherwise("low").alias("Spender")
# ).groupBy("Spender").agg(sum(col("spending")).alias("spends"))
# df2.show()
# orders = spark.createDataFrame([
#       ("Order1", "Laptop", "Domestic", 2),
#       ("Order2", "Shoes", "International", 8),
#       ("Order3", "Smartphone", "Domestic", 3),
#       ("Order4", "Tablet", "International", 5),
#       ("Order5", "Watch", "Domestic", 7),
#       ("Order6", "Headphones", "International", 10),
#       ("Order7", "Camera", "Domestic", 1),
#       ("Order8", "Shoes", "International", 9),
#       ("Order9", "Laptop", "Domestic", 6),
#       ("Order10", "Tablet", "International", 4)
#    ] ).toDF("order_id", "product_type", "origin", "delivery_days")
#
# df2 = orders.select(
#     (col("product_type")),
#
#       when(
#           (col("delivery_days")>7) & (col("origin")=="International"),lit("Delayed")
#       )
#         .when(
#           (col("delivery_days")>=3) & (col("delivery_days")<=7),lit("On_time")
#         )
#         .otherwise("fast").alias("Order_ctegory")
# ).groupBy("product_type").agg(count(col("Order_ctegory")).alias("count of order category"))
#
# df2.show()


# electricityUsage = spark.createDataFrame([
#       ("House1", 550, 250),
#       ("House2", 400, 180),
#       ("House3", 150, 50),
#       ("House4", 500, 200),
#       ("House5", 600, 220),
#       ("House6", 350, 120),
#       ("House7", 100, 30),
#       ("House8", 480, 190),
#       ("House9", 220, 105),
#       ("House10", 150, 60)
#      ] ).toDF("household", "kwh_usage", "total_bill")
#
# DF1 =electricityUsage.withColumn("usees_status",
#   when(
#       (col("kwh_usage")>500) & (col("total_bill")>200), lit("high")
#   )
#   .when(
#       (col("kwh_usage")>=200) & (col("kwh_usage")<=500) &
#       (col("total_bill")>=100) & (col("total_bill")<=200),lit("medium")
#   )
#     .otherwise("Low")
# )
# cond1 = DF1.groupBy("usees_status").agg(count(col("household")).alias("countofhousehold"))
# cond1.show()
# df2 = DF1.filter(
#     (col("usees_status")=="high")
# ).agg(max(col("total_bill")))
# df2.show()
#
# df3 = DF1.filter(
#     (col("usees_status")=="medium")
# ).agg(avg(col("kwh_usage")))
# df3.show()
# df4 = DF1.filter(
#     (col("usees_status")=="Low") & (col("kwh_usage")>=300)
#      ).agg(count(col("kwh_usage")))
# df4.show()
# employees = spark.createDataFrame([
#   ("karthik", "IT", 110000, 12, 88),
#   ("neha", "Finance", 75000, 8, 70),
#   ("priya", "IT", 50000, 5, 65),
#   ("mohan", "HR", 120000, 15, 92),
#   ("ajay", "IT", 45000, 3, 50),
#   ("vijay", "Finance", 80000, 7, 78),
#   ("veer", "Marketing", 95000, 6, 85),
#   ("aatish", "HR", 100000, 9, 82),
#   ("animesh", "Finance", 105000, 11, 88),
#   ("nishad", "IT", 30000, 2, 55)
# ]).toDF("name", "department", "salary", "experience", "performance_score")
#
# df = employees.withColumn("Salary_band",
#                           when(
#                               (col("salary")>100000) & (col("experience") >10),lit("senior")
#                           )
#                           .when(
#                               (col("salary")>50000) & (col("salary")<100000) &
#                               (col("experience") >5) &
#                               (col("experience")>10) , lit("Mid_level")
#                           )
#                           .otherwise("junior")
#                           )
# df2 = df.groupBy("department").agg(count(col("Salary_band")).alias("bandwisecount"))
# df2.show()
# df3 = (df.groupBy("Salary_band").agg(avg(col("performance_score")).alias("avgperformence"))
# .filter(
#     (col("avgperformence") >80)
# ))
# df3.show()
# df4 = df.filter(
#     (col("Salary_band")) =="Mid_level"
# )
# df4.show()
# productSales = spark.createDataFrame([
#   ("Product1", 250000, 5),
#   ("Product2", 150000, 8),
#   ("Product3", 50000, 20),
#   ("Product4", 120000, 10),
#   ("Product5", 300000, 7),
#   ("Product6", 60000, 18),
#   ("Product7", 180000, 9),
#   ("Product8", 45000, 25),
#   ("Product9", 70000, 15),
#   ("Product10", 10000, 30)
# ]).toDF("product_name", "total_sales", "discount")
#
# df = productSales.withColumn("product_class",
#                              when(
#                                  (col("total_sales") >200000) & (col("discount") <10),lit("top_seller")
#                              )
#                              .when(
#                                  (col("total_sales") <= 200000) &
#                                  (col("total_sales") >100000),lit("modrate")
#                              )
#                              .otherwise("Low_seller")
#                              )
# productcount_for_each_class = df.groupBy("product_class").agg(count(col("product_name")).alias("product_count"))
# productcount_for_each_class.show()
# maxsales_in_top_sellse =df.filter(
#     (col("product_class")=="top_seller")
#     ).agg(max(col("total_sales")).alias("max_sales"))
# maxsales_in_top_sellse.show()
#
# mindisc_in_top_sellse = df.filter(
#     (col("product_class")=="modrate")
# ).agg(min(col("discount")).alias("min_disc"))
# mindisc_in_top_sellse.show()
# product = df.filter(
#     (col("total_sales")<=50000) & (col("discount")>15) & (col("product_class") =="Low_seller")
# )
# product.show()
# employeeProductivity = spark.createDataFrame([
#   ("Emp1", 85, 6),
#   ("Emp2", 75, 4),
#   ("Emp3", 40, 1),
#   ("Emp4", 78, 5),
#   ("Emp5", 90, 7),
#   ("Emp6", 55, 3),
#   ("Emp7", 80, 5),
#   ("Emp8", 42, 2),
#   ("Emp9", 30, 1),
#   ("Emp10", 68, 4)
# ]).toDF("employee_id", "productivity_score", "project_count")
#
# df =employeeProductivity.withColumn("class_performer",
#                                     when(
#                                         (col("productivity_score") >80)
#                                         & (col("project_count")>5) ,lit("high")
#                                   )
#                                     .when(
#                                         (col("productivity_score")>60)
#                                          & (col("productivity_score")<80) ,lit("Medium")
#                                     )
#                                     .otherwise("Low")
#                                 )
# df2 = df.groupBy("class_performer").agg(count(col("employee_id")).alias("emp_count_per_class"))
# df2.show()
# df3 = df.filter(
#     (col("class_performer") =="high")
# ).agg(avg(col("productivity_score")))
# df3.show()
# df4 = df.filter(
#     (col("class_performer") =="Medium")
# ).agg(min(col("productivity_score")))
# df4.show()
# df5 = df.filter(
#     (col("class_performer") =="Low") & (col("productivity_score")<50) &
#                                        (col("project_count")<2)
#  )
# df5.show()

# transactions = spark.createDataFrame([
#       ("Account1", "2024-11-01", 12000, 6, "Savings"),
#       ("Account2", "2024-11-01", 8000, 3, "Current"),
#       ("Account3", "2024-11-02", 2000, 1, "Savings"),
#       ("Account4", "2024-11-02", 15000, 7, "Savings"),
#       ("Account5", "2024-11-03", 9000, 4, "Current"),
#       ("Account6", "2024-11-03", 3000, 1, "Current"),
#       ("Account7", "2024-11-04", 13000, 5, "Savings"),
#       ("Account8", "2024-11-04", 6000, 2, "Current"),
#       ("Account9", "2024-11-05", 20000, 8, "Savings"),
#       ("Account10", "2024-11-05", 7000, 3, "Savings")
#     ]).toDF("account_id", "transaction_date", "amount", "frequency", "account_type")
#
# df = transactions.withColumn("Risk_class",
# when(
#     (col("amount") >10000) & (col("frequency")> 5), lit("high")
#   )
# .when(
#     (col("amount") < 10000) &  (col("amount") >5000) &
#     (col("frequency")> 2) & (col("frequency")> 5),lit("Moderate")
#     )
#     .otherwise("Low")
# )
# df2 = df.groupBy("Risk_class").agg(count(col("frequency")))
# df2.show()
# df3 = df.filter(
#     (col("Risk_class") =="high")
# ).groupBy("account_id").agg(sum(col("amount")).alias("amount_tracneted"))
# df3.show()
# df4 = df.filter(
#     (col("Risk_class") =="Moderate") &
#     (col("account_type") =="Savings") &
#     (col("amount") >7500)
#     )
# df4.show()
# patients = spark.createDataFrame([
#       ("Patient1", 62, 10, 3, "ICU"),
#       ("Patient2", 45, 25, 1, "General"),
#       ("Patient3", 70, 8, 2, "ICU"),
#       ("Patient4", 55, 18, 3, "ICU"),
#       ("Patient5", 65, 30, 1, "General"),
#       ("Patient6", 80, 12, 4, "ICU"),
#       ("Patient7", 50, 40, 1, "General"),
#       ("Patient8", 78, 15, 2, "ICU"),
#       ("Patient9", 40, 35, 1, "General"),
#       ("Patient10", 73, 14, 3, "ICU")
#     ]).toDF("patient_id", "age", "readmission_interval", "icu_admissions", "admission_type")
#
# df = patients.withColumn("Readmmistion_rish",
# when(
#     (col("readmission_interval") <15) & (col("age") >=60),lit("high")
#   )
# .when(
#     (col("readmission_interval") >=15) &  (col("readmission_interval") <50),lit("Moderate")
# )
# .otherwise("Low")
# )
# df1 = df.groupBy("Readmmistion_rish").agg(count(col("patient_id")).alias("patisnet_count"))
# df1.show()
# df2 = df.filter(
#     (col("Readmmistion_rish") =="Moderate")
#     ).agg(round(avg(col("readmission_interval")),1).alias("avg interval "))
# df2.show()
# df3 = df.filter(
#     (col("Readmmistion_rish") =="Moderate") &
#     (col("icu_admissions") >2)
#     )
# df3.show()

#
# students =spark.createDataFrame([
#   ("Student1", 70, 45, 60, 65, 75),
#   ("Student2", 80, 55, 58, 62, 67),
#   ("Student3", 65, 30, 45, 70, 55),
#   ("Student4", 90, 85, 80, 78, 76),
#   ("Student5", 72, 40, 50, 48, 52),
#   ("Student6", 88, 60, 72, 70, 68),
#   ("Student7", 74, 48, 62, 66, 70),
#   ("Student8", 82, 56, 64, 60, 66),
#   ("Student9", 78, 50, 48, 58, 55),
#   ("Student10", 68, 35, 42, 52, 45)
# ]).toDF("student_id", "attendance_percentage", "math_score", "science_score", "english_score",
#   "history_score")
# df = students.withColumn("risk_class",
# when(
#     (col("attendance_percentage") <lit(75)) & ((col("math_score")+col("science_score")+col("english_score"))/lit(3) <50), lit("At_risk")
#       )
# .when(
#     (col("attendance_percentage") >lit(75)) & (col("attendance_percentage") <lit(85)), lit("Moderate")
#         )
# .otherwise("Low")
#                          )
# df2 = df.groupBy("risk_class").agg(count(col("student_id")).alias("student_count"))
# df2.show()
# df3 = df.filter(
#     (col("risk_class")=="At_risk")
# ).agg(avg(col("math_score")+col("science_score")+col("english_score")).alias("avg_score"))
# df3.show()
#
# df4 = df.filter(
#     (col("risk_class")=="Moderate") & (col("math_score") >lit(70)) | (col("science_score") >lit(70)) | (col("english_score") >lit(70))
# )

olddata =spark.createDataFrame([
      (1,"maggi",55),
      (2,"colgate",76),
      (3,"pen",79)
    ]).toDF("Id","PNAME", "Price"
    )

newdata =spark.createDataFrame([
      (1,"maggi",65),
      (2,"colgate",76),
      (3,"pen",79),
      (4,"copy",76)
    ]).toDF("Id","PNAME", "Price"
    )

# Updated record

updatedrecord = (((olddata.alias("OD").join(
    newdata.alias("ND"),col("OD.ID")==col("ND.ID"),"inner")
                   .filter(col("ND.Price")!=col("OD.Price"))
                   .select( col("ND.Id"),col("ND.PNAME"),col("ND.Price"))
                   .withColumn("flag",lit(1))
                   .withColumn("start_date",current_date())
                   .withColumn("end_date",lit("9999-12-31")))
))
updatedrecord.show()
#     # // expaired record
#     val expaired_record = olddata.as("OD")
#       .join(
#         newdata.as("ND"),newdata("Id")===olddata("Id"),"inner"
#       ).filter(
#         col("ND.Price")=!=col("OD.Price")
#       )
#       .select(
#         col("OD.Id"),col("OD.PNAME"),col("OD.Price")
#       )
#
#     val expairednewversiton = expaired_record.withColumn("flag",lit(0))
#       .withColumn("Start_date",current_date())
#       .withColumn("end_date",current_date())
#
#
# // newly arrived record
# val newlyriveddata = newdata.as("ND").join(
#   olddata.as("OD"),olddata("Id")===newdata("Id"),"leftanti")
#   .withColumn("flag",lit("1"))
#   .withColumn(
#     "start_date",current_date())
#   .withColumn(
#     "end_date",lit(Date.valueOf("9999-12-31"))
#   )
#
#
#
# /// unchanged record
#
#    val  unchagnedrecord = olddata.join(
#      updatedrecord,updatedrecord.col("id")===olddata.col("Id"),"leftanti"
#    )
#      .withColumn(
#        "flag",lit("1"))
#      .withColumn(
#        "start_date",current_date())
#      .withColumn(
#        "end_date",lit(Date.valueOf("9999-12-31"))
#      )
#
# final_data = newvesionupdatedrecord.union(expairednewversiton).union(unchagnedrecord).union(newlyriveddata)
# final_data.show()
#
#



