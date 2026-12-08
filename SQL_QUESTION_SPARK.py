from atexit import register

print("Jai Sri RAM")
import  os
os.environ["PYSPARK_PYTHON"] = "C:/Users/Sonu Kumar Singh/AppData/Local/Programs/Python/Python310/python.exe"
from pyspark.sql.window import *
from pyspark.sql import SparkSession
from pyspark import SparkContext, SparkConf
from pyspark.sql.functions import *
from datetime import date
spark= SparkSession.Builder()\
    .appName("test2")\
    .master("local[*]")\
    .getOrCreate()

employees_data = [
    (1, "Alice", 90000, 101, None, date(2025, 10, 1)),   # CEO
    (2, "Bob", 60000, 101, 1, date(2026, 1, 15)),        # Reports to Alice
    (3, "Charlie", 70000, 102, 1, date(2025, 12, 10)),   # Reports to Alice
    (4, "David", 50000, 102, 3, date(2026, 2, 20)),      # Reports to Charlie
    (5, "Eva", 60000, 103, 2, date(2025, 11, 5)),        # Reports to Bob
    (6, "Frank", 60000, 103, 2, date(2026, 3, 1)),       # Reports to Bob
    (7, "Grace", 75000, 101, 1, date(2025, 9, 25)),      # Reports to Alice
]

employees_schema = ["id", "name", "salary", "department_id", "manager_id", "join_date"]
employees_df = spark.createDataFrame(employees_data, employees_schema)
departments_data = [
    (101, "Engineering"),
    (102, "Finance"),
    (103, "HR"),
    (104, "Legal")  # No employees
]
departments_schema = ["department_id", "department_name"]
departments_df = spark.createDataFrame(departments_data, departments_schema)
# departments_df.show()


# departments_df.drop_duplicates(subset=["department_id"]).show()

departments_df.createOrReplaceTempView("sonu")
# spark.sql("select * from sonu").show()

departments_df.history()