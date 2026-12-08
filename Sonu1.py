print("Jai Sri RAM")
import  os
os.environ["PYSPARK_PYTHON"] = "C:/Users/Sonu Kumar Singh/AppData/Local/Programs/Python/Python310/python.exe"

from pyspark import SparkConf,SparkContext
from pyspark.sql import SparkSession
sc = SparkContext("local[*]","JAI_SRI_RAM")

spark= SparkSession.Builder()\
    .appName("SONU")\
    .master("local[*]")\
    .getOrCreate()
from pyspark.sql.types import StructField, StructType,StringType, IntegerType

pgschema= StructType([
    StructField("id", IntegerType(), nullable= True),
    StructField("Name", StringType(), nullable= True),
    StructField("Salary", IntegerType(), nullable= True),
    StructField("City", StringType(), nullable= True)
])

df= spark.read\
    .format("csv")\
    .option("path",r"D:\Sonu Study Meterials\CSV test file\orders.csv")\
    .schema(pgschema)\
    .load()

df.show()
df.printSchema()

df.write\
    .format("csv")\
    .option("path",r"D:\Sonu Study Meterials\CSV test file\ordersoutput11.csv")\
    .save()