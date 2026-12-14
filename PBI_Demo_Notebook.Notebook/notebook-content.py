# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "24ddfffc-833e-408b-bfab-4f3a409b18ae",
# META       "default_lakehouse_name": "Demo_LH",
# META       "default_lakehouse_workspace_id": "a3515b99-9f9f-4f2d-89ab-3875c09f5668",
# META       "known_lakehouses": [
# META         {
# META           "id": "24ddfffc-833e-408b-bfab-4f3a409b18ae"
# META         }
# META       ]
# META     },
# META     "warehouse": {
# META       "default_warehouse": "8b245487-2ce2-a07f-454e-5ad7531934ae",
# META       "known_warehouses": [
# META         {
# META           "id": "8b245487-2ce2-a07f-454e-5ad7531934ae",
# META           "type": "Datawarehouse"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# ### Load DataFrameProcessor Class

# CELL ********************

%run DataFrameProcessor

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### Read CSV data
# Read data from a CSV with all columns as strings

# CELL ********************

df = spark.read.format("csv").option("header","true").load("abfss://a3515b99-9f9f-4f2d-89ab-3875c09f5668@onelake.dfs.fabric.microsoft.com/24ddfffc-833e-408b-bfab-4f3a409b18ae/Files/sample_datasets/city_safety_seattle.csv")
# df now is a Spark DataFrame containing CSV data from "abfss://a3515b99-9f9f-4f2d-89ab-3875c09f5668@onelake.dfs.fabric.microsoft.com/24ddfffc-833e-408b-bfab-4f3a409b18ae/Files/sample_datasets/city_safety_seattle.csv".
df.printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df.show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
