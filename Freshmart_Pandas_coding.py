# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
#Importing libraries
import pandas as pd
import numpy as np
import matplotlib.pyplot as plt
import seaborn as sns



# COMMAND ----------

#Ingesting Freshmart into Pandas

transactions_fresh_mart_dataset_1_1_df=spark.table("freshmart_catalog.freshmart_schema.transactions_fresh_mart_dataset_1_1")#retrieving the table
transactions_fresh_mart_dataset_1_1_df=transactions_fresh_mart_dataset_1_1_df.toPandas()#Coverting the table to pandas df
#

stores_fresh_mart_dataset_1_3_df=spark.table("freshmart_catalog.freshmart_schema.stores_fresh_mart_dataset_1_3")
stores_fresh_mart_dataset_1_3_df=stores_fresh_mart_dataset_1_3_df.toPandas()

stockouts_fresh_mart_dataset_1_3_df=spark.table("freshmart_catalog.freshmart_schema.stockouts_fresh_mart_dataset_1_3")
stockouts_fresh_mart_dataset_1_3_df=stockouts_fresh_mart_dataset_1_3_df.toPandas()



# COMMAND ----------

#Confirming the data is in pandas
transactions_fresh_mart_dataset_1_1_df.head(5)
stores_fresh_mart_dataset_1_3_df.head(5)
stockouts_fresh_mart_dataset_1_3_df.head(5)

# COMMAND ----------

print("transactions_fresh_mart_dataset_1_1",type(transactions_fresh_mart_dataset_1_1_df))
print("stores_fresh_mart_dataset_1_3",type(stores_fresh_mart_dataset_1_3_df))
print("stockouts_fresh_mart_dataset_1_3",type(stockouts_fresh_mart_dataset_1_3_df))

# COMMAND ----------

#Understanding the Data

transactions_fresh_mart_dataset_1_1_df.shape
stockouts_fresh_mart_dataset_1_3_df.shape
stores_fresh_mart_dataset_1_3_df.shape

# COMMAND ----------

display(transactions_fresh_mart_dataset_1_1_df)#displying entire table-transaction
display(stockouts_fresh_mart_dataset_1_3_df)
display(stores_fresh_mart_dataset_1_3_df)

# COMMAND ----------

#show the first 5 rows
transactions_fresh_mart_dataset_1_1_df.head(5)
stores_fresh_mart_dataset_1_3_df.head(5)
stockouts_fresh_mart_dataset_1_3_df.head(5)


# COMMAND ----------

#showing the last 5 rows
transactions_fresh_mart_dataset_1_1_df.tail(5)
stockouts_fresh_mart_dataset_1_3_df.tail(5)
stores_fresh_mart_dataset_1_3_df.tail(5)

# COMMAND ----------

#checking columns on the table 
transactions_fresh_mart_dataset_1_1_df.columns
stockouts_fresh_mart_dataset_1_3_df.columns
stores_fresh_mart_dataset_1_3_df.columns



# COMMAND ----------

#checking data type
transactions_fresh_mart_dataset_1_1_df.dtypes
stockouts_fresh_mart_dataset_1_3_df.dtypes
stores_fresh_mart_dataset_1_3_df.dtypes

# COMMAND ----------

#callout or list a column in a table
transactions_fresh_mart_dataset_1_1_df["transaction_id"]

stores_fresh_mart_dataset_1_3_df["store_id"]

stockouts_fresh_mart_dataset_1_3_df["stockout_id"]
#finding the number of unique values in a column
transactions_fresh_mart_dataset_1_1_df["transaction_id"]

# COMMAND ----------

transactions_fresh_mart_dataset_1_1_df.info()
stockouts_fresh_mart_dataset_1_3_df.info()
stores_fresh_mart_dataset_1_3_df.info()

# COMMAND ----------



# COMMAND ----------



# COMMAND ----------



# COMMAND ----------



# COMMAND ----------



# COMMAND ----------

