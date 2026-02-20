# Databricks notebook source
# MAGIC %md ### Invoke Notebook

# COMMAND ----------

month = "202501"

returnedValue = dbutils.notebook.run(    
                                        "Facts/Process Yellow Taxi Rides",     # Notebook to run
                                    
                                        300,                                   # Timeout in seconds
                                    
                                        {"ProcessMonth": month}                # Parameters (widgets)
                                    )

print (returnedValue)
