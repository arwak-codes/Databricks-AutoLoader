from pyspark.sql.functions import *

df = spark.readStream.format('cloudfiles')\
    .option('cloudFiles.format', 'parquet')\
        .option('cloudFiles.schemaLocation', 'abfss://mycontainer@storageacc.dfs.core.windows.net/autosink/check')\
            .load('abfss://mycontainer@storageacc.dfs.core.windows.net/autosource')

df.writeStream.format('parquet')\
    .option('checkpointLocation','abfss://mycontainer@storageacc.dfs.core.windows.net/autosink/check')\
        .trigger(processingTime = '10 seconds')\
            .start('abfss://mycontainer@storageacc.dfs.core.windows.net/autosink/data')
