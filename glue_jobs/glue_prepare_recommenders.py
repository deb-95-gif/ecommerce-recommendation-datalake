from awsglue.context import GlueContext
from pyspark.context import SparkContext
from awsglue.utils import getResolvedOptions
from awsglue.job import Job
from pyspark.sql.functions import col, from_unixtime
import sys

args = getResolvedOptions(sys.argv, ['JOB_NAME', 'RAW_PATH', 'OUTPUT_PATH'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

raw_path = args['RAW_PATH']
output_path = args['OUTPUT_PATH']

# read events (assumes json lines)
events = spark.read.option('multiLine', False).json(raw_path)

# minimal cleaning
events_clean = (
    events.dropna(subset=['user_id','item_id'])
          .withColumn('event_ts', from_unixtime(col('timestamp')).cast('timestamp'))
)

# derive simple interaction features
interactions = (
    events_clean.groupBy('user_id','item_id')
                .agg({'event_type':'count'})
                .withColumnRenamed('count(event_type)','interaction_count')
)

# write training-ready parquet files
(interactions.repartition(50)
             .write
             .mode('overwrite')
             .parquet(output_path))

job.commit()
