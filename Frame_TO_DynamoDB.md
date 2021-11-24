import sys
import json
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql.functions import to_date, date_format, concat, lit
from awsglue.dynamicframe import DynamicFrame
from pyspark.sql import functions as F
from pyspark.sql.functions import udf
from pyspark.sql.types import StringType
from pyspark.sql.functions import regexp_replace as rg1
from pyspark.sql.functions import regexp_replace as rg2
from pyspark.sql.functions import regexp_replace as rg3
from pyspark.sql.functions import regexp_replace as rg4
from pyspark.sql.functions import regexp_replace as rg5
from pyspark.sql.functions import regexp_replace as rg6
from pyspark.sql.functions import regexp_replace as rg7
from pyspark.sql.functions import regexp_replace as rg8
from pyspark.sql.functions import regexp_replace as rg9
from pyspark.sql.functions import regexp_replace as rg10
from pyspark.sql.functions import regexp_replace as rg11
from pyspark.sql.functions import regexp_replace as rg12
from pyspark.sql.functions import regexp_replace as rg13
from pyspark.sql.functions import regexp_replace as rg14
from pyspark.sql.functions import col



import time
import datetime 

## @params: [JOB_NAME]
args = getResolvedOptions(sys.argv, ['JOB_NAME'])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

  

datasource0 = glueContext.create_dynamic_frame.from_catalog(database = "oracleoffcloud", table_name = "gdp_vpes_appl_cand_csv_csv", transformation_ctx = "datasource0")

## @inputs: [frame = datasource0]
applymappingT1 = ApplyMapping.apply(frame = datasource0, mappings = [("col0", "string", "id", "string"), ("col2", "string", "Nom", "string"), ("col1", "string", "Description", "string")], transformation_ctx = "applymapping1")

print( "*** 1  *** " )

applymappingT2 = applymappingT1.toDF()
print( "*** 22  *** " )


applymapping1 = applymappingT2.withColumn('EstDesactive', lit(False)).withColumn("DateMAJ", F.concat( rg12( F.current_timestamp(), " ", "T") , lit( "082000Z") )   ).withColumn("Nom",  F.col('Description'))


print( "*** 332  *** " ) 
applymapping2 =  applymapping1.withColumn(  'Nom' , rg1( F.col('Nom'), 'Appel de projet ciblé Conversion GNS', 'ADP CONV') )
applymapping3 =  applymapping2.withColumn(  'Nom' , rg2( F.col('Nom'), 'Appel de projet ciblé TBC', 'ADP PLAC') )
applymapping4 =  applymapping3.withColumn(  'Nom' , rg3( F.col('Nom'), 'Projet antérieur à 2008 - Autochtones', 'PRJ ANT AUT 2008') )
applymapping5 =  applymapping4.withColumn(  'Nom' , rg4( F.col('Nom'), 'sous entente ou autoNome ', 'Pl. AUT ENT') )
applymapping6 =  applymapping5.withColumn(  'Nom' , rg5( F.col('Nom'), 'Projet de garderie non subventionnée ', 'PRJ ') )
applymapping7 =  applymapping6.withColumn(  'Nom' , rg6( F.col('Nom'), 'Optimisation et création de groupes', 'OPT') )
applymapping8 =  applymapping7.withColumn(  'Nom' , rg7( F.col('Nom'), 'Appel de projet', 'ADP') )
applymapping9 =  applymapping8.withColumn(  'Nom' , rg8( F.col('Nom'), 'Parents-étudiants','PE') )
applymapping10 = applymapping9.withColumn(  'Nom' , rg9( F.col('Nom'), 'Appel autochtone', 'ADP AUT') )
applymapping11 = applymapping10.withColumn( 'Nom' , rg10( F.col('Nom'), 'Projet antérieur à', 'PRJ ANT') )
applymapping12 = applymapping11.withColumn( 'Nom' , rg11( F.col('Nom'), 'Appel ciblé', 'ADP C') )
applymapping13 = applymapping12.withColumn( 'Nom' , rg12( F.col('Nom'), 'Optimisation', 'OPT') )


applymapping15 =  applymapping13.withColumn(  'Nom' , F.when( F.col('Nom').like('%Pl. autoch. sous entente ou autonome %'), 'Pl. AUT ENT').otherwise(F.col('Nom')))

## applymapping15.show(truncate=False)

print( "*** 2  *** " )

applymapping28 =  DynamicFrame.fromDF(applymapping15, glueContext, 'applymapping28').coalesce(1)

print( "*** 33  *** " )

datasink2 = glueContext.write_dynamic_frame.from_options(frame = applymapping28, connection_type = "s3", connection_options = {"path": "s3://bobgrossavecglue/ListeAppProjet_json"}, format = "json", transformation_ctx = "datasink2")


print( "*** 703  *** " )

glueContext.write_dynamic_frame_from_options(
    frame=applymapping28,
    connection_type="dynamodb",
    connection_options={
        "dynamodb.output.tableName": "GlueListeAppProjets",
        "dynamodb.throughput.write.percent": "1.0"
    }
)





print( "*** 3  *** " )
job.commit()