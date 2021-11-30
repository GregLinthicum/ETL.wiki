[Ajout d'un point de terminaison de développement](https://docs.aws.amazon.com/fr_fr/glue/latest/dg/add-dev-endpoint.html)

[Creating and Using a Jupyter Instance on AWS (with AMI)](https://d0.awsstatic.com/WWPS/pdf/AWS_Jupyter_Instance_Whitepaper_v6.pdf)

Boto 3: AWS Python SDK
Boto 3 is AWS’ Python Software Development Kit (SDK). It supports Python 2.6.5+, 2.7 and 3.3+. With it you can easily integrate Python applications, libraries or scripts with over 50 AWS services. It includes many specific service features, such as allowing multi-part transfers for S3 or simplified query conditions or DynamoDB.


[SparkSQL](https://spark.apache.org/docs/latest/sql-ref-syntax.html#data-retrieval-statements)

[Correlated Scalar Subquery in SparkSQL](https://dwgeek.com/apache-spark-sql-supported-subqueries-and-examples.html/#:~:text=Spark%20SQL%20supports%20writing%20a%20subquery%20in%20a,value%20from%20the%20query%20in%20a%20WHERE%20clause.)  
A correlated scalar subquery is a subquery that returns exactly one column value from one row and refers column from the parent table. The Correlated scalar subqueries must be aggregated. You should use aggregate function, for example, MAX in our following example.

SELECT col1,
       COALESCE ((SELECT Max(col2)
                  FROM   t1
                  WHERE  t1.col1 = t2.col1), 0) AS col2
FROM   t2;

|col1|col2|
|----|----|
|1   |1   |
|2   |2   |
|3   |3   |

==========================================

[Spark to DynamoDB](https://stackoverflow.com/questions/53044026/how-to-write-pyspark-dataframe-to-dynamodb-table)
Here is how it can be done:

Create a temporary hive table like

CREATE TABLE TEMP(
        column1 type,
        column2 type...)
 STORED AS ORC;

Run your pySpark job and write your data to it

dataframe.createOrReplaceTempView("df")
spark.sql("INSERT OVERWRITE TABLE temp SELECT * FROM df")

Create the dynamo connector table

CREATE TABLE TEMPTODYNAMO(
    column1 type,
    column2 type...)
STORED BY 'org.apache.hadoop.hive.dynamodb.DynamoDBStorageHandler'
TBLPROPERTIES ("dynamodb.table.name" = "temp-to-dynamo",
"dynamodb.column.mapping" = "column1:column1,column2:column2...";

Overwrite that table with your temp table

INSERT OVERWRITE TABLE TEMPTODYNAMO SELECT * FROM TEMP;

=====================

## You can add the following lines to your Glue ETL script:
glueContext.write_dynamic_frame.from_options(frame =DynamicFrame.fromDF(df, glueContext, "final_df"), connection_type = "dynamodb", connection_options = {"tableName": "pceg_ae_test"})
## df should be of type DynamicFrame

=========================
[docs.aws.amazon](https://docs.aws.amazon.com/en_en/glue/latest/dg/aws-glue-programming-etl-dynamo-db-cross-account.html)

For a read and cross-account write across regions:

import sys
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
 
args = getResolvedOptions(sys.argv, ["JOB_NAME"])
glue_context= GlueContext(SparkContext.getOrCreate())
job = Job(glue_context)
job.init(args["JOB_NAME"], args)
 
dyf = glue_context.create_dynamic_frame_from_options(
    connection_type="dynamodb",
    connection_options={
        "dynamodb.region": "us-east-1",
        "dynamodb.input.tableName": "test_source"
    }
)
dyf.show()
 
glue_context.write_dynamic_frame_from_options(
    frame=dyf,
    connection_type="dynamodb",
    connection_options={
        "dynamodb.region": "us-west-2",
        "dynamodb.output.tableName": "test_sink",
        "dynamodb.sts.roleArn": "<DynamoDBCrossAccessRole's ARN>"
    }
)
 
job.commit()

["connectionType": "dynamodb" as Sink](https://docs.aws.amazon.com/glue/latest/dg/aws-glue-programming-etl-connect.html)

## Data Pipeline with AWS Brew

[aws-dojo/analytic](https://www.youtube.com/watch?v=oIfn5HGk19Q)
[[https://github.com/GregLinthicum/Attachments/blob/main/DataBrewipeline.PNG]]

=========================================================

[]()

args = getResolvedOptions(sys.argv, ['input_file_path']

aws glue start-job-run --job-name your_yob_name --arguments='--input_file_path="s3://dsb-lfnsrn-001/lndg/data/CompanyData_UK.csv"'

aws glue start-job-run --job-name your_yob_name --arguments "{\"--FILTER_CONDITION\": \"REPORT_DT='2019-01-01'\"}"


========================================================

[Sharing re-usable code across multiple AWS Glue jobs](https://medium.com/@bv_subhash/sharing-re-usable-code-across-multiple-aws-glue-jobs-290e7e8b3025)

[Using Python Libraries with AWS Glue](https://docs.aws.amazon.com/glue/latest/dg/aws-glue-programming-python-libraries.html)


## Providing Your Own Python Library


You might already have one or more Python libraries packaged as an .egg or a .whl file. If so, you can
specify them to your job using the AWS Command Line Interface (AWS CLI) under the "—extra-py-
files" flag, as in the following example.

aws glue create-job --name python-redshift-test-cli --role role --command '{"Name" : 
 "pythonshell", "ScriptLocation" : "s3://MyBucket/python/library/redshift_test.py"}' 
     --connections Connections=connection-name --default-arguments '{"--extra-py-files" :
 ["s3://MyBucket/python/library/redshift_module-0.1-py2.7.egg", "s3://MyBucket/python/
library/redshift_module-0.1-py2.7-none-any.whl"]}'

[Providing Your Own Python Library](https://docs.aws.amazon.com/glue/latest/dg/glue-dg.pdf)


[Local Debugging of AWS Glue Jobs](https://support.wharton.upenn.edu/help/glue-debugging)

[Jupyter magic commands](https://www.youtube.com/watch?v=HW29067qVWk)

[Running Jupyter Notebook on an EC2 Server](https://dataschool.com/data-modeling-101/running-jupyter-notebook-on-an-ec2-server/)

[Importing Jupyter Notebooks as Modules](https://jupyter-notebook.readthedocs.io/en/stable/examples/Notebook/Importing%20Notebooks.html)

[code grep](https://www.codegrepper.com/code-examples/whatever/how+to+create+requirements.txt)
