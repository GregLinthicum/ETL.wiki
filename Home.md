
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

