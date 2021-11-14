[AWS Tutorials - AWS Glue Handling Nested Data](https://www.youtube.com/watch?v=4AvBv-Rxrv4)

[Correlated subquery using sql syntax in PySpark is not an option](https://stackoverflow.com/questions/65358584/pyspark-error-while-running-sql-subquery-analysisexception-ucorrelated-column) , so in this case I ran the queries seperately with some twigs in sql query and left joined it using df.join to get the desired output through PySpark, this is how this issue was resolved.
[PySpark work around for subQuery](https://stackoverflow.com/questions/52836080/pyspark-subquery-accessing-outer-query-column-is-not-allowed).

[You could get the same result by using a left JOIN](https://stackoverflow.com/questions/49289539/pyspark-subquery-in-a-case-statement)  reference makes it clear that indeed predicate subqueries are currently supported only within WHERE clauses. i.e. this would work (but of course would not yield the desired result).



[Scala allows Subqueries in Apache Spark 2.0](https://databricks-prod-cloudfront.cloud.databricks.com/public/4027ec902e239c93eaaa8714f173bcfc/2728434780191932/1483312212640900/6987336228780374/latest.html)

[scalar-subqueries-apache-spark-sql. Examples](https://www.waitingforcode.com/apache-spark-sql/correlated-scalar-subqueries-apache-spark-sql/read)

[Spark Subqueries in Scala](https://github.com/apache/spark/blob/df89f1d43d4eaa1dd8a439a8e48bca16b67d5b48/sql/core/src/test/scala/org/apache/spark/sql/SubquerySuite.scala)

[Spark 2.2.0 programming guide](https://spark.apache.org/docs/2.2.0/sql-programming-guide.html)

[Spark 3.2.0 programming guide](https://spark.apache.org/docs/3.2.0/sql-programming-guide.html)

## Using subquery in AWS Glue WHERE clause
tst.where(F.col('time')> F.max(tst_sub.select('time'))).show()

You need to collect the max xxxx into a numerical variable in Python before putting it in the filter:

[tst.where(F.col('time') > tst_sub.select(F.max('time')).head()[0]).show()](https://stackoverflow.com/questions/67784006/running-subqueries-in-pyspark-using-where-or-filter-statement)


[.colRegex and filter in PySpark](https://www.datasciencemadesimple.com/subset-or-filter-data-with-multiple-conditions-in-pyspark/) df.select(df.colRegex("`(mathe)+?.+`")).show()

## using subquery on From clause ( Spark, Scala not PySpark)

[](https://stackoverflow.com/questions/63079534/correlated-subquery-in-spark-sql)
...
spark.sql("""
          select orderid, custid, case when existing_customer is null then 'N' else 'Y' end existing_customer
          from (select o.orderid, o.custid, c.custid existing_customer
                from orders o
                left join customer c
                 on c.custid = o.custid)""").show

...

