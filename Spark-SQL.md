#### Spark SQL
> Spark SQL is a component on top of Spark Core that introduces a new data abstraction called SchemaRDD, which provides support for structured and semi-structured data.
> It provides a programming abstraction called DataFrame and can act as distributed SQL query engine.

##### Create SQL Context

> To create a basic SQLContext, all you need is a SparkContext.

```scala

val sc = SparkCommon.sparkContext
val sqlContext = new org.apache.spark.sql.SQLContext(sc)
```
##### Creating DataFrames

> A DataFrame is a distributed collection of data, which is organized into named columns. Conceptually, it is equivalent to relational tables with good optimization techniques.
> A DataFrame can be constructed from an array of different sources such as Hive tables, Structured Data files, external databases, or existing RDDs.

```scala
package com.tutorial.sparksql

import com.tutorial.utils.SparkCommon

/**
  * Created by ved on 29/1/16.
  */
object CreatingDataFarmes {

  val sc = SparkCommon.sparkContext

  /**
    * Create a Scala Spark SQL Context.
    */
  val sqlContext = new org.apache.spark.sql.SQLContext(sc)

  def main(args: Array[String]) {
    /**
      * Create the DataFrame
      */
    val df = sqlContext.read.json("src/main/resources/employee.json")

    /**
      * Show the Data
      */
    df.show()

  }
}
```
##### DataFrame Operations
> Here we include some basic examples of structured data processing using DataFrames.

```scala

object DataFrameOperations {

  val sc = SparkCommon.sparkContext

  /**
    * Use the following command to create SQLContext.
    */
  val ssc = SparkCommon.sparkSQLContext

  val schemaOptions = Map("header" -> "true", "inferSchema" -> "true")

  def main(args: Array[String]) {

    /**
      * Create the DataFrame
      */
    val employee = "src/main/resources/employee.json"

    /**
      * read the JSON document
      * Use the following command to read the JSON document named employee.json.
      * The data is shown as a table with the fields − id, name, age and employeeCode.
      *
      */
    val empDataFrame: DataFrame = ssc.read.format("json").options(schemaOptions).load(employee)

    /**
      * Show the Data
      * If you want to see the data in the DataFrame, then use the following command.
      */
    empDataFrame.show()

    /**
      * printSchema Method
      * If you want to see the Structure (Schema) of the DataFrame, then use the following command
      */
    empDataFrame.printSchema()

    /**
      * Select Method
      * Use the following command to fetch name-column among three columns from the DataFrame
      */
    empDataFrame.select("name").show()

    /**
      * Filter 
      * employees whose age is greater than 23 (age > 23).
      */
    empDataFrame.filter(empDataFrame("age") > 23).show()

    /**
      * groupBy Method
      * counting the number of employees who are of the same age.
      */
    empDataFrame.groupBy("age").count().show()


  }


}

```
##### Show the Data

> If you want to see the data in the DataFrame, then use the following command.

```scala

empDataFrame.show()
```
![alt text](https://github.com/rklick-solutions/spark-tutorial/wiki/images/show.png)

##### printSchema Method

> If you want to see the Structure (Schema) of the DataFrame, then use the following command

```scala
 empDataFrame.printSchema()

```
![alt text](https://github.com/rklick-solutions/spark-tutorial/wiki/images/schema.png)

##### Select Method

> Use the following command to fetch name-column among three columns from the DataFrame

```scala
empDataFrame.select("name").show()
``` 
![alt text](https://github.com/rklick-solutions/spark-tutorial/wiki/images/select.png)

##### Filter Method

> Use the following command to filter whose age is greater than 23 (age > 23)from the DataFrame

```scala
empDataFrame.filter(empDataFrame("age") > 23).show()
``` 
![alt text](https://github.com/rklick-solutions/spark-tutorial/wiki/images/filterage.png)

