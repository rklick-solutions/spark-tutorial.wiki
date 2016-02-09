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
> As an example, the following creates a DataFrame based on the content of a JSON file.
> Read a JSON document named _employee.json_ with the following content and generate a table based on the schema in the JSON document.

```scala
[{"userId" : "1201", "name" : "ved", "age" : "25" , "employeeCode": "E1"},{"userId" : "1202", "name" : "krishna", "age" : "28" , "employeeCode": "E2"},{"userId" : "1203", "name" : "amit", "age" : "39" , "employeeCode": "E3"},{"userId" : "1204", "name" : "sandeep", "age" : "23" , "employeeCode": "E4"},{"userId" : "1205", "name" : "puneet", "age" : "23" , "employeeCode": "E5"}]
```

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

> As an example, the following creates a DataFrame based on the content of a text file.
> Read a text document named _employee.txt_ with the following content and generate a table based on the schema in the text document.

```scala
1201, sandeep, 25
1202, krishna, 28
1203, amit, 39
1204, ved, 23
1205, kapil, 23
```
```scala

def main(args: Array[String]) {

    // Create RDD and Apply Transformations
    val empl = sc.textFile("src/main/resources/employee.txt")
      .map(_.split(","))
      .map(emp => Employee(emp(0).trim.toInt, emp(1), emp(2).trim.toInt))
      .toDF()

    /**
      * Store the DataFrame Data in a Table
      */
    empl.registerTempTable("employee")

    /**
      * Select Query on DataFrame
      */
    val records = sqlContext.sql("SELECT * FROM employee")

    /**
      * To see the result data of allrecords DataFrame 
      */
    records.show()

  }
}

case class Employee(id: Int, name: String, age: Int)
```

![alt text](https://github.com/rklick-solutions/spark-tutorial/wiki/images/text1.png)

> As an example, the following creates a DataFrame based on the content of a CSV file.
> Read a csv document named _cars.csv_ with the following content and generate a table based on the schema in the csv document.

```scala
year,make,model,comment,blank
"2012","Tesla","S","No comment",

1997,Ford,E350,"Go get one now they are going fast",
2015,Chevy,Volt
```
```scala

object csvFile {

val sc = SparkCommon.sparkContext

val sqlContext = SparkCommon.sparkSQLContext

def main(args: Array[String]) {

val sqlContext = new SQLContext(sc)
val df = sqlContext.read
.format("com.databricks.spark.csv")
.option("header", "true") // Use first line of all files as header
.option("inferSchema", "true") // Automatically infer data types
.load("src/main/resources/cars.csv")
 df.show()
 df.printSchema()
    
val selectedData = df.select("year", "model")
selectedData.write
.format("com.databricks.spark.csv")
.option("header", "true")
.save(s"src/main/resources/${UUID.randomUUID()}")
  println("OK")

  }

}
```

![alt text](https://github.com/rklick-solutions/spark-tutorial/wiki/images/csv.png)

##### DataFarme API Example Using Different types of Functionality

> Diiferent type of DataFrame operatios are :

##### Action:

> Action are operations (such as take, count, first, and so on) that return a value after running a computation on an DataFrame.

> Some Action Operation with examples:

##### show()

> If you want to see top 20 rows of DataFrame in a tabular form then use the following command.

```scala

empDataFrame.show()

```

![alt text](https://github.com/rklick-solutions/spark-tutorial/wiki/images/showdata.png)



##### show(n)

> If you want to see n  rows of DataFrame in a tabular form then use the following command.

```scala

empDataFrame.show(n)

```

![alt text](https://github.com/rklick-solutions/spark-tutorial/wiki/images/shown.png)

##### take()

> take(n) Returns the first n rows in the DataFrame.

```scala

empDataFrame.take(2).foreach(println)

```

![alt text](https://github.com/rklick-solutions/spark-tutorial/wiki/images/takedata.png)

##### count()

> Returns the number of rows.

```scala

empDataFrame.groupBy("age").count().show()

```
![alt text](https://github.com/rklick-solutions/spark-tutorial/wiki/images/countdata.png)

##### head()

> head () is used to returns first row.

```scala

val resultHead = empDataFrame.head()

    println(resultHead.mkString(","))

```

![alt text](https://github.com/rklick-solutions/spark-tutorial/wiki/images/headdata.png)


##### head(n)

> head(n) returns first first n rows.

```scala
val resultHeadNo = empDataFrame.head(3)

println(resultHeadNo.mkString(","))

```

![alt text](https://github.com/rklick-solutions/spark-tutorial/wiki/images/headn.png)


##### first()

> Returns the first row.

```scala
val resultFirst = empDataFrame.first()

println("fist:" + resultFirst.mkString(","))

```

![alt text](https://github.com/rklick-solutions/spark-tutorial/wiki/images/firstdata.png)


##### collect()

> Returns an array that contains all of Rows in this DataFrame.

``` scala

val resultCollect = empDataFrame.collect()

println(resultCollect.mkString(","))

```

![alt text](https://github.com/rklick-solutions/spark-tutorial/wiki/images/collectdata.png)


##### Basic DataFrame functions:

##### printSchema()

> If you want to see the Structure (Schema) of the DataFrame, then use the following command.

##### toDF()

>  toDF() Returns a new DataFrame with columns renamed. It  can be quite convenient in conversion from a RDD of tuples into a DataFrame with meaningful names.

##### dtypes()

> Returns all column names and their data types as an array.

##### columns ()

> Returns all column names as an array.

##### cache()

>  cache() explicitly to store the data into memory. Or data stored in a distributed way in the memory by default.

##### persist()


> persist() explicitly to store the data into memory. Or data stored in a distributed way in the memory by default.

##### unpersist()

> unpersist() remove all blocks for it from memory and disk.



##### Data Frame operations:

##### na()

##### stat()

##### join()

##### sort()

##### orderBy()

##### groupBy()

##### apply()

##### col()

##### as()

##### alias()

##### select()

#####  filter()

##### where()

##### rollup()

##### cube()

##### agg()

##### limit()

##### unionAll()

##### intersect()

##### except()

##### sample()

##### randomSplit()

##### explode()

##### withColumn()

##### withColumnRenamed()

##### drop()

##### dropDuplicates()

##### describe()


##### RDDs :

##### map()

##### flatMap()

##### mapPartitions()

#####  foreach()

##### foreachPartition()




