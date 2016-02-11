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
> Here we are using  JSON document named _cars.json_ with the following content and generate a table based on the schema in the JSON document.

```scala
[{"itemNo" : "1", "name" : "ferrari", "speed" : "259" , "weight": "800"},{"itemNo" : "2", "name" : "jaguar", "speed" : "274" , "weight": "998"},{"itemNo" : "3", "name" : "mercedes", "speed" : "340" , "weight": "1800"},{"itemNo" : "4", "name" : "audi", "speed" : "345" , "weight": "875"},{"itemNo" : "5", "name" : "lamborghini", "speed" : "355" , "weight": "1490"}]

```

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
    val df = sqlContext.read.json("src/main/resources/cars.json")

    /**
      * Show the Data
      */
    df.show()

  }
}
```
![alt text](https://github.com/rklick-solutions/spark-tutorial/wiki/images/creatingdataframe.png)


##### Creating Datasets

> A Dataset is a strongly-typed, immutable collection of objects that are mapped to a relational schema.

> Datasets are similar to RDDs, however, instead of using Java Serialization they use a specialized Encoder to serialize the objects for processing or transmitting over the network.

> Dataset API is a new concept called an encoder, which is responsible for converting between JVM objects and tabular representation.

> Dataset support for automatically generating encoders for a wide variety of types, including primitive types (e.g. String, Integer, Long), Scala case classes, and Java Beans.

> Here we are using  text document named _test_file.txt_ with the following content and generate a table based on the schema in the text document.

```scala

JSON is a popular semistructured data format. The simplest way to load JSON data is
by loading the data as a text file and then mapping over the values with a JSON
parser. Likewise, we can use our preferred JSON serialization library to write out the
values to strings, which we can then write out.
 In Java and Scala we can also work
with JSON data using a custom Hadoop format.
 “JSON” on page 172 also shows how to
load JSON data with Spark SQL.

```

```scala
package com.tutorial.sparksql

import com.tutorial.utils.SparkCommon

/**
  * Created by ved on 20/1/16.
  */
object CreatingDatasets {

  val sc = SparkCommon.sparkContext
  val sqlContext = new org.apache.spark.sql.SQLContext(sc)

  def main(args: Array[String]) {

    import sqlContext.implicits._

    val lines = sqlContext.read.text("src/main/resources/test_file.txt").as[String]
    val words = lines
      .flatMap(_.split(" "))
      .filter(_ != "")
      .groupBy(_.toLowerCase)
      .count()
      .show()

  }
}


```

![alt text](https://github.com/rklick-solutions/spark-tutorial/wiki/images/creatingdataset.png)


>  Encoders are also created for case classes.

```scala
    case class Cars(name: String, kph: Long)
    val ds = Seq(Cars("lamborghini", 32)).toDS()
    ds.show()
```
![alt text](https://github.com/rklick-solutions/spark-tutorial/wiki/images/encoderdata.png)

> DataFrames can be converted to a Dataset by providing a class.
> Mapping will be done by name.
     
```scala

   case class Cars(name: String, kph: Long)

    val people = sqlContext.read.json("src/main/resources/cars.json").as[Cars]
    
    people.show()

```
![alt text](https://github.com/rklick-solutions/spark-tutorial/wiki/images/datasetclass.png)

##### SparkSQL supports two different  types methods for converting existing RDDs into DataFrames:


###### 1. Inferring the Schema using Reflection:


> The Scala interface for Spark SQL supports automatically converting an RDD containing case classes to a DataFrame.

> The case class defines the schema of the table.

> The names of the arguments to the case class are read using reflection and they become the names of the columns.

> RDD can be implicitly converted to a DataFrame and then be registered as a table.

> Tables can be used in subsequent SQL statements.

```scala

object InferringTheSchema {

  val sc = SparkCommon.sparkContext

  val sqlContext = SparkCommon.sparkSQLContext

  import sqlContext.implicits._

  def main(args: Array[String]) {

    /**
      * Create RDD and Apply Transformations
      */

    val empl = sc.textFile("src/main/resources/fruits.txt")
      .map(_.split(","))
      .map(emp => Fruits(emp(0).trim.toInt, emp(1), emp(2).trim.toInt))
      .toDF()

    /**
      * Store the DataFrame Data in a Table
      */
    empl.registerTempTable("fruits")

    /**
      * Select Query on DataFrame
      */
    val records = sqlContext.sql("SELECT * FROM fruits")

    /**
      * To see the result data of allrecords DataFrame
      */
    records.show()

  }
}

case class Fruits(id: Int, name: String, quantity: Int)

```

![alt text](https://github.com/rklick-solutions/spark-tutorial/wiki/images/inferringdataframe.png)


###### 2. Programmatically Specifying the Schema:

> Creating DataFrame is through programmatic interface that allows you to construct a schema and then apply it to an existing RDD.

> DataFrame can be created programmatically with three steps.

> We Create an RDD of Rows from an Original RDD.

> Create the schema represented by a StructType matching the structure of Rows in the RDD created in Step 1.

> Apply the schema to the RDD of Rows via createDataFrame method provided by SQLContext.

```scala

object ProgrammaticallySchema {
  val sc = SparkCommon.sparkContext
  val schemaOptions = Map("header" -> "true", "inferSchema" -> "true")

  //sc is an existing SparkContext.
  val sqlContext = new org.apache.spark.sql.SQLContext(sc)

  def main(args: Array[String]) {

    // Create an RDD
    val fruit = sc.textFile("src/main/resources/fruits.txt")

    // The schema is encoded in a string
    val schemaString = "id name"

    // Generate the schema based on the string of schema
    val schema =
      StructType(
        schemaString.split(" ").map(fieldName => StructField(fieldName, StringType, true)))

    schema.foreach(println)

    // Convert records of the RDD (fruit) to Rows.
    val rowRDD = fruit.map(_.split(",")).map(p => Row(p(0), p(1).trim))

    rowRDD.foreach(println)

    // Apply the schema to the RDD.
    val fruitDataFrame = sqlContext.createDataFrame(rowRDD, schema)

    fruitDataFrame.foreach(println)

    // Register the DataFrames as a table.
    fruitDataFrame.registerTempTable("fruit")

    /**
      * SQL statements can be run by using the sql methods provided by sqlContext.
      */
    val results = sqlContext.sql("SELECT * FROM fruit")
    results.show()


  }


}



```

![alt text](https://github.com/rklick-solutions/spark-tutorial/wiki/images/programmaticallydata.png)





##### DataFrame Operations:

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

> head(n) returns first n rows.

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

```scala

empDataFrame.printSchema()
```
![alt text](https://github.com/rklick-solutions/spark-tutorial/wiki/images/printschemadata.png)

##### toDF()

>  toDF() Returns a new DataFrame with columns renamed. It  can be quite convenient in conversion from a RDD of tuples into a DataFrame with meaningful names.

```scala

val empl = sc.textFile("src/main/resources/employee.txt")
      .map(_.split(","))
      .map(emp => Employee(emp(0).trim.toInt, emp(1), emp(2).trim.toInt))
      .toDF().show()

```
![alt text](https://github.com/rklick-solutions/spark-tutorial/wiki/images/todfdata.png)

##### dtypes()

> Returns all column names and their data types as an array.

```scala

empDataFrame.dtypes.foreach(println)

```
![alt text](https://github.com/rklick-solutions/spark-tutorial/wiki/images/dtypesdata.png)

##### columns ()

> Returns all column names as an array.

```scala

empDataFrame.columns.foreach(println)

```
![alt text](https://github.com/rklick-solutions/spark-tutorial/wiki/images/columnsdata.png)

##### cache()

>  cache() explicitly to store the data into memory. Or data stored in a distributed way in the memory by default.

![alt text](https://github.com/rklick-solutions/spark-tutorial/wiki/images/cachedata.png)




##### Data Frame operations:

##### sort()

> Returns a new DataFrame sorted by the given expressions.

```scala

empDataFrame.sort($"userId".desc).show()

```

![alt text](https://github.com/rklick-solutions/spark-tutorial/wiki/images/shortdata.png)

##### orderBy()

> Returns a new DataFrame sorted by the specified column(s).

```scala

empDataFrame.orderBy(desc("age")).show()

```

![alt text](https://github.com/rklick-solutions/spark-tutorial/wiki/images/orderbydata.png)

##### groupBy()

> counting the number of employees who are of the same age.

```scala

empDataFrame.groupBy("age").count().show()

```

![alt text](https://github.com/rklick-solutions/spark-tutorial/wiki/images/groupbydata.png)



##### as()

> Returns a new DataFrame with an alias set.

```scala
empDataFrame.select(avg($"age").as("average_age")).show()

```

![alt text](https://github.com/rklick-solutions/spark-tutorial/wiki/images/asdata.png)

##### alias()

> Returns a new DataFrame with an alias set. Same as `as`.


```scala

empDataFrame.select(avg($"age").alias("average_age")).show()

```

![alt text](https://github.com/rklick-solutions/spark-tutorial/wiki/images/aliasdata.png)

##### select()

> To fetch age-column among all columns from the DataFrame.

```scala

empDataFrame.select("age").show()

```

![alt text](https://github.com/rklick-solutions/spark-tutorial/wiki/images/selectdata.png)

#####  filter()

> filter the employees whose age is greater than 28 (age > 28).

```scala

> empDataFrame.filter(empDataFrame("age") > 28).show()

```

![alt text](https://github.com/rklick-solutions/spark-tutorial/wiki/images/filterdata.png)

##### where()


> Filters age using the given SQL expression.

```scala
empDataFrame.where($"age" > 25).show()

```

![alt text](https://github.com/rklick-solutions/spark-tutorial/wiki/images/wheredata.png)

##### rollup()

> Create a multi-dimensional rollup for the current DataFrame using the specified columns.

```scala
empDataFrame1.rollup($"firstName", $"jobTitleName").avg()

```

![alt text](https://github.com/rklick-solutions/spark-tutorial/wiki/images/rollupdata.png)

##### cube()

> Create a multi-dimensional cube for the current DataFrame using the specified columns,so we can run aggregation on them.

```scala
empDataFrame1.cube($"employeeCode", $"jobTitleName").agg(Map(
"salary" -> "avg",
"age" -> "max")).show()

```

![alt text](https://github.com/rklick-solutions/spark-tutorial/wiki/images/cubedata.png)


##### agg()

> Aggregates on the entire DataFrame without groups.

```scala

empDataFrame.agg(max($"age")).show()

```

![alt text](https://github.com/rklick-solutions/spark-tutorial/wiki/images/aggdata.png)

##### limit()

> Returns a new DataFrame by taking the first n rows.The difference between this function and head is that head returns an array while limit returns a new DataFrame.

``` scala

empDataFrame1.limit(3).show()

```

![alt text](https://github.com/rklick-solutions/spark-tutorial/wiki/images/limit.png)

##### unionAll()

> Returns a new DataFrame containing union of rows in this frame and another frame.

```scala
empDataFrame.unionAll(empDataFrame2).show()


```

![alt text](https://github.com/rklick-solutions/spark-tutorial/wiki/images/unionalldata.png)

##### intersect()

> Returns a new DataFrame containing rows only in both this frame and another frame.

```scala

empDataFrame2.intersect(empDataFrame).show()

```

![alt text](https://github.com/rklick-solutions/spark-tutorial/wiki/images/intersectdata.png)

##### except()

> Returns a new DataFrame containing rows in this frame but not in another frame.

```scala

empDataFrame.except(empDataFrame2).show()

```

![alt text](https://github.com/rklick-solutions/spark-tutorial/wiki/images/exceptdata.png)



##### withColumn()

>  Returns a new DataFrame by adding a column or replacing the existing column that has the same name.

```scala

val coder: (Int => String) = (arg: Int) => {if (arg < 28) "little" else "big"}

val sqlfunc = udf(coder)

empDataFrame.withColumn("First",sqlfunc(col("age"))).show()

```

![alt text](https://github.com/rklick-solutions/spark-tutorial/wiki/images/withcolumndata.png)

##### withColumnRenamed()

> Returns a new DataFrame with a column renamed.

```scala

empDataFrame2.withColumnRenamed("id", "employeeId").show()

```

![alt text](https://github.com/rklick-solutions/spark-tutorial/wiki/images/withcolumnrenameddata.png)

##### drop()

> Returns a new DataFrame with a column dropped.

```scala

empDataFrame.drop("name").show()

```
![alt text](https://github.com/rklick-solutions/spark-tutorial/wiki/images/dropdata.png)

##### dropDuplicates()

> Returns a new DataFrame that contains only the unique rows from this DataFrame.
> This is an alias for distinct.

```scala

empDataFrame.dropDuplicates().show()

```

![alt text](https://github.com/rklick-solutions/spark-tutorial/wiki/images/dropduplicates.png)

##### describe()

> describe returns a DataFrame containing information such as number of non-null entries (count),mean, standard deviation, and minimum and maximum value for each numerical column.

``` scala

empDataFrame.describe("age").show()

```
![alt text](https://github.com/rklick-solutions/spark-tutorial/wiki/images/describe.png)

