```
                               _               _             _                    _           _ 
                              | |             | |           | |                  (_)         | |
  ___   _ __     __ _   _ __  | | __  ______  | |_   _   _  | |_    ___    _ __   _    __ _  | |
 / __| | '_ \   / _` | | '__| | |/ / |______| | __| | | | | | __|  / _ \  | '__| | |  / _` | | |
 \__ \ | |_) | | (_| | | |    |   <           | |_  | |_| | | |_  | (_) | | |    | | | (_| | | |
 |___/ | .__/   \__,_| |_|    |_|\_\           \__|  \__,_|  \__|  \___/  |_|    |_|  \__,_| |_|
       | |                                                                                      
       |_|                                                                                      
```

This tutorial provides a quick introduction to using Spark. It demonstrates the basic functionality of RDD and DataFrame API

#### Initializing Spark

```scala
val conf = new SparkConf().setAppName(appName).setMaster(master)
new SparkContext(conf)
```

Check [SparkCommon](https://github.com/rklick-solutions/spark-tutorial/blob/master/src/main/scala/com/tutorial/utils/SparkCommon.scala)

`Note:` Only one SparkContext may be active per JVM. You must stop() the active SparkContext before creating a new one.

We have tried to cover basics of Spark Core, SQL, Streaming, ML and GraphX programming contexts.

#### [RDD Functionality](https://github.com/rklick-solutions/spark-tutorial/wiki/Spark-Core#rdds-operations)

 [Creations] (https://github.com/rklick-solutions/spark-tutorial/wiki/Spark-Core#create-rdds)

 [Operations](https://github.com/rklick-solutions/spark-tutorial/wiki/Spark-Core#rdds-operations)

 [Transformations] (https://github.com/rklick-solutions/spark-tutorial/wiki/Spark-Core#1transformations)
 [Actions] (https://github.com/rklick-solutions/spark-tutorial/wiki/Spark-Core#2actions)

For more information [check](https://github.com/rklick-solutions/spark-tutorial/wiki/Spark-Core)


#### [Spark SQL](https://github.com/rklick-solutions/spark-tutorial/wiki/Spark-SQL#spark-sql)

[Create SQL Context](https://github.com/rklick-solutions/spark-tutorial/wiki/Spark-SQL#create-sql-context)

[Creating DataFrames](https://github.com/rklick-solutions/spark-tutorial/wiki/Spark-SQL#creating-dataframes)

[Creating Datasets](https://github.com/rklick-solutions/spark-tutorial/wiki/Spark-SQL#creating-datasets)

[Inferring the Schema using Reflection](https://github.com/rklick-solutions/spark-tutorial/wiki/Spark-SQL#1-inferring-the-schema-using-reflection)

[Programmatically Specifying the Schema](https://github.com/rklick-solutions/spark-tutorial/wiki/Spark-SQL#2-programmatically-specifying-the-schema)

[DataFrame Operations in JSON file](https://github.com/rklick-solutions/spark-tutorial/wiki/Spark-SQL#dataframe-operations-in-json-file)

[DataFrame Operations in Text file](https://github.com/rklick-solutions/spark-tutorial/wiki/Spark-SQL#dataframe-operations-in-text-file)

[DataFrame Operations in CSV file](https://github.com/rklick-solutions/spark-tutorial/wiki/Spark-SQL#dataframe-operations-in-csv-file)

[DataFarme API](https://github.com/rklick-solutions/spark-tutorial/wiki/Spark-SQL#datafarme-api-example-using-different-types-of-functionality)

[Action](https://github.com/rklick-solutions/spark-tutorial/wiki/Spark-SQL#action)

[Basic DataFrame functions](https://github.com/rklick-solutions/spark-tutorial/wiki/Spark-SQL#basic-dataframe-functions)

[DataFrame Operations](https://github.com/rklick-solutions/spark-tutorial/wiki/Spark-SQL#data-frame-operations)

For more information [check](https://github.com/rklick-solutions/spark-tutorial/wiki/Spark-SQL)

### Welcome to the spark-tutorial wiki!

We are using SparkCommon  from Utils package to run the Examples of  in this tutorial.

```Scala
object SparkCommon {

  lazy val conf = {
    new SparkConf(false)
      .setMaster("local[*]")
      .setAppName("Spark Tutorial")
  }
  lazy val sparkContext = new SparkContext(conf)
  lazy val sparkSQLContext = SQLContext.getOrCreate(sparkContext)
  lazy val streamingContext = StreamingContext.getActive()
    .getOrElse(new StreamingContext(sparkContext, Seconds(2)))
}
```
[Spark Core](https://github.com/rklick-solutions/spark-tutorial/wiki/Spark-Core)