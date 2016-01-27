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