### Welcome to the spark-tutorial wiki!

# Utils
We are using SparkCommon class from Utils package for whole Examples in spark-tutorial.

```Scala
lazy val conf = {new SparkConf(false).setMaster("local[*]").setAppName("Spark Tutorial")  }

  lazy val sparkContext = new SparkContext(conf)
  lazy val sparkSQLContext = SQLContext.getOrCreate(sparkContext)
  lazy val streamingContext = StreamingContext.getActive().getOrElse(new StreamingContext(sparkContext, Seconds(2)))