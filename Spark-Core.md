### Welcome to the spark-tutorial
#### Create RDD
There are two ways to create RDDs − parallelizing an existing collection in your driver program, or referencing a dataset in an external storage system
>Create RDDs using parallelize() method of SparkContext 
```scala
val lines = sc.parallelize(List("pandas", "i like pandas"))
    lines.collect().map(println)
```
output
![alt text]("https://github.com/rklick-solutions/spark-tutorial/tree/master/src/main/resources/images/Parallelized.png)

> Create RDDs using External Datasets textFile() method of SparkContext
```scala
val inputFile = sc.textFile("src/main/resources/test_file.txt") // Load our input data.
    val count = inputFile.flatMap(line => line.split(" ")) // Split it up into words.
        .map(word => (word, 1)).reduceByKey(_ + _) // Transform into pairs and count.
```
 output
![alt text]("https://github.com/rklick-solutions/spark-tutorial/tree/master/src/main/resources/images/text.png)

