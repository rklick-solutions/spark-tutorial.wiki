Welcome to the spark-tutorial wiki!

> Transformations on two pair RDDs (rdd = {(1, 2), (3, 4), (4, 7)} other = {(5, 9)})
> join Perform an inner join between two RDDs.

```scala
val input1 = sc.parallelize(List(1, 2, 3, 4,5,6,7,8,9))
val result1 = input1.map(x => x + 1)
println("Mapping:" + result1.collect().mkString(","))
```