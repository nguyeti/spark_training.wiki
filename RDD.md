# RDD Basics in Apache Spark
## Definitions
RDD stands for Resilient Distributed Dataset. The entire world of Spark is built around RDD which is Spark's core abstraction for working with data. RDD is the core object used when developing spark applications.

What is a dataset? A dataset is basically a collection of data, it can be a list of strings, a list of integers or even a number of rows in a relational database.
RDD can contain any types of objects, including user-defined classes. An RDD is simply a capsulation around a very large dataset. In Spark all work is expressed as either creating new RDDs, transforming existing RDDs, or calling operations on RDDs to compute a result. Under the hood, Spark will automatically distribute the data contained in RDDs across your cluster and parallelize the operations you perform on them.

What can we do with RDDs?
* transformations: apply some functions to the data in RDD to create a new RDD. One of the most common transformations is filter which will return a new RDD with a subset of the data in the original RDD.

```
val lines = sc.textFile("textFile.txt")

val linesWithFriday = lines.filter(line => line.contains("Friday"))
``` 
* actions: compute a result based on an RDD. One of the most popular actions is first, which returns the first element in an RDD.
```
val lines = sc.textFile("textFile.txt")

val linesWithFriday = lines.first()
``` 
## General workflow
1. Generate initial RDDs from external data
2. Apply transformations
3. Launch actions

# Create RDD
There are 2 ways of creating an RDD:
1. parallelizing a collection in the driver program
The easiest way to create an RDD is to take an existing collection in your program and pass it to SparkContext's parallelize method. A SparkContext object represents a connection to a computing cluster.

```
val inputIntegers = List(1, 2, 3)
val integerRdd = sc.parallelize(inputIntegers)
```

All the elements in the collection will then be copied to form a distributed dataset that can be operated on in parallel. This is very handy because you can create a RDD with little effort. However, it is not practical in real life scenarios with large dataset because it requires the entire dataset to fit in memory of the driver machine before you can distribute them across your cluster. In a lot of cases, the scale of the dataset we are dealing with is terabyte which definitely won't fit into the memory of a single machine.
2. loading an external dataset 
Where does the data come from? It can simply come from a text file as we have seen in the above example. We can load RDDs from the external storage by calling textFile method on SparkContext.

```
val sc = new SparkContext(conf)
val lines = sc.textFile("textFile.txt")
``` 

The external storage is usually a distributed file system such as Amazon S3 or HDFS. There are other data sources which can be integrated with Spark and used to create RDDs including JDBC, Cassandra, Elastisearch, etc

# Transformations in Apache Spark
Transformations are operations on RDDs which will return a new RDD instead of mutating the existing input RDD. The two most common transformations are filter and map. 
### filter()
* Takes in a function and returns an RDD formed by selecting those elements which pass the filter function
* Can be used to remove some invalid rows to clean up the input RDD or just get a subset of the input RDD based on the filter function

```
val cleanedLines = lines.filter(line => !line.isEmpty)
```

### map()
* Takes in a function and passes each element in the input RDD through the function, with the result of the function being the new value of each element in the resulting RDD. 
* The map() transformation is versatile and can do a lot of things. It can be used to make HTTP requests to each URL in the input RDD, or it can be used to calculate the square root of each number.

```
val urls = sc.textFile("urls.txt")
urls.map(url => makeHttpRequest(url))
```
* The return type of the map function is not necessary the same as its input type

```
val lines = sc.textFile("text.txt")
val lengths = lines.map(line => line.length)
```
### flatMap()
Sometimes we want to produce multiple elements from each input element, this is were flatMap comes in handy. As with map, the function we provide to flatMap is called individually for each element of our input RDD. Instead of returning a single element for each input element, a `TraversableOnce` with our return values is returned. `TraversableOnce` is an interface that abstracts away how you handle iterators and traversables. Your code can receive an iterator or a traversable and handle them exactly the same way. To simplify, you can think of a `TraversableOnce` as a list or a sequence. In the end, rather than producing an RDD of `TraversableOnce`, the flatMap transformation returns an RDD containing the elements from all the `TraversableOnce`.

flatMap vs map
* map: if you have 1 to 1 relationship between the rows of the input data and the rows of the RDD you are creating
* flatMap: if you have 1 to many relationship between the rows of the input data and the rows of the RDD you are creating

### Set
RDD supports many of the operations of mathematical sets.
 
### ### Set operations which are performed on **one** RDD:
* The `sample` operation will create a random sample from an RDD. Useful for testing purpose, when you want to test a subset of a big dataset locally. 

* The `distinct` transformation returns the distinct rows from the input RDD. This transformation is **expensive** because it requires shuffling all the data across partitions to ensure that we receive only one copy of each element.

### ### Set operations which are performed on **two** RDDs and produce **one** resulting RDD:
The two RDDs involved in the following operations have to be of the same type. 

* union
```
  /**
   * Return the union of this RDD and another one. Any identical elements will appear multiple
   * times (use `.distinct()` to eliminate them).
   */
  def union(other: RDD[T]): RDD[T] = withScope {
    sc.union(this, other)
  }
```
* intersection
```
/**
   * Return the intersection of this RDD and another one. The output will not contain any duplicate
   * elements, even if the input RDDs did.
   *
   * @note This method performs a shuffle internally.
   */
  def intersection(other: RDD[T]): RDD[T] = withScope {
    this.map(v => (v, null)).cogroup(other.map(v => (v, null)))
        .filter { case (_, (leftGroup, rightGroup)) => leftGroup.nonEmpty && rightGroup.nonEmpty }
        .keys
  }
```
`intersection` operation is quite expensive since it requires shuffling all the data across partitions to identify common elements.

* subtract
```
/**
   * Return an RDD with the elements from `this` that are not in `other`.
   *
   * Uses `this` partitioner/partition size, because even if `other` is huge, the resulting
   * RDD will be &lt;= us.
   */
  def subtract(other: RDD[T]): RDD[T] = withScope {
    subtract(other, partitioner.getOrElse(new HashPartitioner(partitions.length)))
  }
```
`subtract` operation is quite expensive since it requires shuffling all the data across partitions to identify common elements.

* cartesian product
```
/**
   * Return the Cartesian product of this RDD and another one, that is, the RDD of all pairs of
   * elements (a, b) where a is in `this` and b is in `other`.
   */
  def cartesian[U: ClassTag](other: RDD[U]): RDD[(T, U)] = withScope {
    new CartesianRDD(sc, this, other)
  }
```
The cartesian transformation can be very handy if we want to compare the similarity between all possible pairs. E.g we can compute every users rating in each movies. We can also take the cartesian product of an RDD with itself which would be useful if we would like to analyze things like product similarity.

# Actions in Apache Spark
Actions are the operations which will return a final value to the driver program or persist data to an external storage system. Actions will force the evaluation of the transformations required for the RDD they were called on.

## Common actions in Spark

* collect
Collect operation retrieves the entire RDD and returns it to the driver program in the form of a regular collection or value. If you have a String RDD, when you call collect action on it, you would get a list of strings. Same applies for other RDD types. After the resulting RDD is returned we can manipulate the results such as iterate over the collection or save it in to disks.
This is quite useful if your spark program has filtered RDDs down to a relatevely small size and you want to deal with it locally. The entire dataset must fit in memory on a single machine as it all needs to be copied to the driver when the collect action is called. So collect action should NOT be used on large datasets. This operation is widely used in unit tests, to compare the value of our RDD with our expected result, as long as the entire contents of the RDD can fit in memory. 

* count
If you just want to count how many rows are in an RDD, count operation is a quick way to do that. It would return the count of the elements. 

* countByValue
`countByValue` will look at unique values in each row of your RDD and return a map of each unique value to its count.

* take(n)
`Take` action takes n element from an RDD. It can be very useful if you would like to take a peek at the RDD for unit tests and quick debugging.
`Take` will return n elements from the RDD and it will try to reduce the number of partitions it accesses, so it is possible that the take operation could end up giving us back a biased collection, and it doesn't necessary return the elements in the order we might expect.

* saveAsTextFile
`saveAsTextFile` can be used to write data out to a distributed storage system such as HDFS or Amazon S3, or even local file system.

* reduce
```
/**
   * Reduces the elements of this RDD using the specified commutative and
   * associative binary operator.
   */
  def reduce(f: (T, T) => T): T
```
reduce takes a function that operates on two elements of the type in the input RDD and returns a new element of the same type. It reduces the elements of this RDD using the specified binary function. This function produces the same result when repetitively applied on the same set of RDD data and reduces to a single value. With the reduce operation, we can perform different types of aggregations.

## Important aspects about RDDs

* RDD is distributed: Each RDD is broken into multiple pieces called partitions, and these partitions are divided across the clusters. Let's say your spark cluster has 8 nodes, an RDD can be split into 8 partitions. The number of partitions is configurable and the RDD spread across multiple nodes can be operated on in each node in parallel and independently. This partitioning process is done automatically by Spark, so you don't need to worry about all the details that how your data is partitioned across the cluster.

* RDDs are immutable: They cannot be changed after they are created. Immutability rules out a significant set of potential problems due to updates from multiple threads at once.

* RDDs are resilient: RDDs are a deterministic function of their input. This plus immutability also means the RDDs parts can be recreated at any time. In case of any node in the cluster goes down, Spark can recover the parts of the RDDs from the input and pick up from where it left off. Spark does the heavy lifting for you to make sure that RDDs are fault tolerant. 

## Summary of RDD operations in Spark
Transformations and actions are different because of the way how Spark computes RDDs. 

Even though new RDDs can be defined any time, they are only computed by Spark in a *lazy fashion*, which is the first time they are used in an ACTION.
```
// Nothing would happen when Spark sees textFile() statement.
val lines = sc.textFile("in/uppercase.text")

// Nothing would happen when Spark sees filter() transformation.
val linesWithFriday = lines.filter(line => line.startsWith("Friday"))

// Spark only starts loading the uppercase.text file when first() action is called on the linesWithFriday RDD.
linesWithFriday.first()

// Spark scans the files only until the first line starting with Friday is detected. It doesn't even need to go through the entire file.
```

Transformations on RDDs are lazily evaluated, meaning that Spark will not begin to execute until it sees an action. Rather than thinking of an RDD as containing specific data, it might be better to think of each RDD as consisting of instructions on how to compute the data that we build up through transformations.
Spark uses lazy evaluation to reduce the number of passes it has to take over our data by grouping operations together.
If you are ever confused whether a given function is a transformation or action, remember that transformations return RDDs whereas actions return some other data type.

## Caching and persistence
One of the most critical Spark capacity which is to save a dataset in memory or a disk across operations for performance optimization. 
Sometimes we would like to call actions on the same RDD multiple times. If we do this naively, RDDs and all of its dependencies are recomputed each time an action is called on the RDD. This can be very expensive, especially for some iterative algorithms which would call actions on the same dataset many times. 

So, if you want to reuse and RDD in multiple actions, you can also ask Spark to persist by calling the persist() method on the RDD. When you persist an RDD, the first time it is computed in an action, it will be kept in memory across the nodes. This allows future actions to be much faster.

Example:
```
val conf = new SparkConf().setAppName("reduce").setMaster("local[*]")
    val sc = new SparkContext(conf)

    val inputIntegers = List(1, 2, 3, 4, 5)
    val integerRdd = sc.parallelize(inputIntegers)

    integerRdd.persist(StorageLevel.MEMORY_ONLY)

    integerRdd.reduce((x, y) => x * y) // fisrt action. At this point, parallelize transformation will be 
    // executed to distribute the RDD from the driver program to the worker threads. Since this RDD is 
    // persisted; it will kept in memory across the worker thread
    integerRdd.count() // when call another action on the same rdd. Spark won't parallelize the 
    // transformation again
```

There are different Storage level `MEMORY_ONLY`, `MEMORY_AND_DISK`, `MEMORY_ONLY_SER`, `MEMORY_AND_DISK_SER`.

```
RDD.persist(StorageLevel level)
RDD.cache() = RDD.persist(MEMORY_ONLY)
```
Which storage level we should choose? 
* Spark's storage levels are meant to provide different trade-offs between memory usage and CPU efficiency.
* If the RDDs can fit comfortably with the default storage level, `MEMORY_ONLY` is the ideal option. This is the most CPU efficient option, allowing operations on the RDDs to run as fast as possible.
* if not, try using `MEMORY_ONLY_SER` to make the objects much more space efficient, but still reasonably fast to access.
* Don't save to disk unless the functions that computed your datasets are expensive, or they filter a significant amount of the data.

What would happen if you attempt to cache too much data to fit in memory?
* Spark will evict old partitions automatically using a Least Recently Used cache policy
* For the `MEMORY_ONLY` storage level, spark will re-compute these partitions the next time they are needed
* For the `MEMORY_AND_DISK` storage level, spark will write the partitions to disk
* In either case, your spark job won't break even if you ask Spark to cache too much data.
* Caching unnecessary data can cause Spark to evict useful data and lead to longer re-computation time.
