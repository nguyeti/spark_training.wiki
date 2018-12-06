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
2. loading an externa dataset 
