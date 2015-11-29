# spark-shell
This page describes how to use the connector interactively in the spark-shell.

## Setup

It is recommended to use the fatJar method if no other dependencies are
necessary.

### fatJar

1. Obtain the fat jar for the connector by running `./gradlew fatJar` in the
   project directory.
2. Start the spark-shell, specifying the fat jar as a dependency:
```shell
spark-shell --jars $MONGO_SPARK_HOME/build/libs/mongo-spark-1.0-SNAPSHOT-fat.jar
```

### jar

1. Obtain the jar for the connector by running `./gradlew jar` in the project
   directory.
2. The mongo-spark codebase is dependent on the
   [3.x mongo-java-driver](https://github.com/mongodb/mongo-java-driver).
   When starting the shell, be sure to include the mongo-java-driver jar as a
   dependency.
```shell
spark-shell --jars $MONGO_JAVA_DRIVER_JAR_PATH,$MONGO_SPARK_HOME/build/libs/mongo-spark-1.0-SNAPSHOT.jar
```

## Interactive Mode

After launching the spark-shell, statements may be executed as in the scala interpreter.

For example:
```scala
import com.mongodb.spark.MongoSparkContext
import com.mongodb.spark.MongoSparkClientProvider
import com.mongodb.spark.MongoSparkCollectionProvider
import org.apache.spark.SparkConf
import org.bson.Document

val conf = new SparkConf();
sc.stop() // shell can only have one sparkContext at a time
val msc = new MongoSparkContext(conf)
val splitKey = "_id"
val uri = "mongodb://127.0.0.1/" //MongoDB connection format
val clientProvider = new MongoSparkClientProvider(uri)
val collectionProvider = new MongoSparkCollectionProvider(classOf[Document], clientProvider, "database", "collection")
val rdd = msc.parallelize(classOf[Document], collectionProvider, splitKey ).rdd

// apply transformations and actions to rdd...
```