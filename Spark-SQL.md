# Spark SQL
This page describes how to use MongoDB with Spark SQL through the mongo-spark
connector.

## RDD to DataFrame
In order to use Spark SQL with MongoDB, the collection must be translated into
a structured form. An RDD of Documents can be translated into a Spark SQL
DataFrame if there is a provided schema. Users of server 3.2 can utilize the
`getSchema` method to generate a schema from a sample of Documents in the
desired collection.

Example code:

```java 
MongoSparkContext msc = new MongoSparkContext(sparkConf);
MongoClientProvider clientProvider = new MongoSparkClientProvider(uri);
MongoCollectionProvider<Document> collectionProvider =
        new MongoSparkCollectionProvider<>(Document.class, clientProvider, database, collection);

SQLContext sqlContext = new SQLContext(msc);

StructType schema = SchemaProvider.getSchema(collectionProvider, 1000);

JavaRDD<Row> rdd = msc.parallelize(Document.class, collectionProvider, splitKey)
                      .map(doc -> DocumentRowConverter.documentToRow(doc, schema));

DataFrame frame = sqlContext.createDataFrame(rdd, schema);
frame.registerTempTable("test");

List<Row> results = sqlContext.sql("SELECT * FROM test").collectAsList();
```