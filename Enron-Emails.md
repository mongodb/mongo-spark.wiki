# Enron Emails

This example accomplishes the same goal as the 
[Enron Emails example for mongo-hadoop](https://github.com/mongodb/mongo-hadoop/wiki/Enron-Emails-Example).

## Goal

Each document in the data set contains a single e-mail, including headers
for sender and recipients. In this example we will build a list of the
unique sender/recipient pairs, counting how many times each pair occurs.

## Setup

Obtain the dataset
[here](http://mongodb-enron-email.s3-website-us-east-1.amazonaws.com/)
and follow the instructions to import the dataset into MongoDB.

## Code

```java
MongoSparkContext msc = new MongoSparkContext(sparkConf);
MongoClientProvider clientProvider = new MongoSparkClientProvider(uri);
MongoCollectionProvider<Document> inputCollectionProvider =
        new MongoSparkCollectionProvider<>(Document.class, clientProvider, "enron_mail", "messages");

JavaRDD<Document> rdd =
        msc.parallelize(Document.class, inputCollectionProvider, "_id")
           .flatMapToPair(doc -> {
               List<Tuple2<Tuple2<String, String>, Integer>> tuples = new ArrayList<>();
               Document headers = doc.get("headers", Document.class);

               if (headers.getString("To") != null && headers.getString("From") != null) {
                   String from = headers.getString("From");

                   for (String recipient : headers.getString("To").split(",")) {
                       String to = recipient.trim();
                       if (to.length() > 0) {
                           tuples.add(new Tuple2<>(new Tuple2<>(from, to), 1));
                       }
                   }
               }
               return tuples;
           })
           .reduceByKey((a, b) -> a + b)
           .map(t -> new Document("_id", new Document("f", t._1()._1())
                                              .append("t", t._1()._2()))
                          .append("count", t._2()));

MongoCollectionProvider<Document> outputCollectionProvider =
        new MongoSparkCollectionProvider<>(Document.class, clientProvider, "enron_mail", "message_pairs");

writeToMongo(rdd.rdd(), outputCollectionProvider, true, false);

msc.stop();
```