package io.weaviate.spark

import io.weaviate.client6.v1.api.collections.query.FetchObjects
import org.apache.spark.sql.execution.streaming.MemoryStream
import org.apache.spark.sql.{AnalysisException, DataFrame, Encoder, Encoders}
import org.scalatest.BeforeAndAfter
import org.scalatest.funsuite.AnyFunSuite
import io.weaviate.client6.v1.api.collections.{CollectionConfig, MultiTenancy, Property, VectorConfig}
import io.weaviate.client6.v1.api.collections.tenants.Tenant
import io.weaviate.client6.v1.internal.ObjectBuilder
import org.apache.spark.SparkException

import java.util.function.Function
import java.util.{List => JList}
import scala.jdk.CollectionConverters._
import scala.reflect.io.Directory

class SparkIntegrationTest
  extends AnyFunSuite
    with SparkSessionTestWrapper
    with BeforeAndAfter {

  lazy val client = WeaviateDocker.client

  before {
    val exit_code = WeaviateDocker.start()
    assert(exit_code == 0)

    val ready = WeaviateDocker.checkReadyEndpoint()
    assert(ready)
  }

  after {
    WeaviateDocker.stop()
  }

  test("Article with strings and int") {
    WeaviateDocker.createClass()
    import spark.implicits._
    val articles = Seq(Article("Sam", "Sam and Sam", 3)).toDF

    articles.write
      .format("io.weaviate.spark.Weaviate")
      .option("scheme", "http")
      .option("host", "localhost")
      .option("port", "8080")
      .option("className", "Article")
      .mode("append")
      .save()

    val results = client.collections.use("Article").query.fetchObjects().objects()
    if (results.isEmpty) {
      println("No Articles found")
    }

    val props = results.get(0).properties()
    assert(props.get("title") == "Sam")
    assert(props.get("content") == "Sam and Sam")
    assert(props.get("wordCount") == 3)
    assert(results.size == 1)
    WeaviateDocker.deleteClass()
  }

  test("Client is recreated after it is closed") {
    val options = new WeaviateOptions(WeaviateDocker.options)
    val first = options.getClient()
    options.closeClient()
    options.closeClient()
    assert(options.getClient() ne first)
    assert(options.getClient().collections.list().isEmpty)
    options.closeClient()
  }

  test("Article with tenant") {
    client.collections.create(new CollectionConfig.Builder("Article")
      .properties(Property.text("title"), Property.text("content"), Property.integer("wordCount"))
      .vectorConfig(VectorConfig.selfProvided())
      .multiTenancy(MultiTenancy.of(_.enabled(true)))
      .build())
    client.collections.use("Article").tenants.create(Tenant.active("TenantA"), Tenant.active("TenantB"))
    import spark.implicits._
    val articles = Seq(Article("Sam", "Sam and Sam", 3)).toDF

    articles.write
      .format("io.weaviate.spark.Weaviate")
      .option("scheme", "http")
      .option("host", "localhost")
      .option("port", "8080")
      .option("className", "Article")
      .option("tenant", "TenantA")
      .option("consistencyLevel", "ONE")
      .mode("append")
      .save()

    val article = client.collections.use("Article")
    assert(article.withTenant("TenantA").query.fetchObjects().objects().size == 1)
    assert(article.withTenant("TenantB").query.fetchObjects().objects().isEmpty)
    WeaviateDocker.deleteClass()
  }

  test("Article with empty strings and int") {
    WeaviateDocker.createClass()
    import spark.implicits._
    val articles = Seq(Article("", "Sam and Sam", 3)).toDF

    articles.write
      .format("io.weaviate.spark.Weaviate")
      .option("scheme", "http")
      .option("host", "localhost")
      .option("port", "8080")
      .option("className", "Article")
      .mode("append")
      .save()

    val results = client.collections.use("Article").query.fetchObjects().objects()
    if (results.isEmpty) {
      println("No Articles found")
    }

    val props = results.get(0).properties()
    assert(results.size == 1)
    assert(props.get("title") == "")
    assert(props.get("content") == "Sam and Sam")
    assert(props.get("wordCount") == 3)
    WeaviateDocker.deleteClass()
  }

  test("Article with nulls") {
    WeaviateDocker.createClass()
    import spark.implicits._
    val articles = Seq(Article("Sam", null, 3)).toDF

    articles.write
      .format("io.weaviate.spark.Weaviate")
      .option("scheme", "http")
      .option("host", "localhost")
      .option("port", "8080")
      .option("className", "Article")
      .mode("append")
      .save()

    val results = client.collections.use("Article").query.fetchObjects().objects()
    if (results.isEmpty) {
      println("No Articles found")
    }

    val props = results.get(0).properties()
    assert(results.size == 1)
    assert(props.get("title") == "Sam")
    assert(props.get("content") == "")
    assert(props.get("wordCount") == 3)
    WeaviateDocker.deleteClass()
  }

  test("Article with strings and int Streaming Write") {
    WeaviateDocker.createClass(
      Property.textArray("keywords"),
      Property.text("customId"),
      Property.bool("myBool"),
    )
    import spark.implicits._
    implicit val articleEncoder: Encoder[ArticleWithAll] = Encoders.product[ArticleWithAll]
    val inputStream: MemoryStream[ArticleWithAll] = new MemoryStream[ArticleWithAll](1, spark.sqlContext, Some(1))
    val inputStreamDF = inputStream.toDF

    val articles = List.fill(20)(ArticleWithAll("Sam", "Sam and Sam", 3, null, "not-used", true))

    val path = java.nio.file.Files.createTempDirectory("weaviate-spark-connector-streaming-test")
    val streamingWrite = inputStreamDF.writeStream
      .format("io.weaviate.spark.Weaviate")
      .option("scheme", "http")
      .option("host", "localhost")
      .option("port", "8080")
      .option("batchSize", 6)
      .option("className", "Article")
      .option("checkpointLocation", path.toAbsolutePath.toString)
      .outputMode("append")
      .start()

    inputStream.addData(articles)
    streamingWrite.processAllAvailable()

    val results = client.collections.use("Article").query.fetchObjects().objects()
    if (results.isEmpty) {
      println("Found no Articles")
    }

    val props = results.get(0).properties()
    assert(props.get("title") == "Sam")
    assert(props.get("content") == "Sam and Sam")
    assert(props.get("wordCount") == 3)
    assert(results.size == 20)
    WeaviateDocker.deleteClass()
    val dir = new Directory(path.toFile)
    dir.deleteRecursively()
  }

  test("Article with all datatypes") {
    import spark.implicits._
    case class TestCase(name: String, weaviateDataType: String, df: DataFrame, expected: Any)
    val cases = Seq(
      TestCase("byteTestCase", "int",
        Seq(ArticleWithByte("Sam", "Sam and Sam", 3, 1.toByte)).toDF, 1.0),
      TestCase("shortTestCase", "int",
        Seq(ArticleWithShort("Sam", "Sam and Sam", 3, 1.toShort)).toDF, 1.0),
      TestCase("longTestCase", "int",
        Seq(ArticleWithLong("Sam", "Sam and Sam", 3, 1.toLong)).toDF, 1.0),
      TestCase("floatTestCase", "number",
        Seq(ArticleWithFloat("Sam", "Sam and Sam", 3, 0.01f)).toDF, 0.01f),
      TestCase("doubleTestCase", "number",
        Seq(ArticleWithDouble("Sam", "Sam and Sam", 3, 0.01)).toDF, 0.01),
      TestCase("boolTestCase", "boolean",
        Seq(ArticleWithBoolean("Sam", "Sam and Sam", 3, true)).toDF, true),
    )

    for (c <- cases) {
      println(s"Running test case: ${c.name}")
      WeaviateDocker.createClass(new Property.Builder(c.name, c.weaviateDataType).build())

      c.df.write
        .format("io.weaviate.spark.Weaviate")
        .option("scheme", "http")
        .option("host", "localhost")
        .option("port", "8080")
        .option("className", "Article")
        .mode("append")
        .save()
      val results = client.collections.use("Article").query.fetchObjects().objects()

      if (results.isEmpty) {
        println("Found no Articles")
      }

      assert(results.size == 1)
      val props = results.get(0).properties()
      assert(props.get(c.name) == c.expected)
      WeaviateDocker.deleteClass()
    }
  }

  test("Article with strings and date") {
    WeaviateDocker.createClass(
      Property.date("date")
    )
    import spark.implicits._
    val javaDates = Seq(
      java.sql.Date.valueOf("1969-12-31"),
      java.sql.Date.valueOf("1970-01-01"),
      java.sql.Date.valueOf("2022-11-18"),
    )
    val articles = javaDates.map(ArticleWithDate("Sam", "Sam and Sam", 3, _)).toDF

    articles.write
      .format("io.weaviate.spark.Weaviate")
      .option("scheme", "http")
      .option("host", "localhost")
      .option("port", "8080")
      .option("className", "Article")
      .mode("append")
      .save()

    val results = client.collections.use("Article").query.fetchObjects().objects()

    if (results.isEmpty) {
      println("Found no Articles")
    }

    val objects = results
      .asScala
      .sortBy(_.properties().get("date").asInstanceOf[java.time.OffsetDateTime])

    assert(objects.size == 3)

    val expectedDates = Seq(
      "1969-12-31T00:00Z",
      "1970-01-01T00:00Z",
      "2022-11-18T00:00Z",
    )
    objects.zip(expectedDates).foreach {
      case (obj, expectedDate) =>
        val props = obj.properties()
        assert(props.get("title") == "Sam")
        assert(props.get("content") == "Sam and Sam")
        assert(props.get("wordCount") == 3)
        assert(props.get("date").toString == expectedDate)
    }
    WeaviateDocker.deleteClass()
  }

  test("Article with string array") {
    WeaviateDocker.createClass(
      Property.textArray("keywords")
    )
    import spark.implicits._
    val articles = Seq(ArticleWithStringArray("Sam", "Sam and Sam", 3, Array("yo", "hey"))).toDF

    articles.write
      .format("io.weaviate.spark.Weaviate")
      .option("scheme", "http")
      .option("host", "localhost")
      .option("port", "8080")
      .option("className", "Article")
      .mode("append")
      .save()

    val results = client.collections.use("Article").query.fetchObjects().objects()
    if (results.isEmpty) {
      println("Found no Articles")
    }

    assert(results.size == 1)
    val props = results.get(0).properties()
    assert(props.get("title") == "Sam")
    assert(props.get("content") == "Sam and Sam")
    assert(props.get("wordCount") == 3)
    assert(props.get("keywords") == List("yo", "hey").asJava)
    WeaviateDocker.deleteClass()
  }

  test("Article with empty string array") {
    WeaviateDocker.createClass(
      Property.textArray("keywords")
    )
    import spark.implicits._
    val articles = Seq(ArticleWithStringArray("Sam", "Sam and Sam", 3, Array())).toDF

    articles.write
      .format("io.weaviate.spark.Weaviate")
      .option("scheme", "http")
      .option("host", "localhost")
      .option("port", "8080")
      .option("className", "Article")
      .mode("append")
      .save()

    val results = client.collections.use("Article").query.fetchObjects().objects()
    if (results.isEmpty) {
      println("Found no Articles")
    }

    assert(results.size == 1)
    val props = results.get(0).properties()
    assert(props.get("title") == "Sam")
    assert(props.get("content") == "Sam and Sam")
    assert(props.get("wordCount") == 3)
    assert(props.get("keywords") == List().asJava)
    WeaviateDocker.deleteClass()
  }

  test("Article with double array") {
    WeaviateDocker.createClass(
      Property.numberArray("doubles")
    )
    import spark.implicits._
    val articles = Seq(ArticleWithDoubleArray("Sam", "Sam and Sam", 3, Array(1.0, 2.0, 3.0))).toDF

    articles.write
      .format("io.weaviate.spark.Weaviate")
      .option("scheme", "http")
      .option("host", "localhost")
      .option("port", "8080")
      .option("className", "Article")
      .mode("append")
      .save()

    val results = client.collections.use("Article").query.fetchObjects().objects()
    if (results.isEmpty) {
      println("Found no Articles")
    }

    assert(results.size == 1)
    val props = results.get(0).properties()
    assert(props.get("title") == "Sam")
    assert(props.get("content") == "Sam and Sam")
    assert(props.get("wordCount") == 3)
    assert(props.get("doubles") == List(1.0, 2.0, 3.0).asJava)
    WeaviateDocker.deleteClass()
  }

  test("Article with int array") {
    WeaviateDocker.createClass(
      Property.integerArray("ints")
    )
    import spark.implicits._
    val articles = Seq(ArticleWithIntArray("Sam", "Sam and Sam", 3, Array(1, 2, 3))).toDF

    articles.write
      .format("io.weaviate.spark.Weaviate")
      .option("scheme", "http")
      .option("host", "localhost")
      .option("port", "8080")
      .option("className", "Article")
      .mode("append")
      .save()

    val results = client.collections.use("Article").query.fetchObjects().objects()
    if (results.isEmpty) {
      println("Found no Articles")
    }

    assert(results.size == 1)
    val props = results.get(0).properties()
    assert(props.get("title") == "Sam")
    assert(props.get("content") == "Sam and Sam")
    assert(props.get("wordCount") == 3)
    assert(props.get("ints") == List[Long](1l, 2l, 3l).asJava) // TODO: why are these coming back as dubs?
    WeaviateDocker.deleteClass()
  }

  test("Test empty strings and large batch") {
    WeaviateDocker.createClass()
    import spark.implicits._
    val articles = (1 to 22).map(_ => Article("", "", 0)).toDF

    articles.write
      .format("io.weaviate.spark.Weaviate")
      .option("scheme", "http")
      .option("host", "localhost")
      .option("port", "8080")
      .option("className", "Article")
      .option("batchSize", 10)
      .mode("append")
      .save()

    val results = client.collections.use("Article").query.fetchObjects().objects()
    if (results.isEmpty) {
      println("Found no Articles")
    }
    assert(results.size == 22)
    val props = (0 to 22 - 1).map(i => results.get(i).properties())
    results.forEach(obj => {
      assert(obj.properties().get("wordCount") == 0)
      assert(obj.properties().get("content") == "")
      assert(obj.properties().get("title") == "")
    })
    WeaviateDocker.deleteClass()
  }

  test("Test dataset size equal batch size") {
    WeaviateDocker.createClass()
    import spark.implicits._
    val articles = (1 to 10).map(_ => Article("", "", 0)).toDF

    articles.write
      .format("io.weaviate.spark.Weaviate")
      .option("scheme", "http")
      .option("host", "localhost")
      .option("port", "8080")
      .option("className", "Article")
      .option("batchSize", 10)
      .mode("append")
      .save()

    val results = client.collections.use("Article").query.fetchObjects().objects()
    if (results.isEmpty) {
      println("Found no Articles")
    }
    assert(results.size == 10)
    val props = (0 to 10 - 1).map(i => results.get(i).properties())
    results.forEach(obj => {
      assert(obj.properties().get("wordCount") == 0)
      assert(obj.properties().get("content") == "")
      assert(obj.properties().get("title") == "")
    })
    WeaviateDocker.deleteClass()
  }

  test("Test dataset size being 1 less than batch size") {
    WeaviateDocker.createClass()
    import spark.implicits._
    val articles = (1 to 9).map(_ => Article("", "", 0)).toDF

    articles.write
      .format("io.weaviate.spark.Weaviate")
      .option("scheme", "http")
      .option("host", "localhost")
      .option("port", "8080")
      .option("className", "Article")
      .option("batchSize", 9)
      .mode("append")
      .save()

    val results = client.collections.use("Article").query.fetchObjects().objects()
    if (results.isEmpty) {
      println("Found no Articles")
    }
    assert(results.size == 9)
    val props = (0 to 9 - 1).map(i => results.get(i).properties())
    results.forEach(obj => {
      assert(obj.properties().get("wordCount") == 0)
      assert(obj.properties().get("content") == "")
      assert(obj.properties().get("title") == "")
    })
    WeaviateDocker.deleteClass()
  }

  test("Test dataset size being 1 more than batch size") {
    WeaviateDocker.createClass()
    import spark.implicits._
    val articles = (1 to 11).map(_ => Article("", "", 0)).toDF

    articles.write
      .format("io.weaviate.spark.Weaviate")
      .option("scheme", "http")
      .option("host", "localhost")
      .option("port", "8080")
      .option("className", "Article")
      .option("batchSize", 11)
      .mode("append")
      .save()

    val results = client.collections.use("Article").query.fetchObjects().objects()
    if (results.isEmpty) {
      println("Found no Articles")
    }
    assert(results.size == 11)
    val props = (0 to 11 - 1).map(i => results.get(i).properties())
    results.forEach(obj => {
      assert(obj.properties().get("wordCount") == 0)
      assert(obj.properties().get("content") == "")
      assert(obj.properties().get("title") == "")
    })
    WeaviateDocker.deleteClass()
  }

  test("Article different order") {
    WeaviateDocker.createClass()
    import spark.implicits._
    val articles = Seq(ArticleDifferentOrder("Sam and Sam", 3, "Sam")).toDF

    articles.write
      .format("io.weaviate.spark.Weaviate")
      .option("scheme", "http")
      .option("host", "localhost")
      .option("port", "8080")
      .option("className", "Article")
      .mode("append")
      .save()

    val results = client.collections.use("Article").query.fetchObjects().objects()
    if (results.isEmpty) {
      println("Found no Articles")
    }

    val props = results.get(0).properties()
    assert(props.get("title") == "Sam")
    assert(props.get("content") == "Sam and Sam")
    assert(props.get("wordCount") == 3)
    assert(results.size == 1)
    WeaviateDocker.deleteClass()
  }

  test("Article with Spark provided vectors") {
    WeaviateDocker.createClass()
    import spark.implicits._
    val articles = Seq(ArticleWithVector("Sam", "Sam and Sam", 3, Array(0.01f, 0.02f))).toDF

    articles.write
      .format("io.weaviate.spark.Weaviate")
      .option("scheme", "http")
      .option("host", "localhost")
      .option("port", "8080")
      .option("className", "Article")
      .option("vector", "vector")
      .mode("append")
      .save()

    val opts: Function[FetchObjects.Builder, ObjectBuilder[FetchObjects]] = {
      o => o.includeVector()
    }
    val results = client.collections.use("Article").query.fetchObjects(opts).objects()
    if (results.isEmpty) {
      println("Found no Articles")
    }

    assert(results.get(0).vectors().getDefaultSingle sameElements Array(0.01f, 0.02f))
    val props = results.get(0).properties()
    assert(props.get("title") == "Sam")
    assert(props.get("content") == "Sam and Sam")
    assert(props.get("wordCount") == 3)
    assert(results.size == 1)
    WeaviateDocker.deleteClass()
  }

  test("Article with custom IDs") {
    WeaviateDocker.createClass()
    import spark.implicits._
    val id = java.util.UUID.randomUUID.toString
    val articles = Seq(ArticleWithID(id, "Sam", "Sam and Sam", 3)).toDF

    articles.write
      .format("io.weaviate.spark.Weaviate")
      .option("scheme", "http")
      .option("host", "localhost")
      .option("port", "8080")
      .option("className", "Article")
      .option("id", "idCol")
      .mode("append")
      .save()

    val results = client.collections.use("Article").query.fetchObjects().objects()
    if (results.isEmpty) {
      println("Found no Articles")
    }

    assert(results.get(0).uuid() == id)
    val props = results.get(0).properties()
    assert(props.get("title") == "Sam")
    assert(props.get("content") == "Sam and Sam")
    assert(props.get("wordCount") == 3)
    assert(results.size == 1)
  }

  test("Article with invalid IDs") {
    WeaviateDocker.createClass()
    import spark.implicits._
    val id = "invalid-uuid"
    val articles = Seq(ArticleWithID(id, "Sam", "Sam and Sam", 3)).toDF

    val exception = intercept[SparkException] {
      articles.write
        .format("io.weaviate.spark.Weaviate")
        .option("scheme", "http")
        .option("host", "localhost")
        .option("port", "8080")
        .option("className", "Article")
        .option("id", "idCol")
        .mode("append")
        .save()
    }
    assert(exception.getMessage.contains("invalid UUID"))
  }
  
  test("Article with partially invalid batch") {
    WeaviateDocker.createClass()
    import spark.implicits._
    val id = java.util.UUID.randomUUID.toString
    val articles = Seq(
      ArticleWithID(id, "Sam", "Sam and Sam", 3),
      ArticleWithID("invalid-uuid", "Susie", "Big Cat", 2)
    ).toDF

    val exception = intercept[SparkException] {
      articles.write
        .format("io.weaviate.spark.Weaviate")
        .option("scheme", "http")
        .option("host", "localhost")
        .option("port", "8080")
        .option("className", "Article")
        .option("id", "idCol")
        .mode("append")
        .save()
    }
    assert(exception.getMessage.contains("invalid UUID"))
  }

  test("Article with extra columns") {
    WeaviateDocker.createClass()
    import spark.implicits._
    val articles = Seq(ArticleWithExtraCols("Sam", "Big Dog", "Sam and Sam", 3, 1900)).toDF

    assertThrows[AnalysisException] {
      articles.write
        .format("io.weaviate.spark.Weaviate")
        .option("scheme", "http")
        .option("host", "localhost")
        .option("port", "8080")
        .option("className", "Article")
        .mode("append")
        .save()
    }
  }

  test("Article with all datatypes using gRPC") {
    import spark.implicits._
    case class TestCase(name: String, weaviateDataType: String, df: DataFrame, expected: Any)
    val cases = Seq(
      TestCase("byteTestCase", "int",
        Seq(ArticleWithByte("Sam", "Sam and Sam", 3, 1.toByte)).toDF, 1.0),
      TestCase("shortTestCase", "int",
        Seq(ArticleWithShort("Sam", "Sam and Sam", 3, 1.toShort)).toDF, 1.0),
      TestCase("longTestCase", "int",
        Seq(ArticleWithLong("Sam", "Sam and Sam", 3, 1.toLong)).toDF, 1.0),
      TestCase("floatTestCase", "number",
        Seq(ArticleWithFloat("Sam", "Sam and Sam", 3, 0.01f)).toDF, 0.01f),
      TestCase("doubleTestCase", "number",
        Seq(ArticleWithDouble("Sam", "Sam and Sam", 3, 0.01)).toDF, 0.01),
      TestCase("boolTestCase", "boolean",
        Seq(ArticleWithBoolean("Sam", "Sam and Sam", 3, true)).toDF, true),
    )

    for (c <- cases) {
      println(s"Running test case: ${c.name}")
      WeaviateDocker.createClass(
        new Property.Builder(c.name, c.weaviateDataType).build()
      )

      c.df.write
        .format("io.weaviate.spark.Weaviate")
        .option("scheme", "http")
        .option("host", "localhost")
        .option("port", "8080")
        .option("grpc:host", "localhost")
        .option("grpc:port", "50051")
        .option("className", "Article")
        .mode("append")
        .save()

      val results = client.collections.use("Article").query.fetchObjects().objects()
      if (results.isEmpty) {
        println("Found no Articles")
      }

      assert(results.size == 1)
      val props = results.get(0).properties()
      assert(props.get(c.name) == c.expected)
      WeaviateDocker.deleteClass()
    }
  }

  test("Object property with Books with gRPC") {
    val className = "Books"
    WeaviateDocker.createBooksClass()
    val df = spark.read.option("multiline", true).json("src/test/resources/books.json")

    df.write
      .format("io.weaviate.spark.Weaviate")
      .option("scheme", "http")
      .option("host", "localhost")
      .option("port", "8080")
      .option("grpc:host", "localhost")
      .option("grpc:port", "50051")
      .option("className", className)
      .mode("append")
      .save()

    val results = client.collections.use(className).query.fetchObjects().objects()
    if (results.isEmpty) {
      println(s"Found no data for ${className}")
    }

    assert(results.size == 3)
    results.forEach(r => {
      val props = r.properties()
      assert(props.get("title") != null)
      assert(props.get("author") != null)
      assert(props.get("author").isInstanceOf[java.util.Map[String, Object]])
      val author = props.get("author").asInstanceOf[java.util.Map[String, Object]]
      assert(author.get("name") != null)
      assert(author.get("name").isInstanceOf[java.util.Map[String, Object]])
      val name = author.get("name").asInstanceOf[java.util.Map[String, Object]]
      assert(name.get("firstName") != null)
      assert(name.get("lastName") != null)
      if (name.get("firstName").asInstanceOf[String].equals("Stephen")) {
        assert(author.get("age") == null)
      } else {
        assert(author.get("age") != null)
      }
    })
    WeaviateDocker.deleteBooksClass()
  }

  test("Object Array property with Authors with gRPC") {
    val className = "Authors"
    WeaviateDocker.createAuthorsClass()
    val df = spark.read.option("multiline", true).json("src/test/resources/authors.json")

    df.write
      .format("io.weaviate.spark.Weaviate")
      .option("scheme", "http")
      .option("host", "localhost")
      .option("port", "8080")
      .option("grpc:host", "localhost")
      .option("grpc:port", "50051")
      .option("className", className)
      .mode("append")
      .save()

    val results = client.collections.use(className).query.fetchObjects().objects()
    if (results.isEmpty) {
      println(s"Found no data for ${className}")
    }

    assert(results.size == 4)
    results.forEach(r => {
      val props = r.properties()
      assert(props.get("genre") != null)
      val genre = props.get("genre").asInstanceOf[String]
      if (genre.equals("to be defined") || genre.equals("empty")) {
        assert(props.get("authors") == null || props.get("authors").asInstanceOf[JList[_]].isEmpty)
      } else {
        assert(props.get("authors") != null)
        assert(props.get("authors").isInstanceOf[java.util.List[java.util.Map[String, Object]]])
        val authors = props.get("authors").asInstanceOf[java.util.List[java.util.Map[String, Object]]]
        authors.forEach(author => {
          assert(author.get("firstName") != null)
          assert(author.get("lastName") != null)
          assert(author.get("isAlive") != null)
        })
      }
    })
    WeaviateDocker.deleteAuthorsClass()
  }

  test("Write with wrong Weaviate address") {
    WeaviateDocker.createClass()
    import spark.implicits._
    val articles = Seq(Article("Sam", "Sam and Sam", 3)).toDF

    val exception = intercept[Exception] {
      articles.write
        .format("io.weaviate.spark.Weaviate")
        .option("scheme", "http")
        .option("host", "localhost")
        .option("port", "1234")
        .option("className", "Article")
        .mode("append")
        .save()
    }

    assert(exception.getMessage.contains("Connection refused"))
  }

  test("Article with Spark provided embeddings") {
    WeaviateDocker.createClass()
    import spark.implicits._
    val articles = Seq(ArticleWithEmbedding("Title", "Some content", 3, Array(0.111f, 0.222f))).toDF

    articles.write
      .format("io.weaviate.spark.Weaviate")
      .option("scheme", "http")
      .option("host", "localhost")
      .option("port", "8080")
      .option("className", "Article")
      .option("vector", "embedding")
      .mode("append")
      .save()

    val results = client.collections.use("Article").query.fetchObjects(o => o.includeVector()).objects()
    if (results.isEmpty) {
      println("Found no Articles")
    }

    assert(results.get(0).vectors().getDefaultSingle sameElements Array(0.111f, 0.222f))
    val props = results.get(0).properties()
    assert(props.get("title") == "Title")
    assert(props.get("content") == "Some content")
    assert(props.get("wordCount") == 3)
    assert(results.size == 1)
    WeaviateDocker.deleteClass()
  }

  test("RegularVectors with Spark provided regular named vectors") {
    WeaviateDocker.createRegularVectorsClass()
    import spark.implicits._
    val regularVectors = Seq(RegularVectorsWithVectors("Title", Array(0.111f, 0.222f))).toDF

    regularVectors.write
      .format("io.weaviate.spark.Weaviate")
      .option("scheme", "http")
      .option("host", "localhost")
      .option("port", "8080")
      .option("grpc:host", "localhost")
      .option("grpc:port", "50051")
      .option("className", "RegularVectors")
      .option("vectors:regular", "embedding")
      .mode("append")
      .save()

    val results = client.collections.use("RegularVectors").query.fetchObjects(o => o.includeVector()).objects()
    if (results.isEmpty) {
      println("Found no RegularVectors")
    }

    assert(results.size == 1)
    assert(results.get(0).vectors().getSingle("regular") sameElements Array(0.111f, 0.222f))
    val props = results.get(0).properties()
    assert(props.get("title") == "Title")
    WeaviateDocker.deleteRegularVectorsClass()
  }

  test("MultiVectors with Spark provided named vectors") {
    WeaviateDocker.createMultiVectorsClass()
    import spark.implicits._
    val namedVectors = Seq(MultiVectorWithAllVectors("Title", Array(0.111f, 0.222f), Array(Array(0.1f, 0.2f), Array(0.3f, 0.4f)))).toDF

    namedVectors.write
      .format("io.weaviate.spark.Weaviate")
      .option("scheme", "http")
      .option("host", "localhost")
      .option("port", "8080")
      .option("grpc:host", "localhost")
      .option("grpc:port", "50051")
      .option("className", "MultiVectors")
      .option("vectors:regular", "regularVector")
      .option("multiVectors:colbert", "multiVector")
      .mode("append")
      .save()

    val opts: Function[FetchObjects.Builder, ObjectBuilder[FetchObjects]] = {
      o => o.includeVector()
    }
    val results = client.collections.use("MultiVectors").query.fetchObjects(opts).objects()
    if (results.isEmpty) {
      println("Found no MultiVectors")
    }

    assert(results.size == 1)
    assert(results.get(0).vectors().getSingle("regular") sameElements Array(0.111f, 0.222f))
    assert(results.get(0).vectors().getMulti("colbert").length == 2)
    assert(results.get(0).vectors().getMulti("colbert")(0) sameElements Array(0.1f, 0.2f))
    assert(results.get(0).vectors().getMulti("colbert")(1) sameElements Array(0.3f, 0.4f))
    val props = results.get(0).properties()
    assert(props.get("title") == "Title")
    WeaviateDocker.deleteMultiVectorsClass()
  }

  test("MixedVectors with Spark provided named vectors") {
    WeaviateDocker.createMixedVectorsClass()
    import spark.implicits._
    val namedVectors = Seq(MixedVectorWithAllVectors("Mixed title",
      Array(0.111f, 0.222f), Array(-0.111f, -0.222f),
      Array(Array(0.1f, 0.2f), Array(0.3f, 0.4f)), Array(Array(-0.1f, -0.2f), Array(-0.3f, -0.4f)))).toDF

    namedVectors.write
      .format("io.weaviate.spark.Weaviate")
      .option("scheme", "http")
      .option("host", "localhost")
      .option("port", "8080")
      .option("grpc:host", "localhost")
      .option("grpc:port", "50051")
      .option("className", "MixedVectors")
      .option("vectors:regular", "regularVector")
      .option("vectors:regular2", "embedding")
      .option("multiVectors:colbert", "multiVector")
      .option("multiVectors:colbert2", "colbert")
      .mode("append")
      .save()

    val opts: Function[FetchObjects.Builder, ObjectBuilder[FetchObjects]] = {
      o => o.includeVector()
    }
    val results = client.collections.use("MixedVectors").query.fetchObjects(opts).objects()
    if (results.isEmpty) {
      println("Found no MixedVectors")
    }

    assert(results.size == 1)
    assert(results.get(0).vectors().getSingle("regular") sameElements Array(0.111f, 0.222f))
    assert(results.get(0).vectors().getSingle("regular2") sameElements Array(-0.111f, -0.222f))
    assert(results.get(0).vectors().getMulti("colbert").length == 2)
    assert(results.get(0).vectors().getMulti("colbert")(0) sameElements Array(0.1f, 0.2f))
    assert(results.get(0).vectors().getMulti("colbert")(1) sameElements Array(0.3f, 0.4f))
    assert(results.get(0).vectors().getMulti("colbert2").length == 2)
    assert(results.get(0).vectors().getMulti("colbert2")(0) sameElements Array(-0.1f, -0.2f))
    assert(results.get(0).vectors().getMulti("colbert2")(1) sameElements Array(-0.3f, -0.4f))
    val props = results.get(0).properties()
    assert(props.get("title") == "Mixed title")
    WeaviateDocker.deleteMixedVectorsClass()
  }

  test("Geo coordinates") {
    WeaviateDocker.createGeoClass()
    import spark.implicits._
    import org.apache.spark.sql.functions._

    val dataFrame = Seq(GeoWithCoordinates("Title1", GeoCoordinates(latitude = 52.3932696, longitude = 4.8374263))).toDF

    dataFrame.printSchema()
    dataFrame.show(truncate = false)

    dataFrame.withColumn("geo", to_json(col("geo"))).write
      .format("io.weaviate.spark.Weaviate")
      .option("scheme", "http")
      .option("host", "localhost")
      .option("port", "8080")
      .option("grpc:host", "localhost")
      .option("grpc:port", "50051")
      .option("className", "GeoClass")
      .mode("append")
      .save()

    val results = client.collections.use("GeoClass").query.fetchObjects().objects()
    if (results.isEmpty) {
      println("Found no GeoClass")
    }

    assert(results.size == 1)
    val props = results.get(0).properties()
    assert(props.get("title") == "Title1")
    assert(props.get("geo") != null)
    WeaviateDocker.deleteGeoClass()
  }
}

class SparkIntegrationTestsOpenAI
  extends AnyFunSuite
    with SparkSessionTestWrapper
    with BeforeAndAfter {

  lazy val client = WeaviateDocker.client

  before {
    val exit_code = WeaviateDocker.start(vectorizerModule = "text2vec-openai")
    assert(exit_code == 0)

    val ready = WeaviateDocker.checkReadyEndpoint()
    assert(ready)
  }

  after {
    WeaviateDocker.stop()
  }

  test("Set OpenAI API key with incorrect value") {
    WeaviateDocker.createClassWithText2VecOpenAIVectorizer()

    import spark.implicits._
    val articles = Seq(Article("Sam", "Big Dog", 3), Article("Susie", "Big Cat", 2)).toDF

    val exception = intercept[Exception] {
      articles.write
        .format("io.weaviate.spark.Weaviate")
        .option("scheme", "http")
        .option("host", "localhost")
        .option("port", "8080")
        .option("header:X-OpenAI-Api-Key", "shouldntwork")
        .option("className", "Article")
        .mode("append")
        .save()
    }
    assert(exception.getMessage.contains("Incorrect API key provided: shouldntwork"))
  }
}