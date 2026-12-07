package io.weaviate.spark

import io.weaviate.client6.v1.api.collections.query.ConsistencyLevel
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.scalatest.funsuite.AnyFunSuite

import scala.jdk.CollectionConverters._

class TestWeaviateOptions extends AnyFunSuite {
  test("Test fields are set correctly with a Tenant") {
    val options: CaseInsensitiveStringMap =
      new CaseInsensitiveStringMap(Map("scheme" -> "http", "host" -> "localhost", "className" -> "pinball", "tenant" -> "TenantA").asJava)
    val weaviateOptions: WeaviateOptions = new WeaviateOptions(options)

    assert(weaviateOptions.scheme == "http")
    assert(weaviateOptions.host == "localhost")
    assert(weaviateOptions.className == "pinball")
    assert(weaviateOptions.tenant == "TenantA")
    assert(weaviateOptions.batchSize == 100)
    assert(weaviateOptions.retries == 2)
    assert(weaviateOptions.retriesBackoff == 2)
  }

  test("Test fields are set correctly, batchSize and retries is defaulted") {
    val options: CaseInsensitiveStringMap =
      new CaseInsensitiveStringMap(Map("scheme" -> "http", "host" -> "localhost", "className" -> "pinball").asJava)
    val weaviateOptions: WeaviateOptions = new WeaviateOptions(options)

    assert(weaviateOptions.scheme == "http")
    assert(weaviateOptions.host == "localhost")
    assert(weaviateOptions.className == "pinball")
    assert(weaviateOptions.tenant == null)
    assert(weaviateOptions.batchSize == 100)
    assert(weaviateOptions.retries == 2)
    assert(weaviateOptions.retriesBackoff == 2)
  }

  test("Test fields are set correctly, batchSize and retries is set") {
    val options: CaseInsensitiveStringMap =
      new CaseInsensitiveStringMap(Map("scheme" -> "http", "host" -> "localhost",
        "className" -> "pinball", "batchSize" -> "19", "retries" -> "5", "retriesBackoff" -> "5").asJava)
    val weaviateOptions: WeaviateOptions = new WeaviateOptions(options)

    assert(weaviateOptions.scheme == "http")
    assert(weaviateOptions.host == "localhost")
    assert(weaviateOptions.className == "pinball")
    assert(weaviateOptions.tenant == null)
    assert(weaviateOptions.batchSize == 19)
    assert(weaviateOptions.retries == 5)
    assert(weaviateOptions.retriesBackoff == 5)
  }

  test("Test fields are set correctly, timeout is set") {
    val options: CaseInsensitiveStringMap =
      new CaseInsensitiveStringMap(Map("scheme" -> "http", "host" -> "localhost",
        "className" -> "pinball", "batchSize" -> "19", "retries" -> "5", "retriesBackoff" -> "5",
        "timeout" -> "120").asJava)
    val weaviateOptions: WeaviateOptions = new WeaviateOptions(options)

    assert(weaviateOptions.scheme == "http")
    assert(weaviateOptions.host == "localhost")
    assert(weaviateOptions.className == "pinball")
    assert(weaviateOptions.tenant == null)
    assert(weaviateOptions.batchSize == 19)
    assert(weaviateOptions.retries == 5)
    assert(weaviateOptions.retriesBackoff == 5)
    assert(weaviateOptions.timeout == 120)
  }

  test("Test fields are set correctly, timeout is defaulted") {
    val options: CaseInsensitiveStringMap =
      new CaseInsensitiveStringMap(Map("scheme" -> "http", "host" -> "localhost",
        "className" -> "pinball", "batchSize" -> "19", "retries" -> "5", "retriesBackoff" -> "5").asJava)
    val weaviateOptions: WeaviateOptions = new WeaviateOptions(options)

    assert(weaviateOptions.scheme == "http")
    assert(weaviateOptions.host == "localhost")
    assert(weaviateOptions.className == "pinball")
    assert(weaviateOptions.tenant == null)
    assert(weaviateOptions.batchSize == 19)
    assert(weaviateOptions.retries == 5)
    assert(weaviateOptions.retriesBackoff == 5)
    assert(weaviateOptions.timeout == 60)
  }

  test("Test OIDC fields are set correctly (username, password)") {
    val options: CaseInsensitiveStringMap =
      new CaseInsensitiveStringMap(Map("scheme" -> "http", "host" -> "localhost",
        "className" -> "pinball", "batchSize" -> "19", "retries" -> "5", "retriesBackoff" -> "5",
        "oidc:username" -> "user", "oidc:password" -> "pass").asJava)
    val weaviateOptions: WeaviateOptions = new WeaviateOptions(options)

    assert(weaviateOptions.scheme == "http")
    assert(weaviateOptions.host == "localhost")
    assert(weaviateOptions.className == "pinball")
    assert(weaviateOptions.tenant == null)
    assert(weaviateOptions.batchSize == 19)
    assert(weaviateOptions.retries == 5)
    assert(weaviateOptions.retriesBackoff == 5)
    assert(weaviateOptions.timeout == 60)
    assert(weaviateOptions.oidcUsername == "user")
    assert(weaviateOptions.oidcPassword == "pass")
    assert(weaviateOptions.oidcClientSecret == "")
    assert(weaviateOptions.oidcAccessToken == "")
    assert(weaviateOptions.oidcAccessTokenLifetime == 0)
    assert(weaviateOptions.oidcRefreshToken == "")
  }

  test("Test OIDC fields are set correctly (clientSecret)") {
    val options: CaseInsensitiveStringMap =
      new CaseInsensitiveStringMap(Map("scheme" -> "http", "host" -> "localhost",
        "className" -> "pinball", "batchSize" -> "19", "retries" -> "5", "retriesBackoff" -> "5",
        "oidc:clientSecret" -> "secret").asJava)
    val weaviateOptions: WeaviateOptions = new WeaviateOptions(options)

    assert(weaviateOptions.scheme == "http")
    assert(weaviateOptions.host == "localhost")
    assert(weaviateOptions.className == "pinball")
    assert(weaviateOptions.tenant == null)
    assert(weaviateOptions.batchSize == 19)
    assert(weaviateOptions.retries == 5)
    assert(weaviateOptions.retriesBackoff == 5)
    assert(weaviateOptions.timeout == 60)
    assert(weaviateOptions.oidcUsername == "")
    assert(weaviateOptions.oidcPassword == "")
    assert(weaviateOptions.oidcClientSecret == "secret")
    assert(weaviateOptions.oidcAccessToken == "")
    assert(weaviateOptions.oidcAccessTokenLifetime == 0)
    assert(weaviateOptions.oidcRefreshToken == "")
  }

  test("Test OIDC fields are set correctly (accessToken)") {
    val options: CaseInsensitiveStringMap =
      new CaseInsensitiveStringMap(Map("scheme" -> "http", "host" -> "localhost",
        "className" -> "pinball", "batchSize" -> "19", "retries" -> "5", "retriesBackoff" -> "5",
        "oidc:accessToken" -> "accessToken").asJava)
    val weaviateOptions: WeaviateOptions = new WeaviateOptions(options)

    assert(weaviateOptions.scheme == "http")
    assert(weaviateOptions.host == "localhost")
    assert(weaviateOptions.className == "pinball")
    assert(weaviateOptions.tenant == null)
    assert(weaviateOptions.batchSize == 19)
    assert(weaviateOptions.retries == 5)
    assert(weaviateOptions.retriesBackoff == 5)
    assert(weaviateOptions.timeout == 60)
    assert(weaviateOptions.oidcUsername == "")
    assert(weaviateOptions.oidcPassword == "")
    assert(weaviateOptions.oidcClientSecret == "")
    assert(weaviateOptions.oidcAccessToken == "accessToken")
    assert(weaviateOptions.oidcAccessTokenLifetime == 0)
    assert(weaviateOptions.oidcRefreshToken == "")
  }

  test("Test OIDC fields are set correctly (accessToken, accessTokenLifetime, refreshToken)") {
    val options: CaseInsensitiveStringMap =
      new CaseInsensitiveStringMap(Map("scheme" -> "http", "host" -> "localhost",
        "className" -> "pinball", "batchSize" -> "19", "retries" -> "5", "retriesBackoff" -> "5",
        "oidc:accessToken" -> "accessToken", "oidc:accessTokenLifetime" -> "100", "oidc:refreshToken" -> "refreshToken").asJava)
    val weaviateOptions: WeaviateOptions = new WeaviateOptions(options)

    assert(weaviateOptions.scheme == "http")
    assert(weaviateOptions.host == "localhost")
    assert(weaviateOptions.className == "pinball")
    assert(weaviateOptions.tenant == null)
    assert(weaviateOptions.batchSize == 19)
    assert(weaviateOptions.retries == 5)
    assert(weaviateOptions.retriesBackoff == 5)
    assert(weaviateOptions.timeout == 60)
    assert(weaviateOptions.oidcUsername == "")
    assert(weaviateOptions.oidcPassword == "")
    assert(weaviateOptions.oidcClientSecret == "")
    assert(weaviateOptions.oidcAccessToken == "accessToken")
    assert(weaviateOptions.oidcAccessTokenLifetime == 100)
    assert(weaviateOptions.oidcRefreshToken == "refreshToken")
  }

  test("Test API Key is set correctly") {
    val options: CaseInsensitiveStringMap =
      new CaseInsensitiveStringMap(Map("scheme" -> "http", "host" -> "localhost",
        "className" -> "pinball", "batchSize" -> "19", "retries" -> "5", "retriesBackoff" -> "5",
        "apiKey" -> "apiKey").asJava)
    val weaviateOptions: WeaviateOptions = new WeaviateOptions(options)

    assert(weaviateOptions.scheme == "http")
    assert(weaviateOptions.host == "localhost")
    assert(weaviateOptions.className == "pinball")
    assert(weaviateOptions.tenant == null)
    assert(weaviateOptions.batchSize == 19)
    assert(weaviateOptions.retries == 5)
    assert(weaviateOptions.retriesBackoff == 5)
    assert(weaviateOptions.timeout == 60)
    assert(weaviateOptions.apiKey == "apiKey")
  }

  test("Test that headers are added correctly") {
    val options: CaseInsensitiveStringMap =
      new CaseInsensitiveStringMap(Map("scheme" -> "http", "host" -> "localhost",
        "className" -> "pinball", "batchSize" -> "19", "retries" -> "5", "retriesBackoff" -> "5",
        "oidc:accessToken" -> "accessToken", "oidc:accessTokenLifetime" -> "100", "oidc:refreshToken" -> "refreshToken",
        "header:X-OpenAI-Api-Key" -> "OPENAI_KEY", "header:X-Cohere-Api-Key" -> "COHERE_KEY").asJava)
    val weaviateOptions: WeaviateOptions = new WeaviateOptions(options)

    assert(weaviateOptions.scheme == "http")
    assert(weaviateOptions.host == "localhost")
    assert(weaviateOptions.className == "pinball")
    assert(weaviateOptions.tenant == null)
    assert(weaviateOptions.batchSize == 19)
    assert(weaviateOptions.retries == 5)
    assert(weaviateOptions.retriesBackoff == 5)
    assert(weaviateOptions.timeout == 60)
    assert(weaviateOptions.oidcUsername == "")
    assert(weaviateOptions.oidcPassword == "")
    assert(weaviateOptions.oidcClientSecret == "")
    assert(weaviateOptions.oidcAccessToken == "accessToken")
    assert(weaviateOptions.oidcAccessTokenLifetime == 100)
    assert(weaviateOptions.oidcRefreshToken == "refreshToken")
    assert(weaviateOptions.headers.size == 3)
    assert(weaviateOptions.headers.asJava.get("x-openai-api-key") == "OPENAI_KEY")
    assert(weaviateOptions.headers.asJava.get("x-cohere-api-key") == "COHERE_KEY")
  }

  test("Test enable gRPC is set correctly") {
    val options: CaseInsensitiveStringMap =
      new CaseInsensitiveStringMap(Map("scheme" -> "http", "host" -> "localhost",
        "className" -> "pinball", "batchSize" -> "19", "retries" -> "5", "retriesBackoff" -> "5",
        "apiKey" -> "apiKey", "grpc:secured" -> "true", "grpc:host" -> "localhost:50051").asJava)
    val weaviateOptions: WeaviateOptions = new WeaviateOptions(options)

    assert(weaviateOptions.scheme == "http")
    assert(weaviateOptions.host == "localhost")
    assert(weaviateOptions.className == "pinball")
    assert(weaviateOptions.batchSize == 19)
    assert(weaviateOptions.retries == 5)
    assert(weaviateOptions.retriesBackoff == 5)
    assert(weaviateOptions.timeout == 60)
    assert(weaviateOptions.apiKey == "apiKey")
    assert(weaviateOptions.grpcSecured)
    assert(weaviateOptions.grpcHost == "localhost")
    assert(weaviateOptions.grpcPort == 50051)

    val options2: CaseInsensitiveStringMap =
      new CaseInsensitiveStringMap(Map("scheme" -> "http", "host" -> "localhost",
        "className" -> "pinball", "batchSize" -> "19", "retries" -> "5", "retriesBackoff" -> "5",
        "apiKey" -> "apiKey", "grpc:secured" -> "False").asJava)
    val weaviateOptions2: WeaviateOptions = new WeaviateOptions(options2)

    assert(weaviateOptions2.scheme == "http")
    assert(weaviateOptions2.host == "localhost")
    assert(weaviateOptions2.className == "pinball")
    assert(weaviateOptions2.batchSize == 19)
    assert(weaviateOptions2.retries == 5)
    assert(weaviateOptions2.retriesBackoff == 5)
    assert(weaviateOptions2.timeout == 60)
    assert(weaviateOptions2.apiKey == "apiKey")
    assert(!weaviateOptions2.grpcSecured)
    assert(weaviateOptions2.grpcHost == weaviateOptions2.host)

    val options3: CaseInsensitiveStringMap =
      new CaseInsensitiveStringMap(Map("scheme" -> "http", "host" -> "localhost",
        "className" -> "pinball", "batchSize" -> "19", "retries" -> "5", "retriesBackoff" -> "5",
        "apiKey" -> "apiKey").asJava)
    val weaviateOptions3: WeaviateOptions = new WeaviateOptions(options3)

    assert(weaviateOptions3.scheme == "http")
    assert(weaviateOptions3.host == "localhost")
    assert(weaviateOptions3.className == "pinball")
    assert(weaviateOptions3.batchSize == 19)
    assert(weaviateOptions3.retries == 5)
    assert(weaviateOptions3.retriesBackoff == 5)
    assert(weaviateOptions3.timeout == 60)
    assert(weaviateOptions3.apiKey == "apiKey")
    assert(!weaviateOptions3.grpcSecured)
    assert(weaviateOptions3.grpcHost == weaviateOptions3.host)
  }

  test("Test valid consistency level") {
    val options: CaseInsensitiveStringMap =
      new CaseInsensitiveStringMap(Map("scheme" -> "http", "host" -> "localhost", "port" -> "8080", "className" -> "pinball", "consistencyLevel" -> "ALL").asJava)

    val weaviateOptions: WeaviateOptions = new WeaviateOptions(options)
    assert(weaviateOptions.consistencyLevel == ConsistencyLevel.ALL)
  }

  test("Test invalid consistency level") {
    val options: CaseInsensitiveStringMap =
      new CaseInsensitiveStringMap(Map("scheme" -> "http", "host" -> "localhost", "port" -> "8080", "className" -> "pinball", "consistencyLevel" -> "EVENTUAL").asJava)

    assertThrows[WeaviateOptionsError] {
      new WeaviateOptions(options)
    }
  }

  test("Test that vectors are added correctly") {
    val options: CaseInsensitiveStringMap =
      new CaseInsensitiveStringMap(Map("scheme" -> "http", "host" -> "localhost",
        "className" -> "pinball", "batchSize" -> "19", "retries" -> "5", "retriesBackoff" -> "5",
        "oidc:accessToken" -> "accessToken", "oidc:accessTokenLifetime" -> "100", "oidc:refreshToken" -> "refreshToken",
        "vectors:vec1" -> "emb1", "vectors:vec2" -> "emb2",
        "multiVectors:mv" -> "multivector1", "multiVectors:colbert" -> "multivector2").asJava)
    val weaviateOptions: WeaviateOptions = new WeaviateOptions(options)

    assert(weaviateOptions.scheme == "http")
    assert(weaviateOptions.host == "localhost")
    assert(weaviateOptions.className == "pinball")
    assert(weaviateOptions.tenant == null)
    assert(weaviateOptions.batchSize == 19)
    assert(weaviateOptions.retries == 5)
    assert(weaviateOptions.retriesBackoff == 5)
    assert(weaviateOptions.timeout == 60)
    assert(weaviateOptions.oidcUsername == "")
    assert(weaviateOptions.oidcPassword == "")
    assert(weaviateOptions.oidcClientSecret == "")
    assert(weaviateOptions.oidcAccessToken == "accessToken")
    assert(weaviateOptions.oidcAccessTokenLifetime == 100)
    assert(weaviateOptions.oidcRefreshToken == "refreshToken")
    assert(weaviateOptions.vectors.size == 2)
    assert(weaviateOptions.vectors.asJava.get("emb1") == "vec1")
    assert(weaviateOptions.vectors.asJava.get("emb2") == "vec2")
    assert(weaviateOptions.multiVectors.size == 2)
    assert(weaviateOptions.multiVectors.asJava.get("multivector1") == "mv")
    assert(weaviateOptions.multiVectors.asJava.get("multivector2") == "colbert")
  }

  test("Test integration header is set by default") {
    val options: CaseInsensitiveStringMap =
      new CaseInsensitiveStringMap(Map("scheme" -> "http", "host" -> "localhost", "className" -> "pinball").asJava)
    val weaviateOptions: WeaviateOptions = new WeaviateOptions(options)

    assert(weaviateOptions.headers.size == 1)
    assert(weaviateOptions.headers("X-Weaviate-Client-Integration") == s"spark-connector/${BuildInfo.version}")
  }

  test("Test integration header can be overridden") {
    val options: CaseInsensitiveStringMap =
      new CaseInsensitiveStringMap(Map("scheme" -> "http", "host" -> "localhost", "className" -> "pinball",
        "header:X-Weaviate-Client-Integration" -> "my-pipeline/1.0").asJava)
    val weaviateOptions: WeaviateOptions = new WeaviateOptions(options)

    assert(weaviateOptions.headers.size == 1)
    assert(weaviateOptions.headers("x-weaviate-client-integration") == "my-pipeline/1.0")
  }

  test("Test host and grpc:host accept host:port") {
    val options: CaseInsensitiveStringMap =
      new CaseInsensitiveStringMap(Map("scheme" -> "http", "host" -> "localhost:8081", "className" -> "pinball").asJava)
    val weaviateOptions: WeaviateOptions = new WeaviateOptions(options)

    assert(weaviateOptions.host == "localhost")
    assert(weaviateOptions.port == 8081)
    assert(weaviateOptions.grpcHost == "localhost")
    assert(weaviateOptions.grpcPort == 50051)

    val options2: CaseInsensitiveStringMap =
      new CaseInsensitiveStringMap(Map("scheme" -> "http", "host" -> "localhost:8081", "port" -> "8082",
        "grpc:host" -> "grpc.local:50052", "className" -> "pinball").asJava)
    val weaviateOptions2: WeaviateOptions = new WeaviateOptions(options2)

    assert(weaviateOptions2.host == "localhost")
    assert(weaviateOptions2.port == 8082)
    assert(weaviateOptions2.grpcHost == "grpc.local")
    assert(weaviateOptions2.grpcPort == 50052)
  }

  test("Test ports default by scheme") {
    val http: WeaviateOptions = new WeaviateOptions(
      new CaseInsensitiveStringMap(Map("scheme" -> "http", "host" -> "localhost", "className" -> "pinball").asJava))
    assert(http.port == 80)
    assert(http.grpcPort == 50051)

    val https: WeaviateOptions = new WeaviateOptions(
      new CaseInsensitiveStringMap(Map("scheme" -> "https", "host" -> "weaviate.example.com", "className" -> "pinball").asJava))
    assert(https.host == "weaviate.example.com")
    assert(https.port == 443)
    assert(https.grpcHost == "weaviate.example.com")
    assert(https.grpcPort == 443)
  }

  test("Test grpc:host defaults to the grpc- hostname on Weaviate Cloud") {
    val cloud: WeaviateOptions = new WeaviateOptions(
      new CaseInsensitiveStringMap(Map("scheme" -> "https", "host" -> "abc123.c0.europe-west3.gcp.weaviate.cloud", "className" -> "pinball").asJava))
    assert(cloud.host == "abc123.c0.europe-west3.gcp.weaviate.cloud")
    assert(cloud.grpcHost == "grpc-abc123.c0.europe-west3.gcp.weaviate.cloud")
    assert(cloud.grpcPort == 443)

    val explicit: WeaviateOptions = new WeaviateOptions(
      new CaseInsensitiveStringMap(Map("scheme" -> "https", "host" -> "abc123.weaviate.cloud",
        "grpc:host" -> "grpc-abc123.weaviate.cloud", "className" -> "pinball").asJava))
    assert(explicit.grpcHost == "grpc-abc123.weaviate.cloud")

    val selfHosted: WeaviateOptions = new WeaviateOptions(
      new CaseInsensitiveStringMap(Map("scheme" -> "https", "host" -> "weaviate.example.com", "className" -> "pinball").asJava))
    assert(selfHosted.grpcHost == "weaviate.example.com")
  }

  test("Test oidc:scopes is parsed") {
    def scopes(value: Option[String]): List[String] = {
      val base = Map("scheme" -> "http", "host" -> "localhost", "className" -> "pinball")
      new WeaviateOptions(new CaseInsensitiveStringMap((base ++ value.map("oidc:scopes" -> _)).asJava)).oidcScopes
    }

    assert(scopes(None) == List.empty)
    assert(scopes(Some("offline_access")) == List("offline_access"))
    assert(scopes(Some(" openid , offline_access,,")) == List("openid", "offline_access"))
  }

  test("Test proxy options are set correctly") {
    val defaults: WeaviateOptions = new WeaviateOptions(
      new CaseInsensitiveStringMap(Map("scheme" -> "http", "host" -> "localhost", "className" -> "pinball").asJava))
    assert(defaults.proxyHost == "")
    assert(defaults.proxyPort == 8080)
    assert(defaults.proxyScheme == "http")
    assert(defaults.proxyUsername == null)

    val options: WeaviateOptions = new WeaviateOptions(
      new CaseInsensitiveStringMap(Map("scheme" -> "http", "host" -> "localhost", "className" -> "pinball",
        "proxy:host" -> "proxy.local", "proxy:port" -> "3128", "proxy:scheme" -> "https",
        "proxy:username" -> "user", "proxy:password" -> "pass").asJava))
    assert(options.proxyHost == "proxy.local")
    assert(options.proxyPort == 3128)
    assert(options.proxyScheme == "https")
    assert(options.proxyUsername == "user")
    assert(options.proxyPassword == "pass")
  }

  test("Test trust store is loaded") {
    val file = java.io.File.createTempFile("truststore", ".p12")
    file.deleteOnExit()
    val keyStore = java.security.KeyStore.getInstance("PKCS12")
    keyStore.load(null, null)
    val out = new java.io.FileOutputStream(file)
    try keyStore.store(out, "secret".toCharArray) finally out.close()

    val options: WeaviateOptions = new WeaviateOptions(
      new CaseInsensitiveStringMap(Map("scheme" -> "https", "host" -> "weaviate.example.com", "className" -> "pinball",
        "trustStore" -> file.getAbsolutePath, "trustStorePassword" -> "secret", "trustStoreType" -> "PKCS12").asJava))
    assert(options.trustStoreType == "PKCS12")
    assert(options.loadTrustManagerFactory().getTrustManagers.nonEmpty)
  }
}
