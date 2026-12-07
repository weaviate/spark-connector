package io.weaviate.spark

import WeaviateOptions._

import org.apache.spark.SparkFiles
import org.apache.spark.internal.Logging
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import io.weaviate.client6.v1.api.{WeaviateClient, Config, Authentication}
import io.weaviate.client6.v1.internal.Proxy
import io.weaviate.client6.v1.api.collections.query.ConsistencyLevel

import scala.jdk.CollectionConverters._
import io.weaviate.client6.v1.api.collections.CollectionConfig

import scala.util.Properties
import java.io.{File, FileInputStream}
import java.security.KeyStore
import javax.net.ssl.TrustManagerFactory

class WeaviateOptions(config: CaseInsensitiveStringMap) extends Serializable with Logging {
  private val DEFAULT_BATCH_SIZE = 100
  private val DEFAULT_RETRIES = 2
  private val DEFAULT_RETRIES_BACKOFF = 2
  private val DEFAULT_TIMEOUT_SECONDS = 60
  private val DATABRICKS_RUNTIME_VERSION = "DATABRICKS_RUNTIME_VERSION"

  val batchSize: Int =
    config
      .getInt(WEAVIATE_BATCH_SIZE_CONF, DEFAULT_BATCH_SIZE)
  val className: String = config.get(WEAVIATE_CLASSNAME_CONF)
  val scheme: String = config.get(WEAVIATE_SCHEME_CONF)
  private val isHttps = "https".equalsIgnoreCase(scheme)
  // host and grpc:host also accept the host:port form used before 1.5.0
  private val (parsedHost, hostPort) = splitHostPort(config.get(WEAVIATE_HOST_CONF))
  val host: String = parsedHost
  val port: Int = config.getInt(WEAVIATE_HOST_PORT, hostPort.getOrElse(if (isHttps) 443 else 80))
  val grpcSecured: Boolean = config.getBoolean(WEAVIATE_GRPC_SECURED, false)
  if (config.containsKey(WEAVIATE_GRPC_SECURED) && grpcSecured != isHttps) {
    logWarning(s"Option $WEAVIATE_GRPC_SECURED is ignored: TLS for both REST and gRPC follows " +
      s"$WEAVIATE_SCHEME_CONF, which is '$scheme'.")
  }
  private val (parsedGrpcHost, grpcHostPort) = splitHostPort(config.getOrDefault(WEAVIATE_GRPC_HOST, defaultGrpcHost(host)))
  val grpcHost: String = parsedGrpcHost
  val grpcPort: Int = config.getInt(WEAVIATE_GRPC_PORT, grpcHostPort.getOrElse(if (isHttps) 443 else 50051))

  val tenant: String = config.getOrDefault(WEAVIATE_TENANT_CONF, null)
  val vector: String = config.get(WEAVIATE_VECTOR_COLUMN_CONF)
  val id: String = config.get(WEAVIATE_ID_COLUMN_CONF)
  val retries: Int = config.getInt(WEAVIATE_RETRIES_CONF, DEFAULT_RETRIES)
  val retriesBackoff: Int = config.getInt(WEAVIATE_RETRIES_BACKOFF_CONF, DEFAULT_RETRIES_BACKOFF)
  val timeout: Int = config.getInt(WEAVIATE_TIMEOUT, DEFAULT_TIMEOUT_SECONDS)
  val oidcUsername: String = config.getOrDefault(WEAVIATE_OIDC_USERNAME, "")
  val oidcPassword: String = config.getOrDefault(WEAVIATE_OIDC_PASSWORD, "")
  val oidcClientSecret: String = config.getOrDefault(WEAVIATE_OIDC_CLIENT_SECRET, "")
  val oidcAccessToken: String = config.getOrDefault(WEAVIATE_OIDC_ACCESS_TOKEN, "")
  val oidcAccessTokenLifetime: Long = config.getLong(WEAVIATE_OIDC_ACCESS_TOKEN_LIFETIME, 0)
  val oidcScopes: List[String] =
    config.getOrDefault(WEAVIATE_OIDC_SCOPES, "").split(",").map(_.trim).filter(_.nonEmpty).toList
  val oidcRefreshToken: String = config.getOrDefault(WEAVIATE_OIDC_REFRESH_TOKEN, "")
  val apiKey: String = config.getOrDefault(WEAVIATE_API_KEY, "")
  val proxyHost: String = config.getOrDefault(WEAVIATE_PROXY_HOST, "")
  val proxyPort: Int = config.getInt(WEAVIATE_PROXY_PORT, 8080)
  val proxyScheme: String = config.getOrDefault(WEAVIATE_PROXY_SCHEME, "http")
  val proxyUsername: String = config.getOrDefault(WEAVIATE_PROXY_USERNAME, null)
  val proxyPassword: String = config.getOrDefault(WEAVIATE_PROXY_PASSWORD, null)
  val trustStore: String = config.getOrDefault(WEAVIATE_TRUST_STORE, "")
  val trustStorePassword: String = config.getOrDefault(WEAVIATE_TRUST_STORE_PASSWORD, "")
  val trustStoreType: String = config.getOrDefault(WEAVIATE_TRUST_STORE_TYPE, KeyStore.getDefaultType)
  val consistencyLevel: ConsistencyLevel = {
    val value = config.getOrDefault(WEAVIATE_CONSISTENCY_LEVEL, "")
    try {
      if (value != "") ConsistencyLevel.valueOf(value) else null
    } catch {
      case e: Exception =>
        throw WeaviateOptionsError(s"Invalid consistency level: ${value}")
    }
  }

  var headers: Map[String, String] = Map()
  config.forEach((option, value) => {
    if (option.startsWith(WEAVIATE_HEADER_PREFIX)) {
      headers += (option.replace(WEAVIATE_HEADER_PREFIX, "") -> value)
    }
  })
  Properties.envOrNone(DATABRICKS_RUNTIME_VERSION) match {
    case Some(value) if value.nonEmpty => headers += ("X-Databricks-User-Agent" -> "weaviate+spark_connector")
    case _ =>
  }
  if (!headers.keys.exists(_.equalsIgnoreCase(INTEGRATION_HEADER))) {
    headers += (INTEGRATION_HEADER -> s"$INTEGRATION_NAME/${BuildInfo.version}")
  }

  var vectors: Map[String, String] = Map()
  config.forEach((option, value) => {
    if (option.startsWith(WEAVIATE_VECTORS_COLUMN_PREFIX)) {
      vectors += (value -> option.replace(WEAVIATE_VECTORS_COLUMN_PREFIX, ""))
    }
  })

  var multiVectors: Map[String, String] = Map()
  config.forEach((option, value) => {
    if (option.startsWith(WEAVIATE_MULTIVECTORS_COLUMN_PREFIX)) {
      multiVectors += (value -> option.replace(WEAVIATE_MULTIVECTORS_COLUMN_PREFIX, ""))
    }
  })

  @transient private var client: WeaviateClient = _

  private def createClient(): WeaviateClient = {
    val config = new Config.Custom()
      .scheme(scheme).httpHost(host).httpPort(port)
      .grpcHost(grpcHost).grpcPort(grpcPort)
      .timeout(timeout)
      .setHeaders(headers.asJava)
    if (proxyHost.trim().nonEmpty) {
      config.proxy(new Proxy(proxyScheme, proxyHost, proxyPort, proxyUsername, proxyPassword))
    }
    if (trustStore.trim().nonEmpty) {
      config.trustManagerFactory(loadTrustManagerFactory())
    }
    if (oidcUsername.trim().nonEmpty && oidcPassword.trim().nonEmpty) {
      config.authentication(Authentication.resourceOwnerPassword(oidcUsername, oidcPassword, oidcScopes.asJava))
    } else if (oidcClientSecret.trim().nonEmpty) {
      config.authentication(Authentication.clientCredentials(oidcClientSecret, oidcScopes.asJava))
    } else if (oidcAccessToken.trim().nonEmpty) {
      config.authentication(Authentication.bearerToken(oidcAccessToken, oidcRefreshToken, oidcAccessTokenLifetime))
    } else if (apiKey.trim().nonEmpty) {
      config.authentication(Authentication.apiKey(apiKey))
    }
    new WeaviateClient(config.build())
  }

  // trustStore may be a path on every node, or the name of a file shipped with --files
  private[spark] def loadTrustManagerFactory(): TrustManagerFactory = {
    val file = if (new File(trustStore).exists()) new File(trustStore) else new File(SparkFiles.get(new File(trustStore).getName))
    val keyStore = KeyStore.getInstance(trustStoreType)
    val in = new FileInputStream(file)
    try keyStore.load(in, trustStorePassword.toCharArray) finally in.close()
    val tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm)
    tmf.init(keyStore)
    tmf
  }

  def getClient(): WeaviateClient = synchronized {
    if (client == null) client = createClient()
    client
  }

  def closeClient(): Unit = synchronized {
    if (client != null) {
      try client.close() catch {
        case e: Exception => logWarning("Error closing the Weaviate client", e)
      }
      client = null
    }
  }

  def getCollectionConfig(): CollectionConfig = {
    getClient().collections.getConfig(className).orElse(null)
  }
}

object WeaviateOptions {
  val INTEGRATION_HEADER: String = "X-Weaviate-Client-Integration"
  val INTEGRATION_NAME: String = "spark-connector"

  // Weaviate Cloud serves gRPC from the cluster hostname prefixed with "grpc-"
  private[spark] def defaultGrpcHost(host: String): String = {
    if (host == null) return null
    val lower = host.toLowerCase
    val isCloud = lower.endsWith(".weaviate.cloud") || lower.endsWith(".weaviate.network")
    if (isCloud && !lower.startsWith("grpc-")) s"grpc-$host" else host
  }

  private[spark] def splitHostPort(value: String): (String, Option[Int]) = {
    if (value == null) return (null, None)
    val idx = value.lastIndexOf(':')
    if (idx > 0 && idx < value.length - 1 && value.substring(idx + 1).forall(_.isDigit)) {
      (value.substring(0, idx), Some(value.substring(idx + 1).toInt))
    } else {
      (value, None)
    }
  }

  val WEAVIATE_BATCH_SIZE_CONF: String = "batchSize"
  val WEAVIATE_CLASSNAME_CONF: String  = "className"
  val WEAVIATE_SCHEME_CONF: String     = "scheme"
  val WEAVIATE_HOST_CONF: String       = "host"
  val WEAVIATE_HOST_PORT: String       = "port"
  val WEAVIATE_GRPC_SECURED: String = "grpc:secured"
  val WEAVIATE_GRPC_HOST: String = "grpc:host"
  val WEAVIATE_GRPC_PORT: String = "grpc:port"
  val WEAVIATE_TENANT_CONF: String  = "tenant"
  val WEAVIATE_VECTOR_COLUMN_CONF: String  = "vector"
  val WEAVIATE_VECTORS_COLUMN_PREFIX: String  = "vectors:"
  val WEAVIATE_MULTIVECTORS_COLUMN_PREFIX: String  = "multivectors:"
  val WEAVIATE_ID_COLUMN_CONF: String  = "id"
  val WEAVIATE_RETRIES_CONF: String = "retries"
  val WEAVIATE_RETRIES_BACKOFF_CONF: String = "retriesBackoff"
  val WEAVIATE_TIMEOUT: String = "timeout"
  val WEAVIATE_OIDC_USERNAME: String = "oidc:username"
  val WEAVIATE_OIDC_PASSWORD: String = "oidc:password"
  val WEAVIATE_OIDC_CLIENT_SECRET: String = "oidc:clientSecret"
  val WEAVIATE_OIDC_ACCESS_TOKEN: String = "oidc:accessToken"
  val WEAVIATE_OIDC_ACCESS_TOKEN_LIFETIME: String = "oidc:accessTokenLifetime"
  val WEAVIATE_OIDC_REFRESH_TOKEN: String = "oidc:refreshToken"
  val WEAVIATE_OIDC_SCOPES: String = "oidc:scopes"
  val WEAVIATE_API_KEY: String = "apiKey"
  val WEAVIATE_PROXY_HOST: String = "proxy:host"
  val WEAVIATE_PROXY_PORT: String = "proxy:port"
  val WEAVIATE_PROXY_SCHEME: String = "proxy:scheme"
  val WEAVIATE_PROXY_USERNAME: String = "proxy:username"
  val WEAVIATE_PROXY_PASSWORD: String = "proxy:password"
  val WEAVIATE_TRUST_STORE: String = "trustStore"
  val WEAVIATE_TRUST_STORE_PASSWORD: String = "trustStorePassword"
  val WEAVIATE_TRUST_STORE_TYPE: String = "trustStoreType"
  val WEAVIATE_HEADER_PREFIX: String = "header:"
  val WEAVIATE_CONSISTENCY_LEVEL: String = "consistencyLevel"
}
