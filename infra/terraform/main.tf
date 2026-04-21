terraform {
  required_version = ">= 1.6.0"

  required_providers {
    docker = {
      source  = "kreuzwerker/docker"
      version = "~> 3.0"
    }
  }
}

provider "docker" {}

resource "docker_network" "payment_net" {
  name = "payment-net-tf"
}

resource "docker_volume" "kafka_data" {
  name = "kafka_data_tf"
}

resource "docker_volume" "redis_data" {
  name = "redis_data_tf"
}

resource "docker_image" "kafka" {
  name         = "apache/kafka:3.7.2"
  keep_locally = false
}

resource "docker_image" "kafka_ui" {
  name         = "provectuslabs/kafka-ui:latest"
  keep_locally = false
}

resource "docker_image" "redis" {
  name         = "redis:7-alpine"
  keep_locally = false
}

resource "docker_image" "spark" {
  name = "payment-spark:latest"

  triggers = {
    dockerfile   = filemd5("${path.module}/../../spark/Dockerfile")
    requirements = filemd5("${path.module}/../../spark/requirements.txt")
  }

  build {
    context    = "${path.module}/../../spark"
    dockerfile = "Dockerfile"
  }
}

resource "docker_image" "graphql" {
  name = "payment-graphql:latest"

  triggers = {
    dockerfile   = filemd5("${path.module}/../../graphql/Dockerfile")
    index_js     = filemd5("${path.module}/../../graphql/index.js")
    index_html   = filemd5("${path.module}/../../graphql/public/index.html")
    package_json = filemd5("${path.module}/../../graphql/package.json")
    dockerignore = try(filemd5("${path.module}/../../graphql/.dockerignore"), "")
  }

  build {
    context    = "${path.module}/../../graphql"
    dockerfile = "Dockerfile"
  }
}

resource "docker_container" "kafka" {
  name     = "kafka-tf"
  hostname = "kafka-tf"
  image    = docker_image.kafka.image_id

  ports {
    internal = 9092
    external = 9092
  }

  env = [
    "KAFKA_NODE_ID=1",
    "CLUSTER_ID=4L6g3nShT-eMCtK--X86sw",
    "KAFKA_PROCESS_ROLES=broker,controller",
    "KAFKA_LISTENERS=CONTROLLER://:29093,PLAINTEXT_HOST://:9092,PLAINTEXT://:19092",
    "KAFKA_ADVERTISED_LISTENERS=PLAINTEXT_HOST://localhost:9092,PLAINTEXT://kafka-tf:19092",
    "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT",
    "KAFKA_CONTROLLER_QUORUM_VOTERS=1@kafka-tf:29093",
    "KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER",
    "KAFKA_INTER_BROKER_LISTENER_NAME=PLAINTEXT",
    "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1",
    "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1",
    "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1",
    "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0",
    "KAFKA_LOG_DIRS=/var/lib/kafka/data"
  ]

  volumes {
    volume_name    = docker_volume.kafka_data.name
    container_path = "/var/lib/kafka/data"
  }

  networks_advanced {
    name    = docker_network.payment_net.name
    aliases = ["kafka"]
  }
}

resource "docker_container" "kafka_ui" {
  name  = "kafka-ui-tf"
  image = docker_image.kafka_ui.image_id

  ports {
    internal = 8080
    external = 8081
  }

  env = [
    "KAFKA_CLUSTERS_0_NAME=local",
    "KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS=kafka-tf:19092"
  ]

  depends_on = [docker_container.kafka]

  networks_advanced {
    name = docker_network.payment_net.name
  }
}

resource "docker_container" "redis" {
  name  = "redis-tf"
  image = docker_image.redis.image_id
  command   = ["redis-server", "--appendonly", "yes"]

  ports {
    internal = 6379
    external = 6379
  }

  volumes {
    volume_name    = docker_volume.redis_data.name
    container_path = "/data"
  }

  networks_advanced {
    name    = docker_network.payment_net.name
    aliases = ["redis"]
  }
}

resource "docker_container" "spark_master" {
  name     = "spark-master-tf"
  image    = docker_image.spark.image_id
  hostname = "spark-master-tf"

  command = [
    "/opt/spark/bin/spark-class",
    "org.apache.spark.deploy.master.Master",
    "-h", "spark-master-tf",
    "-p", "7077",
    "--webui-port", "8080",
  ]

  env = [
    "HOME=/tmp",
    "SPARK_SUBMIT_OPTS=-Duser.home=/tmp",
  ]

  ports {
    internal = 7077
    external = 7077
  }

  ports {
    internal = 8080
    external = 8082
  }

  volumes {
    host_path      = abspath("${path.module}/../../spark")
    container_path = "/opt/spark-app"
  }

  networks_advanced {
    name = docker_network.payment_net.name
  }
}

resource "docker_container" "spark_worker" {
  name     = "spark-worker-tf"
  image    = docker_image.spark.image_id
  hostname = "spark-worker-tf"

  command = [
    "/opt/spark/bin/spark-class",
    "org.apache.spark.deploy.worker.Worker",
    "spark://spark-master-tf:7077",
    "--cores", "1",
    "--memory", "1G",
    "--webui-port", "8081",
  ]

  env = [
    "HOME=/tmp",
    "SPARK_SUBMIT_OPTS=-Duser.home=/tmp",
  ]

  ports {
    internal = 8081
    external = 8083
  }

  volumes {
    host_path      = abspath("${path.module}/../../spark")
    container_path = "/opt/spark-app"
  }

  depends_on = [docker_container.spark_master]

  networks_advanced {
    name = docker_network.payment_net.name
  }
}

resource "docker_container" "graphql" {
  name  = "graphql-api-tf"
  image = docker_image.graphql.image_id

  env = [
    "REDIS_HOST=redis-tf",
    "REDIS_PORT=6379",
    "PORT=4000"
  ]

  ports {
    internal = 4000
    external = 4001
  }

  depends_on = [docker_container.redis]

  networks_advanced {
    name = docker_network.payment_net.name
  }
}