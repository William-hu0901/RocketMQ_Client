# RocketMQ Client

A Java client application for connecting to RocketMQ 5.2.0 server.

## Prerequisites

- Java 21
- Maven 3.6+
- RocketMQ 5.2.0 server running at localhost:9876 (NameServer) and localhost:10911 (Broker)

## Configuration

The application uses `application.properties` for configuration:

```properties
# RocketMQ Configuration
rocketmq.namesrv.addr=localhost:9876
rocketmq.broker.addr=localhost:10911
rocketmq.topic=default-topic
rocketmq.consumer.group=default-consumer-group
rocketmq.producer.group=default-producer-group
```

## Dependencies

This project uses the following dependencies:
- RocketMQ Client 5.2.0
- SLF4J 2.0.9
- Logback 1.4.11
- Lombok 1.18.30

## Build

```bash
mvn clean package
```

## Usage

### Starting RocketMQ Server

Before running producer or consumer, make sure RocketMQ server is running:

1. Start NameServer: `nohup sh mqnamesrv &`
2. Start Broker: `nohup sh mqbroker -n localhost:9876 &`

### Running the Application

```bash
# Run producer
java -jar target/rocketmq-client-1.0.0.jar

# Or run producer directly
java -cp target/rocketmq-client-1.0.0.jar org.daodao.mq.RocketMQProducerMain

# Run consumer (in separate terminal)
java -cp target/rocketmq-client-1.0.0.jar org.daodao.mq.RocketMQConsumerMain
```

## Project Structure

```
src/
├── main/
│   ├── java/
│   │   └── org/daodao/
│   │       ├── Constants.java         # Configuration constants loaded from application.properties
│   │       ├── RocketMQProducer.java  # Message producer implementation
│   │       ├── RocketMQConsumer.java  # Message consumer implementation
│   │       ├── TopicManager.java      # Topic management utilities
│   │       ├── RocketMQProducerMain.java # Main producer application class
│   │       └── RocketMQConsumerMain.java # Main consumer application class
│   └── resources/
│       ├── application.properties     # Configuration file
│       └── logback.xml               # Logging configuration
└── test/
    └── java/
```

## Features

- Configurable via properties file (application.properties)
- Automatic topic handling
- Proper exception handling and logging
- Resource cleanup and graceful shutdown
- Support for both message production and consumption
- Java 21 compatible
- Comprehensive logging with logback