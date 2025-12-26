# RocketMQ Client

A Java client for Apache RocketMQ 5.2.0 that demonstrates core messaging functionality.

## Features

- Message publishing and consumption
- Topic management
- Delayed message support
- Tag-based message filtering
- YAML configuration support

## Project Structure

```
src/
├── main/
│   ├── java/org/daodao/mq/
│   │   ├── Constants.java          # Configuration constants
│   │   ├── RocketMQProducer.java   # Producer implementation
│   │   ├── RocketMQConsumer.java   # Consumer implementation
│   │   ├── RocketMQProducerMain.java # Producer main class
│   │   ├── RocketMQConsumerMain.java # Consumer main class
│   │   └── TopicManager.java       # Topic management utilities
│   └── resources/
│       ├── application.yml         # Configuration file
│       └── logback.xml             # Logging configuration
└── test/
    └── java/org/daodao/mq/
        ├── RocketMQTest.java       # Core functionality tests
        ├── RocketMQClientTest.java # Client configuration tests
        ├── TestUtils.java          # Test utilities
        └── TestSuite.java          # Test suite runner
```

## Configuration

The application uses `application.yml` for configuration:

```yaml
# RocketMQ Configuration
rocketmq:
  namesrv:
    addr: 192.168.71.14:9876
  broker:
    addr: 192.168.71.14:10911
  topic: test-topic-1
  consumer:
    group: default-consumer-group
  producer:
    group: default-producer-group
```

## Running the Application

### Prerequisites
- Java 21
- Apache RocketMQ 5.2.0 server running

### Build
```bash
mvn clean package
```

### Run Producer
```bash
java -cp target/rocketmq-client-1.0.0.jar org.daodao.mq.RocketMQProducerMain
```

### Run Consumer
```bash
java -cp target/rocketmq-client-1.0.0.jar org.daodao.mq.RocketMQConsumerMain
```

## Running Tests

Execute all tests:
```bash
mvn test
```

Run the test suite:
```bash
mvn -Dtest=TestSuite test
```

## Test Coverage

The project includes comprehensive tests for:

- **Configuration Loading**: Tests that constants are loaded correctly from YAML configuration
- **Producer Initialization**: Tests that producers can be initialized with proper configuration
- **Message Creation**: Tests that messages can be properly created with correct encoding
- **Utility Functions**: Tests for utility methods like unique topic and message generation

## Key Components

### Constants.java
Loads configuration from application.yml and provides access to RocketMQ connection parameters.

### RocketMQProducer.java
Implements message publishing functionality with proper error handling and logging.

### RocketMQConsumer.java
Implements message consumption functionality with concurrent message processing.

### Test Suite
The test suite includes:
- `RocketMQTest`: Core functionality tests
- `RocketMQClientTest`: Configuration validation tests
- `TestSuite`: Aggregates all tests

All tests are designed to be repeatable and have minimal dependencies on external services.