package org.daodao.mq;

import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static org.junit.jupiter.api.Assertions.assertNotNull;

public class RocketMQClientTest {
    
    private static final Logger logger = LoggerFactory.getLogger(RocketMQClientTest.class);
    
    @Test
    public void testConstantsLoading() {
        // Test that constants are properly loaded from application.properties
        assertNotNull(Constants.NAME_SERVER_ADDR, "Name server address should not be null");
        assertNotNull(Constants.BROKER_ADDR, "Broker address should not be null");
        assertNotNull(Constants.TOPIC, "Topic should not be null");
        assertNotNull(Constants.CONSUMER_GROUP, "Consumer group should not be null");
        assertNotNull(Constants.PRODUCER_GROUP, "Producer group should not be null");
        
        logger.info("Constants loaded successfully:");
        logger.info("Name Server: {}", Constants.NAME_SERVER_ADDR);
        logger.info("Broker: {}", Constants.BROKER_ADDR);
        logger.info("Topic: {}", Constants.TOPIC);
        logger.info("Consumer Group: {}", Constants.CONSUMER_GROUP);
        logger.info("Producer Group: {}", Constants.PRODUCER_GROUP);
    }
}