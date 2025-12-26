package org.daodao.mq;

import lombok.extern.slf4j.Slf4j;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static org.junit.jupiter.api.Assertions.assertNotNull;

@Slf4j
public class RocketMQClientTest {
    
    
    @Test
    public void testConstantsLoading() {
        // Test that constants are properly loaded from application.properties
        assertNotNull(Constants.NAME_SERVER_ADDR, "Name server address should not be null");
        assertNotNull(Constants.BROKER_ADDR, "Broker address should not be null");
        assertNotNull(Constants.TOPIC, "Topic should not be null");
        assertNotNull(Constants.CONSUMER_GROUP, "Consumer group should not be null");
        assertNotNull(Constants.PRODUCER_GROUP, "Producer group should not be null");
        
        log.info("Constants loaded successfully:");
        log.info("Name Server: {}", Constants.NAME_SERVER_ADDR);
        log.info("Broker: {}", Constants.BROKER_ADDR);
        log.info("Topic: {}", Constants.TOPIC);
        log.info("Consumer Group: {}", Constants.CONSUMER_GROUP);
        log.info("Producer Group: {}", Constants.PRODUCER_GROUP);
    }
}