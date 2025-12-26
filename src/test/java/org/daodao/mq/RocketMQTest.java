package org.daodao.mq;

import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertNotNull;
@Slf4j
public class RocketMQTest {
    

    /**
     * Test that producer can be initialized with valid configuration
     */
    @Test
    public void testProducerInitialization() throws MQClientException {
        DefaultMQProducer producer = new DefaultMQProducer(Constants.PRODUCER_GROUP);
        producer.setNamesrvAddr(Constants.NAME_SERVER_ADDR);
        
        // Just test that producer can be created without error
        assertNotNull(producer, "Producer should be created successfully");
        log.info("Producer initialized successfully with group: {}", producer.getProducerGroup());
        
        // Shutdown producer to clean up resources
        producer.shutdown();
    }
    
    /**
     * Test that constants are loaded correctly from configuration
     */
    @Test
    public void testConstantsLoading() {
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
    
    /**
     * Test that message creation works properly
     */
    @Test
    public void testMessageCreation() {
        String topic = "test-topic";
        String tag = "test-tag";
        String body = "test-message-body";
        
        org.apache.rocketmq.common.message.Message message = 
            new org.apache.rocketmq.common.message.Message(topic, tag, body.getBytes(StandardCharsets.UTF_8));
        
        assertNotNull(message, "Message should be created successfully");
        log.info("Message created successfully with topic: {}", message.getTopic());
    }
    
    /**
     * Test utility methods
     */
    @Test
    public void testUtilityMethods() {
        String uniqueTopic = TestUtils.generateUniqueTopicName();
        String uniqueMessage = TestUtils.generateUniqueMessageBody();
        
        assertNotNull(uniqueTopic, "Unique topic name should not be null");
        assertNotNull(uniqueMessage, "Unique message body should not be null");
        
        log.info("Generated unique topic: {}", uniqueTopic);
        log.info("Generated unique message: {}", uniqueMessage);
    }
}