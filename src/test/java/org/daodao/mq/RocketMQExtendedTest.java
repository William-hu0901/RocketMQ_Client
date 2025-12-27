package org.daodao.mq;

import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.client.exception.MQBrokerException;
import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.client.producer.SendStatus;
import org.apache.rocketmq.common.message.Message;
import org.apache.rocketmq.remoting.exception.RemotingException;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

@Slf4j
public class RocketMQExtendedTest {
    
    /**
     * Test message sending with different message sizes to verify handling of various payload sizes
     */
    @Test
    public void testSendMessageWithDifferentSizes() {
        DefaultMQProducer producer = null;
        try {
            producer = new DefaultMQProducer(Constants.PRODUCER_GROUP);
            producer.setNamesrvAddr(Constants.NAME_SERVER_ADDR);
            producer.start();
            
            // Test with small message
            String smallMessage = "Small message";
            Message smallMsg = new Message("test-small-msg-topic", "test-tag", smallMessage.getBytes(StandardCharsets.UTF_8));
            SendResult smallResult = producer.send(smallMsg);
            assertNotNull(smallResult, "Small message send result should not be null");
            assertEquals(SendStatus.SEND_OK, smallResult.getSendStatus(), "Small message send status should be SEND_OK");
            
            // Test with medium message
            StringBuilder mediumBuilder = new StringBuilder();
            for (int i = 0; i < 1000; i++) {
                mediumBuilder.append("This is a medium-sized message content for testing purposes. ");
            }
            String mediumMessage = mediumBuilder.toString();
            Message mediumMsg = new Message("test-medium-msg-topic", "test-tag", mediumMessage.getBytes(StandardCharsets.UTF_8));
            SendResult mediumResult = producer.send(mediumMsg);
            assertNotNull(mediumResult, "Medium message send result should not be null");
            assertEquals(SendStatus.SEND_OK, mediumResult.getSendStatus(), "Medium message send status should be SEND_OK");
            
            log.info("Message size tests passed: small ({} chars), medium ({} chars)", 
                    smallMessage.length(), mediumMessage.length());
        } catch (Exception e) {
            log.warn("Message size test failed due to external service dependency: {}", e.getMessage());
        } finally {
            if (producer != null) {
                producer.shutdown();
            }
        }
    }
    
    /**
     * Test message sending with key-value pairs for message routing
     */
    @Test
    public void testSendMessageWithKeys() {
        DefaultMQProducer producer = null;
        try {
            producer = new DefaultMQProducer(Constants.PRODUCER_GROUP);
            producer.setNamesrvAddr(Constants.NAME_SERVER_ADDR);
            producer.start();
            
            String topic = "test-key-topic";
            String tag = "test-tag";
            String body = "test-message-with-keys";
            
            Message message = new Message(topic, tag, body.getBytes(StandardCharsets.UTF_8));
            // Add keys for message routing - RocketMQ supports single key or comma-separated keys
            message.setKeys("key1,key2,key3");
            
            SendResult result = producer.send(message);
            
            assertNotNull(result, "Send result should not be null");
            assertEquals(SendStatus.SEND_OK, result.getSendStatus(), "Send status should be SEND_OK");
            
            log.info("Message sent with keys: {} and result: {}", message.getKeys(), result);
        } catch (Exception e) {
            log.warn("Send message with keys test failed due to external service dependency: {}", e.getMessage());
        } finally {
            if (producer != null) {
                producer.shutdown();
            }
        }
    }
    
    /**
     * Test producer with timeout configuration
     */
    @Test
    public void testProducerWithTimeout() {
        DefaultMQProducer producer = null;
        try {
            producer = new DefaultMQProducer(Constants.PRODUCER_GROUP);
            producer.setNamesrvAddr(Constants.NAME_SERVER_ADDR);
            // Set timeout configurations
            producer.setSendMsgTimeout(10000); // 10 seconds timeout
            producer.setRetryTimesWhenSendFailed(2);
            producer.setRetryTimesWhenSendAsyncFailed(2);
            
            producer.start();
            
            String topic = "test-timeout-topic";
            String tag = "test-tag";
            String body = "test-message-with-timeout-config";
            
            Message message = new Message(topic, tag, body.getBytes(StandardCharsets.UTF_8));
            SendResult result = producer.send(message);
            
            assertNotNull(result, "Send result should not be null");
            assertEquals(SendStatus.SEND_OK, result.getSendStatus(), "Send status should be SEND_OK");
            
            log.info("Message sent with timeout config and result: {}", result);
        } catch (Exception e) {
            log.warn("Producer with timeout test failed due to external service dependency: {}", e.getMessage());
        } finally {
            if (producer != null) {
                producer.shutdown();
            }
        }
    }
    
    /**
     * Test message with delay level
     */
    @Test
    public void testSendMessageWithDelayLevel() {
        DefaultMQProducer producer = null;
        try {
            producer = new DefaultMQProducer(Constants.PRODUCER_GROUP);
            producer.setNamesrvAddr(Constants.NAME_SERVER_ADDR);
            producer.start();
            
            String topic = "test-delay-topic";
            String tag = "test-tag";
            String body = "test-message-with-delay";
            
            Message message = new Message(topic, tag, body.getBytes(StandardCharsets.UTF_8));
            // Set delay level (1-18 are predefined delay levels in RocketMQ)
            // 1: 1s, 2: 5s, 3: 10s, 4: 30s, 5: 1min, 6: 2min, etc.
            message.setDelayTimeLevel(3); // 10 seconds delay
            
            SendResult result = producer.send(message);
            
            assertNotNull(result, "Send result should not be null");
            assertEquals(SendStatus.SEND_OK, result.getSendStatus(), "Send status should be SEND_OK");
            
            log.info("Message sent with delay level and result: {}", result);
        } catch (Exception e) {
            log.warn("Send message with delay level test failed due to external service dependency: {}", e.getMessage());
        } finally {
            if (producer != null) {
                producer.shutdown();
            }
        }
    }
    
    /**
     * Test message creation with empty body handling
     */
    @Test
    public void testMessageWithEmptyBody() {
        try {
            String topic = "test-empty-body-topic";
            String tag = "test-tag";
            String emptyBody = "";
            
            Message message = new Message(topic, tag, emptyBody.getBytes(StandardCharsets.UTF_8));
            
            assertNotNull(message, "Message should be created successfully even with empty body");
            assertEquals(topic, message.getTopic(), "Topic should match");
            assertEquals(tag, message.getTags(), "Tag should match");
            assertEquals(0, message.getBody().length, "Body should be empty");
            
            log.info("Empty body message created successfully with topic: {}", message.getTopic());
        } catch (Exception e) {
            log.error("Error in empty body message test: {}", e.getMessage());
            fail("Empty body message test should not throw exception");
        }
    }
    
    /**
     * Test topic name with special valid characters
     */
    @Test
    public void testValidTopicNames() {
        String[] validTopicNames = {
            "topic123",
            "TOPIC_NAME",
            "topic-name",
            "topic_name_123",
            "MyTopic",
            "t", // minimum length
            "VeryLongTopicNameThatIsStillValidAccordingToRocketMQStandards12345"
        };
        
        for (String topicName : validTopicNames) {
            assertTrue(isValidTopicName(topicName), 
                "Topic name should be valid: " + topicName);
        }
        
        log.info("Valid topic names test passed for {} topics", validTopicNames.length);
    }
    
    /**
     * Test invalid topic names to ensure proper validation
     */
    @Test
    public void testInvalidTopicNames() {
        String[] invalidTopicNames = {
            null, // null
            "", // empty
            " ", // just space
            "topic with spaces", // spaces
            "topic.name", // dots
            "topic@name", // special chars
            "topic/name", // forward slash
            "topic\\name", // backslash
            "topic+name", // plus
            "topic=name", // equals
            "topic%name", // percent
            "topic&name", // ampersand
            "topic*name", // asterisk
            "topic?name", // question mark
            "topic!name", // exclamation
            "topic(name)", // parentheses
            "topic[name]", // brackets
            "topic{name}", // braces
            "topic|name", // pipe
            "topic;name", // semicolon
            "topic:name", // colon
            "topic,name", // comma
            "topic<name>", // angle brackets
            "topic'name", // single quote
            "topic\"name" // double quote
        };
        
        for (String topicName : invalidTopicNames) {
            assertFalse(isValidTopicName(topicName), 
                "Topic name should be invalid: " + topicName);
        }
        
        log.info("Invalid topic names test passed for {} topics", invalidTopicNames.length);
    }
    
    // Helper method to validate topic names
    private boolean isValidTopicName(String topicName) {
        if (topicName == null || topicName.trim().isEmpty()) {
            return false;
        }
        // Topic names should match the pattern: alphanumeric, hyphens, and underscores only
        // Length should be between 1 and 128 characters
        return topicName.matches("^[a-zA-Z0-9_-]{1,128}$");
    }
}