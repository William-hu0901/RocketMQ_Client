package org.daodao.mq;

import org.apache.rocketmq.client.exception.MQBrokerException;
import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.common.message.Message;
import org.apache.rocketmq.remoting.exception.RemotingException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.UnsupportedEncodingException;
import java.util.concurrent.TimeUnit;

public class RocketMQProducer {
    
    private static final Logger logger = LoggerFactory.getLogger(RocketMQProducer.class);
    private DefaultMQProducer producer;
    
    public RocketMQProducer() throws MQClientException {
        // Initialize producer with producer group
        producer = new DefaultMQProducer(Constants.PRODUCER_GROUP);
        
        // Set name server address
        producer.setNamesrvAddr(Constants.NAME_SERVER_ADDR);
        
        // Set timeout configurations
        producer.setSendMsgTimeout(30000); // 30 seconds timeout
        producer.setRetryTimesWhenSendFailed(2);
        producer.setRetryTimesWhenSendAsyncFailed(2);
        
        // Set client IP to localhost to avoid IP resolution issues
        producer.setClientIP("127.0.0.1");
        
        // Set unit name to avoid IP resolution issues
        producer.setUnitName("local");
        
        // Disable VIP channel to avoid IP resolution issues
        producer.setVipChannelEnabled(false);
        
        // Set instance name to avoid conflicts
        producer.setInstanceName("producer" + System.currentTimeMillis());
        
        // Additional settings to handle Docker environment
        System.setProperty("rocketmq.client.preferLocalAddr", "true");
        System.setProperty("rocketmq.client.localIP", "127.0.0.1");
        
        // Start the producer
        producer.start();
        
        // Check if topic exists, create if not
        TopicManager.createTopicIfNotExists(Constants.TOPIC);
        
        logger.info("RocketMQ Producer started successfully");
    }
    
    public SendResult sendMessage(String topic, String tag, String messageBody) throws MQClientException, RemotingException, InterruptedException, MQBrokerException, UnsupportedEncodingException {
        // Create message
        Message message = new Message(topic, tag, messageBody.getBytes("UTF-8"));
        
        // Send message
        SendResult sendResult = producer.send(message);
        
        logger.info("Message sent successfully. Topic: {}, Tag: {}, MessageId: {}", topic, tag, sendResult.getMsgId());
        
        return sendResult;
    }
    
    public void shutdown() {
        if (producer != null) {
            try {
                producer.shutdown();
                logger.info("RocketMQ Producer shutdown successfully");
            } catch (Exception e) {
                logger.error("Error occurred while shutting down producer", e);
            }
        }
    }
    
    public static void main(String[] args) {
        RocketMQProducer mqProducer = null;
        try {
            // Initialize producer
            mqProducer = new RocketMQProducer();
            
            logger.info("Sending test messages...");
            
            // Send test messages
            for (int i = 0; i < 5; i++) {
                String message = "Test message " + i;
                mqProducer.sendMessage(Constants.TOPIC, "test-tag", message);
                TimeUnit.SECONDS.sleep(1);
            }
            
            logger.info("Test messages sent successfully");
            
        } catch (Exception e) {
            logger.error("Error occurred in producer", e);
        } finally {
            // Shutdown producer to release resources
            if (mqProducer != null) {
                mqProducer.shutdown();
            }
        }
    }
}