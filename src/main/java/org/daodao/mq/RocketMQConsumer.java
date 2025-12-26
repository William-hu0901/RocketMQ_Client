package org.daodao.mq;

import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyContext;
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyStatus;
import org.apache.rocketmq.client.consumer.listener.MessageListenerConcurrently;
import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.common.consumer.ConsumeFromWhere;
import org.apache.rocketmq.common.message.MessageExt;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.UnsupportedEncodingException;
import java.util.List;

public class RocketMQConsumer {
    
    private static final Logger logger = LoggerFactory.getLogger(RocketMQConsumer.class);
    private DefaultMQPushConsumer consumer;
    
    public RocketMQConsumer() throws MQClientException {
        // Initialize consumer with consumer group
        consumer = new DefaultMQPushConsumer(Constants.CONSUMER_GROUP);
        
        // Set name server address
        consumer.setNamesrvAddr(Constants.NAME_SERVER_ADDR);
        
        // Set timeout configurations
        consumer.setConsumeTimeout(30); // 30 minutes timeout
        
        // Set client IP to localhost to avoid IP resolution issues
        consumer.setClientIP("127.0.0.1");
        
        // Set unit name to avoid IP resolution issues
        consumer.setUnitName("local");
        
        // Disable VIP channel to avoid IP resolution issues
        consumer.setVipChannelEnabled(false);
        
        // Set instance name to avoid conflicts
        consumer.setInstanceName("consumer" + System.currentTimeMillis());
        
        // Additional settings to handle Docker environment
        System.setProperty("rocketmq.client.preferLocalAddr", "true");
        System.setProperty("rocketmq.client.localIP", "127.0.0.1");
        
        // Subscribe to topic
        consumer.subscribe(Constants.TOPIC, "*");
        
        // Set consume from where
        consumer.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
        
        // Register message listener
        consumer.registerMessageListener(new MessageListenerConcurrently() {
            @Override
            public ConsumeConcurrentlyStatus consumeMessage(List<MessageExt> msgs, ConsumeConcurrentlyContext context) {
                for (MessageExt msg : msgs) {
                    try {
                        String messageBody = new String(msg.getBody(), "UTF-8");
                        logger.info("Received message: Topic: {}, MsgId: {}, Body: {}", 
                                   msg.getTopic(), msg.getMsgId(), messageBody);
                    } catch (UnsupportedEncodingException e) {
                        logger.error("Unsupported encoding error processing message", e);
                        return ConsumeConcurrentlyStatus.RECONSUME_LATER;
                    } catch (Exception e) {
                        logger.error("Error processing message", e);
                        return ConsumeConcurrentlyStatus.RECONSUME_LATER;
                    }
                }
                return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
            }
        });
        
        // Start the consumer
        consumer.start();
        
        logger.info("RocketMQ Consumer started successfully, listening to topic: {}", Constants.TOPIC);
    }
    
    public void shutdown() {
        if (consumer != null) {
            try {
                consumer.shutdown();
                logger.info("RocketMQ Consumer shutdown successfully");
            } catch (Exception e) {
                logger.error("Error occurred while shutting down consumer", e);
            }
        }
    }
    
    public static void main(String[] args) {
        RocketMQConsumer mqConsumer = null;
        try {
            // Initialize consumer
            mqConsumer = new RocketMQConsumer();
            
            logger.info("Consumer is running... Press any key to stop");
            
            // Keep consumer running
            System.in.read();
            
        } catch (Exception e) {
            logger.error("Error occurred in consumer", e);
        } finally {
            // Shutdown consumer to release resources
            if (mqConsumer != null) {
                mqConsumer.shutdown();
            }
        }
    }
}