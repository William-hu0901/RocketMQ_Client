package org.daodao.mq;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class RocketMQProducerMain {
    
    private static final Logger logger = LoggerFactory.getLogger(RocketMQProducerMain.class);
    
    public static void main(String[] args) {
        logger.info("Starting RocketMQ Producer...");
        
        // Initialize producer and send messages
        startProducer();
    }
    
    private static void startProducer() {
        RocketMQProducer mqProducer = null;
        try {
            // Initialize producer
            mqProducer = new RocketMQProducer();
            
            logger.info("Sending test messages...");
            
            // Send test messages
            for (int i = 0; i < 5; i++) {
                String message = "Test message " + i;
                mqProducer.sendMessage(Constants.TOPIC, "test-tag", message);
                
                logger.info("Sent message: {}", message);
                
                // Sleep between messages
                Thread.sleep(1000);
            }
            
            logger.info("Test messages sent successfully");
            
        } catch (InterruptedException e) {
            logger.error("Producer interrupted", e);
            Thread.currentThread().interrupt(); // Restore interrupted status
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