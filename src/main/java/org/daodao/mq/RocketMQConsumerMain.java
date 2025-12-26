package org.daodao.mq;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class RocketMQConsumerMain {
    
    private static final Logger logger = LoggerFactory.getLogger(RocketMQConsumerMain.class);
    
    public static void main(String[] args) {
        RocketMQConsumer mqConsumer = null;
        try {
            // Initialize consumer
            mqConsumer = new RocketMQConsumer();
            
            logger.info("Consumer is running... Waiting for messages. Press Ctrl+C to stop");
            
            // Keep consumer running indefinitely
            // Use a latch or similar mechanism to keep the main thread alive
            Thread.currentThread().join();
            
        } catch (InterruptedException e) {
            logger.info("Consumer interrupted, shutting down...");
            Thread.currentThread().interrupt(); // Restore interrupted status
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