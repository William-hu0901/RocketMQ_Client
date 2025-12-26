package org.daodao.mq;

import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.client.exception.MQClientException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
@Slf4j
public class RocketMQConsumerMain {


    public static void main(String[] args) {
        RocketMQConsumer consumer = null;
        try {
            // Initialize consumer
            consumer = new RocketMQConsumer();
            consumer.start();

            log.info("Consumer is running... Waiting for messages. Press Ctrl+C to stop");
            
            // Keep consumer running
            Thread.currentThread().join();
            
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt(); // Restore interrupted state
            log.error("Consumer was interrupted", e);
        } catch (Exception e) {
            log.error("Error occurred in consumer", e);
        } finally {
            // Shutdown consumer to release resources
            if (consumer != null) {
                consumer.shutdown();
            }
        }
    }
}