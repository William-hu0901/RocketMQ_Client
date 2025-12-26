package org.daodao.mq;

import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.remoting.exception.RemotingException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.TimeUnit;

@Slf4j
public class RocketMQProducerMain {

    public static void main(String[] args) {
        RocketMQProducer producer = null;
        try {
            // Initialize producer
            producer = new RocketMQProducer();
            
            log.info("Starting RocketMQ Producer...");
            
            // Check if topic exists, create if not
            TopicManager.createTopicIfNotExists(Constants.TOPIC);
            
            log.info("Sending test messages...");
            
            // Send test messages
            for (int i = 0; i < 5; i++) {
                String message = "Test message " + i;
                producer.sendMessage(Constants.TOPIC, "test-tag", message);
                log.info("Sent message: {}", message);
                TimeUnit.SECONDS.sleep(1);
            }
            
            log.info("Test messages sent successfully");
            
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt(); // Restore interrupted state
            log.error("Producer was interrupted", e);
        } catch (Exception e) {
            log.error("Error occurred in producer", e);
        } finally {
            // Shutdown producer to release resources
            if (producer != null) {
                producer.shutdown();
            }
        }
    }
}