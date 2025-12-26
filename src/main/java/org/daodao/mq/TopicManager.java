package org.daodao.mq;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class TopicManager {
    
    private static final Logger logger = LoggerFactory.getLogger(TopicManager.class);
    
    public static void createTopicIfNotExists(String topicName) {
        // Note: In RocketMQ 5.x, topic creation is often handled automatically by the broker
        // For manual creation, you would typically use admin tools
        logger.info("Checking if topic exists: {}", topicName);
    }
}