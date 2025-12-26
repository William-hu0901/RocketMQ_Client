package org.daodao.mq;

import java.util.UUID;

public class TestUtils {
    
    /**
     * Generate a unique topic name for testing
     */
    public static String generateUniqueTopicName() {
        return "test-topic-" + UUID.randomUUID().toString().substring(0, 8);
    }
    
    /**
     * Generate a unique message body for testing
     */
    public static String generateUniqueMessageBody() {
        return "test-message-" + System.currentTimeMillis() + "-" + UUID.randomUUID().toString().substring(0, 8);
    }
}