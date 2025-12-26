package org.daodao.mq;

import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.client.consumer.DefaultMQPushConsumer;
import org.apache.rocketmq.client.consumer.listener.ConsumeConcurrentlyStatus;
import org.apache.rocketmq.client.consumer.listener.MessageListenerConcurrently;
import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.common.consumer.ConsumeFromWhere;
import org.apache.rocketmq.common.message.MessageExt;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@Slf4j
public class RocketMQConsumer {

    private DefaultMQPushConsumer consumer;

    public RocketMQConsumer() throws MQClientException {
        // Initialize consumer
        consumer = new DefaultMQPushConsumer(Constants.CONSUMER_GROUP);
        consumer.setNamesrvAddr(Constants.NAME_SERVER_ADDR);
        consumer.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);

        // Subscribe to topic
        consumer.subscribe(Constants.TOPIC, "*");

        // Register message listener
        consumer.registerMessageListener((MessageListenerConcurrently) (msgs, context) -> {
            for (MessageExt msg : msgs) {
                String body = new String(msg.getBody(), java.nio.charset.StandardCharsets.UTF_8);
                String topic = msg.getTopic();
                String tags = msg.getTags();
                String msgId = msg.getMsgId();
                
                log.info("Received message: Topic: {}, MsgId: {}, Body: {}", topic, msgId, body);
            }
            return ConsumeConcurrentlyStatus.CONSUME_SUCCESS;
        });
    }

    public void start() throws MQClientException {
        consumer.start();
        log.info("RocketMQ Consumer started successfully, listening to topic: {}", Constants.TOPIC);
    }

    public void shutdown() {
        if (consumer != null) {
            consumer.shutdown();
            log.info("RocketMQ Consumer shutdown successfully");
        }
    }
}