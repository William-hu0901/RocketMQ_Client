package org.daodao.mq;

import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.client.exception.MQBrokerException;
import org.apache.rocketmq.client.exception.MQClientException;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.common.message.Message;
import org.apache.rocketmq.remoting.exception.RemotingException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;

@Slf4j
public class RocketMQProducer {

    private DefaultMQProducer producer;

    public RocketMQProducer() throws MQClientException {
        // Initialize producer
        producer = new DefaultMQProducer(Constants.PRODUCER_GROUP);
        producer.setNamesrvAddr(Constants.NAME_SERVER_ADDR);
        
        // Start the producer
        producer.start();
        
        log.info("RocketMQ Producer started successfully");
    }

    public SendResult sendMessage(String topic, String tag, String messageBody) 
            throws MQClientException, RemotingException, MQBrokerException, InterruptedException {
        // Create message
        Message message = new Message(
                topic,      // Topic
                tag,        // Tag
                messageBody.getBytes(StandardCharsets.UTF_8) // Message body as bytes
        );

        // Send message
        SendResult sendResult = producer.send(message);
        
        log.info("Message sent successfully. Topic: {}, Tag: {}, MessageId: {}", 
                topic, tag, sendResult.getMsgId());
        
        return sendResult;
    }

    public void shutdown() {
        if (producer != null) {
            producer.shutdown();
            log.info("RocketMQ Producer shutdown successfully");
        }
    }
}