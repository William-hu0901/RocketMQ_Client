package org.daodao.mq;

import org.yaml.snakeyaml.Yaml;

import java.io.IOException;
import java.io.InputStream;
import java.util.Map;

public class Constants {
    
    private static Map<String, Object> config;
    
    public static final String NAME_SERVER_ADDR;
    public static final String BROKER_ADDR;
    public static final String TOPIC;
    public static final String CONSUMER_GROUP;
    public static final String PRODUCER_GROUP;
    
    static {
        try (InputStream input = Constants.class.getClassLoader().getResourceAsStream("application.yml")) {
            if (input == null) {
                throw new RuntimeException("Unable to find application.yml file");
            }
            
            Yaml yaml = new Yaml();
            config = (Map<String, Object>) yaml.load(input);
            
            // Extract nested configuration values
            Map<String, Object> rocketmqConfig = (Map<String, Object>) config.get("rocketmq");
            
            NAME_SERVER_ADDR = (String) getValueFromPath(rocketmqConfig, "namesrv.addr");
            BROKER_ADDR = (String) getValueFromPath(rocketmqConfig, "broker.addr");
            TOPIC = (String) rocketmqConfig.get("topic");
            CONSUMER_GROUP = (String) getValueFromPath(rocketmqConfig, "consumer.group");
            PRODUCER_GROUP = (String) getValueFromPath(rocketmqConfig, "producer.group");
        } catch (IOException e) {
            throw new RuntimeException("Failed to load application.yml", e);
        }
    }
    
    // Helper method to get nested values from YAML
    private static Object getValueFromPath(Map<String, Object> map, String path) {
        String[] keys = path.split("\\.");
        Object current = map;
        
        for (String key : keys) {
            if (current instanceof Map) {
                current = ((Map<String, Object>) current).get(key);
            } else {
                return null;
            }
        }
        
        return current;
    }
}