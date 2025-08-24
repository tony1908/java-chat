package com.example;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

public class KafkaConsumerService {
    private final KafkaConsumer<String, String> consumer;
    private final ObjectMapper objectMapper;
    private final AtomicBoolean running = new AtomicBoolean(false);
    private static final String TOPIC_NAME = "chat-messages";
    private static final String GROUP_ID = "javachat-websocket-group";
    
    private Consumer<KafkaProducerService.ChatMessage> messageHandler;
    
    public KafkaConsumerService(String bootstrapServers) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, GROUP_ID);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");
        props.put(ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG, "1000");
        
        this.consumer = new KafkaConsumer<>(props);
        this.objectMapper = new ObjectMapper();
    }
    
    public void setMessageHandler(Consumer<KafkaProducerService.ChatMessage> handler) {
        this.messageHandler = handler;
    }
    
    public void start() {
        if (running.compareAndSet(false, true)) {
            consumer.subscribe(Collections.singletonList(TOPIC_NAME));
            
            Thread consumerThread = new Thread(this::consume);
            consumerThread.setDaemon(true);
            consumerThread.setName("kafka-consumer-thread");
            consumerThread.start();
            
            System.out.println("Kafka consumer started, subscribed to topic: " + TOPIC_NAME);
        }
    }
    
    private void consume() {
        try {
            while (running.get()) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(1000));
                
                for (ConsumerRecord<String, String> record : records) {
                    try {
                        System.out.println("Received message from Kafka: " + record.value());
                        
                        KafkaProducerService.ChatMessage chatMessage = objectMapper.readValue(
                            record.value(), 
                            KafkaProducerService.ChatMessage.class
                        );
                        
                        if (messageHandler != null) {
                            messageHandler.accept(chatMessage);
                        }
                        
                    } catch (Exception e) {
                        System.err.println("Error processing message: " + e.getMessage());
                    }
                }
            }
        } catch (Exception e) {
            System.err.println("Error in Kafka consumer: " + e.getMessage());
        } finally {
            consumer.close();
        }
    }
    
    public void stop() {
        running.set(false);
        if (consumer != null) {
            consumer.wakeup();
        }
    }
}