package com.example;

import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.ServerConnector;
import org.eclipse.jetty.servlet.ServletContextHandler;
import org.eclipse.jetty.websocket.server.config.JettyWebSocketServletContainerInitializer;

public class App {
    
    public static void main(String[] args) {
        String kafkaBootstrapServers = System.getenv("KAFKA_BOOTSTRAP_SERVERS");
        if (kafkaBootstrapServers == null) {
            kafkaBootstrapServers = "kafka:9092";
        }
        
        KafkaProducerService kafkaProducer = new KafkaProducerService(kafkaBootstrapServers);
        KafkaConsumerService kafkaConsumer = new KafkaConsumerService(kafkaBootstrapServers);
        
        kafkaConsumer.setMessageHandler(chatMessage -> {
            System.out.println("Processing message from Kafka: " + chatMessage.getMessage());
            WebSocketManager.broadcastToSession(chatMessage.getSessionId(), 
                "Echo from Kafka: " + chatMessage.getMessage());
        });
        
        kafkaConsumer.start();
        PingPongWebSocket.setKafkaProducer(kafkaProducer);
        
        Server server = new Server();
        ServerConnector connector = new ServerConnector(server);
        connector.setPort(8080);
        server.addConnector(connector);

        ServletContextHandler context = new ServletContextHandler(ServletContextHandler.SESSIONS);
        context.setContextPath("/");
        server.setHandler(context);

        JettyWebSocketServletContainerInitializer.configure(context, (servletContext, wsContainer) -> {
            wsContainer.setMaxTextMessageSize(65536);
            wsContainer.addMapping("/websocket/*", PingPongWebSocket.class);
        });

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("Shutting down...");
            kafkaConsumer.stop();
            kafkaProducer.close();
        }));

        try {
            server.start();
            System.out.println("WebSocket Server started on port 8080");
            System.out.println("Connect to: ws://localhost:8080/websocket/");
            System.out.println("Kafka Bootstrap Servers: " + kafkaBootstrapServers);
            System.out.println("Messages will be processed through Kafka!");
            server.join();
        } catch (Exception e) {
            System.err.println("Error starting server: " + e.getMessage());
            e.printStackTrace();
        } finally {
            kafkaConsumer.stop();
            kafkaProducer.close();
        }
    }
}
