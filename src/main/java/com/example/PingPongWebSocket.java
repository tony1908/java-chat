package com.example;

import org.eclipse.jetty.websocket.api.Session;
import org.eclipse.jetty.websocket.api.WebSocketAdapter;
import org.eclipse.jetty.websocket.api.annotations.*;

@WebSocket
public class PingPongWebSocket extends WebSocketAdapter {
    private static KafkaProducerService kafkaProducer;
    
    public static void setKafkaProducer(KafkaProducerService producer) {
        kafkaProducer = producer;
    }
    
    @Override
    public void onWebSocketConnect(Session session) {
        super.onWebSocketConnect(session);
        String sessionId = session.getRemoteAddress().toString();
        WebSocketManager.addSession(session, sessionId);
        System.out.println("Client connected: " + sessionId);
    }
    
    @Override
    public void onWebSocketText(String message) {
        System.out.println("Received: " + message);
        String sessionId = WebSocketManager.getSessionId(getSession());
        
        try {
            if ("ping".equalsIgnoreCase(message.trim())) {
                getSession().getRemote().sendString("pong");
                System.out.println("Sent: pong");
            } else {
                if (kafkaProducer != null) {
                    kafkaProducer.sendMessage(sessionId, message)
                        .thenRun(() -> System.out.println("Message sent to Kafka successfully"))
                        .exceptionally(throwable -> {
                            System.err.println("Failed to send message to Kafka: " + throwable.getMessage());
                            try {
                                getSession().getRemote().sendString("Error: Failed to process message");
                            } catch (Exception e) {
                                System.err.println("Error sending error message: " + e.getMessage());
                            }
                            return null;
                        });
                } else {
                    getSession().getRemote().sendString("Echo: " + message);
                    System.out.println("Sent: Echo: " + message);
                }
            }
        } catch (Exception e) {
            System.err.println("Error processing message: " + e.getMessage());
        }
    }
    
    @Override
    public void onWebSocketClose(int statusCode, String reason) {
        super.onWebSocketClose(statusCode, reason);
        WebSocketManager.removeSession(getSession());
        System.out.println("Client disconnected: " + statusCode + " - " + reason);
    }
    
    @Override
    public void onWebSocketError(Throwable cause) {
        super.onWebSocketError(cause);
        System.err.println("WebSocket error: " + cause.getMessage());
    }
}