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
        System.out.println("Client connected, waiting for user ID...");
    }
    
    @Override
    public void onWebSocketText(String message) {
        System.out.println("Received: " + message);
        String userId = WebSocketManager.getUserId(getSession());
        
        try {
            if (userId == null) {
                if (message.trim().startsWith("USER:")) {
                    String[] parts = message.trim().substring(5).trim().split(":");
                    if (parts.length >= 1 && !parts[0].isEmpty()) {
                        String newUserId = parts[0];
                        String room = parts.length > 1 && !parts[1].isEmpty() ? parts[1] : "general";
                        WebSocketManager.addSession(getSession(), newUserId, room);
                        getSession().getRemote().sendString("Welcome " + newUserId + "! You joined room '" + room + "'");
                        WebSocketManager.broadcastToRoom(room, newUserId + " joined room '" + room + "'");
                        System.out.println("User registered: " + newUserId + " in room: " + room);
                    } else {
                        getSession().getRemote().sendString("Please provide a valid user ID: USER:yourname or USER:yourname:roomname");
                    }
                } else {
                    getSession().getRemote().sendString("Please identify yourself first: USER:yourname or USER:yourname:roomname");
                }
                return;
            }
            
            if ("ping".equalsIgnoreCase(message.trim())) {
                getSession().getRemote().sendString("pong");
                System.out.println("Sent: pong to " + userId);
            } else {
                String userRoom = WebSocketManager.getUserRoom(getSession());
                String chatMessage = userId + ": " + message;
                if (kafkaProducer != null) {
                    kafkaProducer.sendMessage(userId, userRoom, chatMessage)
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
                    if (userRoom != null) {
                        WebSocketManager.broadcastToRoom(userRoom, chatMessage);
                        System.out.println("Broadcasted to room " + userRoom + ": " + chatMessage);
                    }
                }
            }
        } catch (Exception e) {
            System.err.println("Error processing message: " + e.getMessage());
        }
    }
    
    @Override
    public void onWebSocketClose(int statusCode, String reason) {
        super.onWebSocketClose(statusCode, reason);
        String userId = WebSocketManager.getUserId(getSession());
        String userRoom = WebSocketManager.getUserRoom(getSession());
        WebSocketManager.removeSession(getSession());
        if (userId != null && userRoom != null) {
            WebSocketManager.broadcastToRoom(userRoom, userId + " left room '" + userRoom + "'");
            System.out.println("User disconnected: " + userId + " from room " + userRoom + " (" + statusCode + " - " + reason + ")");
        } else {
            System.out.println("Client disconnected: " + statusCode + " - " + reason);
        }
    }
    
    @Override
    public void onWebSocketError(Throwable cause) {
        super.onWebSocketError(cause);
        System.err.println("WebSocket error: " + cause.getMessage());
    }
}