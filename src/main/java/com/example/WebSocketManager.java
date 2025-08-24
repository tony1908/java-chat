package com.example;

import org.eclipse.jetty.websocket.api.Session;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArraySet;

public class WebSocketManager {
    private static final ConcurrentHashMap<String, CopyOnWriteArraySet<Session>> sessionsByUser = new ConcurrentHashMap<>();
    private static final ConcurrentHashMap<Session, String> usersBySession = new ConcurrentHashMap<>();
    
    public static void addSession(Session session, String sessionId) {
        usersBySession.put(session, sessionId);
        sessionsByUser.computeIfAbsent(sessionId, k -> new CopyOnWriteArraySet<>()).add(session);
        System.out.println("Added session for user: " + sessionId + ", total sessions: " + usersBySession.size());
    }
    
    public static void removeSession(Session session) {
        String sessionId = usersBySession.remove(session);
        if (sessionId != null) {
            CopyOnWriteArraySet<Session> sessions = sessionsByUser.get(sessionId);
            if (sessions != null) {
                sessions.remove(session);
                if (sessions.isEmpty()) {
                    sessionsByUser.remove(sessionId);
                }
            }
            System.out.println("Removed session for user: " + sessionId + ", total sessions: " + usersBySession.size());
        }
    }
    
    public static String getSessionId(Session session) {
        return usersBySession.get(session);
    }
    
    public static void broadcastToSession(String sessionId, String message) {
        CopyOnWriteArraySet<Session> sessions = sessionsByUser.get(sessionId);
        if (sessions != null) {
            sessions.removeIf(session -> {
                if (!session.isOpen()) {
                    return true;
                }
                try {
                    session.getRemote().sendString(message);
                    return false;
                } catch (Exception e) {
                    System.err.println("Error sending message to session: " + e.getMessage());
                    return true;
                }
            });
        }
    }
    
    public static void broadcast(String message) {
        usersBySession.keySet().removeIf(session -> {
            if (!session.isOpen()) {
                return true;
            }
            try {
                session.getRemote().sendString(message);
                return false;
            } catch (Exception e) {
                System.err.println("Error broadcasting message: " + e.getMessage());
                return true;
            }
        });
    }
}