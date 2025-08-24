# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

This is a Java Maven project named "javachat" that implements a WebSocket chat server using Jetty and Apache Kafka. The project creates a WebSocket gateway that processes messages through Kafka, enabling real-time message distribution. Messages are sent to Kafka, consumed from Kafka, and then broadcast back to WebSocket clients.

## Commands

### Docker Compose Commands (Simplest)
- Build and run: `docker-compose up --build`
- Run in background: `docker-compose up -d --build`
- Stop service: `docker-compose down`
- View logs: `docker-compose logs -f`
- Rebuild only: `docker-compose build`

### Docker Commands (Manual)
- Build Docker image: `docker build -t javachat .`
- Run containerized application: `docker run -p 8080:8080 javachat`
- Run Maven commands in container: `docker run --rm -v "$(pwd)":/app -w /app maven:3.9.6-eclipse-temurin-21-alpine mvn [command]`
- Interactive development shell: `docker run --rm -it -v "$(pwd)":/app -w /app maven:3.9.6-eclipse-temurin-21-alpine bash`

### Local Commands (if Docker not available)
- Compile the project: `mvn compile`
- Run the WebSocket server: `mvn exec:java -Dexec.mainClass="com.example.App"`
- Build JAR: `mvn package`
- Run JAR: `java -jar target/javachat-1.0-SNAPSHOT.jar`
- Clean build artifacts: `mvn clean`

### Testing
- Run tests in Docker: `docker run --rm -v "$(pwd)":/app -w /app maven:3.9.6-eclipse-temurin-21-alpine mvn test`
- Run specific test: `docker run --rm -v "$(pwd)":/app -w /app maven:3.9.6-eclipse-temurin-21-alpine mvn test -Dtest=AppTest`
- Test WebSocket: Open `websocket-client.html` in browser after starting server

### Development
- Generate project in IDE: `mvn idea:idea` (IntelliJ) or `mvn eclipse:eclipse` (Eclipse)

## Architecture

- **Main Application**: `src/main/java/com/example/App.java` - Jetty server setup, WebSocket and Kafka initialization
- **WebSocket Gateway**: `src/main/java/com/example/PingPongWebSocket.java` - handles WebSocket connections and publishes messages to Kafka
- **WebSocket Manager**: `src/main/java/com/example/WebSocketManager.java` - manages WebSocket sessions and broadcasting
- **Kafka Producer**: `src/main/java/com/example/KafkaProducerService.java` - sends messages to Kafka topic
- **Kafka Consumer**: `src/main/java/com/example/KafkaConsumerService.java` - consumes messages from Kafka and broadcasts to WebSocket clients
- **Test Client**: `websocket-client.html` - browser-based WebSocket client for testing
- **Test Suite**: `src/test/java/com/example/AppTest.java` - uses JUnit 3.8.1
- **Dependencies**: Jetty WebSocket server, Apache Kafka client, Jackson JSON, SLF4J logging
- **Package Structure**: Everything under `com.example` package
- **Docker**: Multi-stage build with Maven builder and Java 21 JRE runtime
- **Docker Compose**: Kafka, Zookeeper, and application with health checks

### Message Flow
1. Client sends message via WebSocket
2. WebSocket handler publishes message to Kafka topic `chat-messages`
3. Kafka consumer receives message from topic
4. Consumer broadcasts message back to appropriate WebSocket clients
5. Clients receive "Echo from Kafka: [message]"

### Service Details
- **WebSocket Server**: Port 8080, endpoint `/websocket/`
- **Kafka**: Topic `chat-messages`, consumer group `javachat-websocket-group`
- **Zookeeper**: Port 2181
- **Kafka Broker**: Port 9092
- Special handling: "ping" messages still return "pong" directly without Kafka

## Development Philosophy

**Everything should be dockerized - no local dependencies should be installed.** All development, building, testing, and running should happen inside Docker containers to ensure consistent environments across different machines.

## Key Notes

- Uses Jetty 11.0.18 for WebSocket server implementation
- Apache Kafka 3.5.1 for message processing and distribution
- Requires Java 21 (configured in POM properties)
- This project uses an older version of JUnit (3.8.1) with TestCase-based testing
- Docker Compose handles building and running all services (Zookeeper, Kafka, Application) with a single command
- Health checks configured to monitor all services
- Uses multi-stage Docker build with Maven builder and Java 21 JRE runtime
- Kafka auto-creates topics and handles service dependencies through health checks