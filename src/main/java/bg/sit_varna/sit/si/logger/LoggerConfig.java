package bg.sit_varna.sit.si.logger;

import java.net.URI;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.logging.Handler;
import java.util.logging.LogRecord;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.json.bind.Jsonb;
import jakarta.json.bind.JsonbBuilder;
import jakarta.ws.rs.client.Client;
import jakarta.ws.rs.client.ClientBuilder;
import jakarta.ws.rs.client.Entity;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;

import org.eclipse.microprofile.config.ConfigProvider;

@ApplicationScoped
public class LoggerConfig extends Handler {
    private final String serviceName;
    private final URI loggerServiceUri;
    private final Client httpClient;
    private final Jsonb jsonb;
    private final List<LogMessage> logBatch = Collections.synchronizedList(new ArrayList<>());
    private final ScheduledExecutorService scheduler;

    // A simple, temporary LogMessage class representation within the appender
    public static class LogMessage {
        public String level;
        public String message;
        public String service;
        public LocalDateTime timestamp;
    }
    public LoggerConfig() {
        // --- Configuration ---
        // Get the name of the service from application.properties, default to "unknown-service"
        this.serviceName = ConfigProvider.getConfig().getOptionalValue("quarkus.application.name", String.class).orElse("unknown-service");
        // Get the URL of your logger microservice
        String loggerUrl = ConfigProvider.getConfig().getValue("logger.service.url", String.class);
        this.loggerServiceUri = URI.create(loggerUrl + "/api/v1/logs");

        // --- Initialize HTTP Client and JSON-B ---
        this.httpClient = ClientBuilder.newClient();
        this.jsonb = JsonbBuilder.create();

        // --- Batching Scheduler ---
        // This scheduler will run the `sendBatch` method every 5 seconds
        this.scheduler = Executors.newSingleThreadScheduledExecutor();
        this.scheduler.scheduleAtFixedRate(this::sendBatch, 5, 5, TimeUnit.SECONDS);

        // Ensure the batch is sent when the application shuts down
        Runtime.getRuntime().addShutdownHook(new Thread(this::sendBatch));
    }

    @Override
    public void publish(LogRecord record) {
        // Transform the Java LogRecord into our LogMessage format
        LogMessage logMessage = new LogMessage();
        logMessage.level = record.getLevel().getName();
        logMessage.message = record.getMessage();
        logMessage.service = this.serviceName;
        logMessage.timestamp = LocalDateTime.ofInstant(Instant.ofEpochMilli(record.getMillis()), ZoneId.systemDefault());

        // Add the message to the batch
        logBatch.add(logMessage);

        // Optional: If the batch size reaches a certain threshold, send it immediately
        if (logBatch.size() >= 100) {
            sendBatch();
        }
    }

    private void sendBatch() {
        // If there's nothing to send, do nothing
        if (logBatch.isEmpty()) {
            return;
        }

        List<LogMessage> batchToSend;
        // Create a copy of the batch to send, and clear the original batch
        synchronized (logBatch) {
            batchToSend = new ArrayList<>(logBatch);
            logBatch.clear();
        }

        try {
            // Convert the batch to a JSON string
            String jsonPayload = jsonb.toJson(batchToSend);

            // Send the HTTP POST request
            Response response = httpClient.target(loggerServiceUri)
                    .request(MediaType.APPLICATION_JSON)
                    .post(Entity.json(jsonPayload));

            // Optional: Check the response status
            if (response.getStatus() != Response.Status.OK.getStatusCode()) {
                // In a real app, you'd handle this error, e.g., log to console
                System.err.println("Failed to send log batch to logger service. Status: " + response.getStatus());
            }
            response.close();
        } catch (Exception e) {
            // In a real app, you'd handle this exception
            System.err.println("Error sending log batch: " + e.getMessage());
        }
    }

    @Override
    public void flush() {
        sendBatch();
    }

    @Override
    public void close() throws SecurityException {
        flush();
        scheduler.shutdown();
        httpClient.close();
    }
}