package io.cacheserver.outbox;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

/** Delivers JSON events to a configured HTTP endpoint. */
@Component
@ConditionalOnProperty(prefix = "cacheserver.outbox", name = "webhook-url")
public class WebhookOutboxPublisher implements OutboxPublisher {
    private final RestClient client;
    private final String webhookUrl;

    public WebhookOutboxPublisher(RestClient.Builder builder,
                                  org.springframework.core.env.Environment environment) {
        this.client = builder.build();
        this.webhookUrl = environment.getRequiredProperty("cacheserver.outbox.webhook-url");
    }

    @Override
    public void publish(OutboxDelivery delivery) {
        client.post()
                .uri(webhookUrl)
                .contentType(MediaType.APPLICATION_JSON)
                .header("X-Event-ID", delivery.eventId())
                .header("X-Tenant-ID", delivery.tenantId())
                .header("X-Event-Type", delivery.eventType())
                .body(delivery.payload())
                .retrieve()
                .toBodilessEntity();
    }
}
