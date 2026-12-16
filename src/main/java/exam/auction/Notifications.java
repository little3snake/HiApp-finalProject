package exam.auction;

import java.util.List;
import java.util.Map;
import java.util.UUID;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Profile;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;
import org.springframework.web.bind.annotation.*;

@Profile("notifications")
@RestController
@RequestMapping("/api")
class Notifications {
    private final JdbcTemplate db;
    private final ObjectMapper json;

    // receive the notifications database and json reader from spring
    Notifications(JdbcTemplate db, ObjectMapper json) {
        this.db = db;
        this.json = json;
    }

    // retry recoverable consumer errors with a one-second delay
    @Bean
    DefaultErrorHandler retryNotifications() {
        return new DefaultErrorHandler(new FixedBackOff(1000, FixedBackOff.UNLIMITED_ATTEMPTS));
    }

    // validate each closure event and save a notice when there is a winner
    @KafkaListener(topics = AuctionClosed.TOPIC)
    public void handle(String payload) throws JsonProcessingException {
        AuctionClosed event = json.readValue(payload, AuctionClosed.class);
        if (!AuctionClosed.TYPE.equals(event.type()) || event.schemaVersion() != 1
                || event.lotId() == null || event.eventId() == null || event.closedAt() == null
                || (event.winner() == null) != (event.amountCents() == null)) {
            throw new IllegalArgumentException("Invalid AuctionClosed v1 message");
        }
        // use the event id to ignore a repeated delivery
        if (event.winner() != null) {
            db.update("""
                    INSERT INTO winner_notifications (event_id, lot_id, bidder, amount_cents)
                    VALUES (?, ?, ?, ?) ON CONFLICT (event_id) DO NOTHING
                    """, event.eventId(), event.lotId(), event.winner(), event.amountCents());
        }
    }

    // confirm that the notifications http service responds
    @GetMapping("/health")
    Map<String, String> health() {
        return Map.of("service", "notifications");
    }

    // look up the winner notification by lot id
    @GetMapping("/notifications/{id}")
    List<Map<String, Object>> byLot(@PathVariable UUID id) {
        return db.queryForList("""
                SELECT event_id, lot_id, bidder, amount_cents, created_at
                FROM winner_notifications WHERE lot_id = ?
                """, id);
    }
}
