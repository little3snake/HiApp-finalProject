package exam.auction;

import java.util.UUID;
import java.util.concurrent.TimeUnit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Profile;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Profile("auction")
@Component
class AuctionJobs {
    private static final Logger LOG = LoggerFactory.getLogger(AuctionJobs.class);
    private final Auctions auctions;
    private final JdbcTemplate db;
    private final KafkaTemplate<String, String> kafka;

    // receive the service, database and kafka clients from spring
    AuctionJobs(Auctions auctions, JdbcTemplate db, KafkaTemplate<String, String> kafka) {
        this.auctions = auctions;
        this.db = db;
        this.kafka = kafka;
    }

    // check for lots that are ready to close
    @Scheduled(fixedDelay = 500)
    void closeExpiredLots() {
        for (UUID id : auctions.dueLots()) {
            auctions.close(id);
        }
    }

    // publish pending outbox events using the lot id as the kafka key
    @Scheduled(fixedDelay = 500)
    void publish() {
        for (Pending event : db.query("""
                SELECT event_id, lot_id, payload FROM outbox WHERE published_at IS NULL
                ORDER BY created_at, event_id LIMIT 30
                """, (rs, row) -> new Pending(rs.getObject(1, UUID.class), rs.getObject(2, UUID.class), rs.getString(3)))) {
            try {
                var record = kafka.send(AuctionClosed.TOPIC, event.lotId().toString(), event.payload())
                        .get(7, TimeUnit.SECONDS).getRecordMetadata();
                // mark the event sent after kafka acknowledges it
                db.update("UPDATE outbox SET published_at = now() WHERE event_id = ?", event.eventId());
                LOG.info("Published {} for lot {} to partition {}", event.eventId(), event.lotId(), record.partition());
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return;
            } catch (java.util.concurrent.ExecutionException | java.util.concurrent.TimeoutException
                     | org.springframework.kafka.KafkaException unavailable) {
                LOG.warn("Publish pending for event {} ({})", event.eventId(), unavailable.getClass().getSimpleName());
                return;
            }
        }
    }

    // hold the fields needed to publish one outbox row
    private record Pending(UUID eventId, UUID lotId, String payload) {}
}
