package exam.auction;

import java.time.OffsetDateTime;
import java.util.UUID;

// describe the closure event shared by the producer and consumer
public record AuctionClosed(UUID eventId, String type, int schemaVersion, UUID lotId,
                            OffsetDateTime closedAt, String winner, Long amountCents) {
    static final String TYPE = "AuctionClosed";
    static final String TOPIC = "auction.closed.v1";
}
