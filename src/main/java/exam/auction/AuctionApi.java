package exam.auction;

import java.time.OffsetDateTime;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Supplier;

import org.springframework.context.annotation.Profile;
import org.springframework.dao.DataAccessException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Service;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

@Profile("auction")
@RestController
@RequestMapping("/api")
class AuctionApi {
    private final Auctions auctions;

    // constructor
    AuctionApi(Auctions auctions) {
        this.auctions = auctions;
    }

    // confirm that the http service responds
    @GetMapping("/health")
    Map<String, String> health() {
        return Map.of("service", "auction");
    }

    // expose the transaction retry count for load tests
    @GetMapping("/stats")
    Map<String, Long> stats() {
        return Map.of("serializationRetries", auctions.retries.sum());
    }

    // validate the request before creating a lot
    @PostMapping("/lots")
    @ResponseStatus(HttpStatus.CREATED)
    Auctions.Lot create(@RequestBody NewLot input) {
        if (input.title() == null || input.title().isBlank() || input.title().length() > 140
                || !validAmount(input.startCents()) || !validAmount(input.stepCents())
                || input.seconds() < 1 || input.seconds() > 3600) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Invalid lot");
        }
        return auctions.create(input);
    }

    // read a lot without locking it
    @GetMapping("/lots/{id}")
    Auctions.Lot lot(@PathVariable UUID id) {
        return auctions.lot(id);
    }

    // check that the lot exists before reading its bids
    @GetMapping("/lots/{id}/bids")
    List<Auctions.Bid> bids(@PathVariable UUID id) {
        auctions.lot(id);
        return auctions.history(id);
    }

    // pass the validated bid and its request key to the service
    @PostMapping("/lots/{id}/bids")
    ResponseEntity<Auctions.Bid> bid(@PathVariable UUID id,
            @RequestHeader("Idempotency-Key") UUID requestId, @RequestBody NewBid input) {
        if (input.bidder() == null || !input.bidder().matches("[A-Za-z0-9_-]{1,64}")
                || !validAmount(input.amountCents())) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Invalid bid");
        }
        return ResponseEntity.ok(auctions.bid(id, requestId, input));
    }

    // return 503 when the database operation cannot be confirmed
    @ExceptionHandler(DataAccessException.class)
    ResponseEntity<Map<String, String>> databaseUnavailable() {
        return ResponseEntity.status(503).body(Map.of("error",
                "Database operation could not be confirmed. Retry a bid with the same Idempotency-Key."));
    }

    // accept positive amounts within the supported limit
    private boolean validAmount(long amount) {
        return amount > 0 && amount <= 1_000_000_000_000L;
    }

    // match the fields of the incoming json requests
    record NewLot(String title, long startCents, long stepCents, int seconds) {}
    record NewBid(String bidder, long amountCents) {}
}

@Profile("auction")
@Service
class Auctions {
    record Lot(UUID id, String title, long startCents, long stepCents, OffsetDateTime closesAt,
               OffsetDateTime closedAt, Long priceCents, String leader) {}
    record Bid(UUID requestId, String bidder, long amountCents, OffsetDateTime acceptedAt) {}

    // turn database rows into java records
    private static final RowMapper<Lot> LOT = (rs, row) -> new Lot(rs.getObject("id", UUID.class),
            rs.getString("title"), rs.getLong("start_cents"), rs.getLong("step_cents"),
            rs.getObject("closes_at", OffsetDateTime.class), rs.getObject("closed_at", OffsetDateTime.class),
            rs.getObject("price_cents", Long.class), rs.getString("leader"));
    private static final RowMapper<Bid> BID = (rs, row) -> new Bid(rs.getObject("request_id", UUID.class),
            rs.getString("bidder"), rs.getLong("amount_cents"), rs.getObject("accepted_at", OffsetDateTime.class));

    private final JdbcTemplate db;
    final LongAdder retries = new LongAdder();

    // receive the database client from spring
    Auctions(JdbcTemplate db) {
        this.db = db;
    }

    // insert the lot with a deadline based on the database clock
    Lot create(AuctionApi.NewLot input) {
        return db.queryForObject("""
                INSERT INTO lots (id, title, start_cents, step_cents, closes_at)
                VALUES (?, ?, ?, ?, clock_timestamp() + (? * INTERVAL '1 second'))
                RETURNING *
                """, LOT, UUID.randomUUID(), input.title(), input.startCents(), input.stepCents(), input.seconds());
    }

    // read the lot by id
    Lot lot(UUID id) {
        return db.query("SELECT * FROM lots WHERE id = ?", LOT, id).stream().findFirst()
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Lot not found"));
    }

    // return up to 50 bids sorted from highest to lowest
    List<Bid> history(UUID id) {
        return db.query("""
                SELECT request_id, bidder, amount_cents, accepted_at FROM bids
                WHERE lot_id = ? ORDER BY amount_cents DESC LIMIT 50
                """, BID, id);
    }

    // let postgresql validate and save the bid in one statement
    Bid bid(UUID id, UUID requestId, AuctionApi.NewBid input) {
        try {
            return withSerializationRetry(() -> db.queryForObject(
                    "SELECT * FROM public.place_bid(?, ?, ?, ?)", BID,
                    id, requestId, input.bidder(), input.amountCents()));
        } catch (DataAccessException failure) {
            throw switch (sqlState(failure)) {
                case "AUC01" -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Lot not found");
                case "AUC02" -> conflict("Idempotency key already belongs to a different bid");
                case "AUC03" -> conflict("Bidding has ended");
                case "AUC04" -> conflict("Bid is below the minimum amount");
                case "AUC05" -> new ResponseStatusException(HttpStatus.BAD_REQUEST, "Invalid bid");
                default -> failure;
            };
        }
    }

    // find the next batch of lots past their deadline
    List<UUID> dueLots() {
        return db.queryForList("""
                SELECT id FROM lots WHERE closed_at IS NULL AND closes_at <= now()
                ORDER BY closes_at LIMIT 30
                """, UUID.class);
    }

    // let postgresql close the lot and save its outbox event
    void close(UUID id) {
        withSerializationRetry(() ->
                db.queryForObject("SELECT public.close_auction(?)", Boolean.class, id));
    }

    // rerun the entire transaction after a serialization failure
    private <T> T withSerializationRetry(Supplier<T> operation) {
        for (int attempt = 1; ; attempt++) {
            try {
                return operation.get();
            } catch (RuntimeException failure) {
                if (attempt == 6 || !"40001".equals(sqlState(failure))) {
                    throw failure;
                }
                retries.increment();
                try {
                    Thread.sleep(java.util.concurrent.ThreadLocalRandom.current().nextLong(4L, 8L * attempt + 1));
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Transaction interrupted");
                }
            }
        }
    }

    // find the postgresql error code in spring's exception chain
    private String sqlState(Throwable failure) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof java.sql.SQLException sql && sql.getSQLState() != null) {
                return sql.getSQLState();
            }
        }
        return "";
    }

    // report a rejected bid as http 409
    private ResponseStatusException conflict(String message) {
        return new ResponseStatusException(HttpStatus.CONFLICT, message);
    }
}
