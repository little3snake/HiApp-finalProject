CREATE OR REPLACE FUNCTION public.place_bid(
    p_lot_id uuid,
    p_request_id uuid,
    p_bidder text,
    p_amount_cents bigint
) RETURNS public.bids
LANGUAGE plpgsql
SET search_path = pg_catalog, public
AS $$
DECLARE
    current_lot public.lots%ROWTYPE;
    saved_bid public.bids%ROWTYPE;
    decision_time timestamptz;
    minimum_amount bigint;
BEGIN
    IF p_lot_id IS NULL OR p_request_id IS NULL OR p_bidder IS NULL
        OR p_bidder !~ '^[A-Za-z0-9_-]{1,64}$'
        OR p_amount_cents IS NULL OR p_amount_cents NOT BETWEEN 1 AND 1000000000000 THEN
        RAISE EXCEPTION USING ERRCODE = 'AUC05', MESSAGE = 'Invalid bid';
    END IF;

    -- take the same lot lock used by auction closure
    SELECT * INTO current_lot FROM public.lots WHERE id = p_lot_id FOR UPDATE;
    IF NOT FOUND THEN
        RAISE EXCEPTION USING ERRCODE = 'AUC01', MESSAGE = 'Lot not found';
    END IF;

    -- return an accepted retry even after the lot has closed
    SELECT * INTO saved_bid FROM public.bids
    WHERE lot_id = p_lot_id AND request_id = p_request_id;
    IF FOUND THEN
        IF saved_bid.bidder IS DISTINCT FROM p_bidder
            OR saved_bid.amount_cents IS DISTINCT FROM p_amount_cents THEN
            RAISE EXCEPTION USING ERRCODE = 'AUC02', MESSAGE = 'Request key belongs to a different bid';
        END IF;
        RETURN saved_bid;
    END IF;

    -- check the deadline using the database clock after acquiring the lock
    decision_time := clock_timestamp();
    IF current_lot.closed_at IS NOT NULL OR decision_time >= current_lot.closes_at THEN
        RAISE EXCEPTION USING ERRCODE = 'AUC03', MESSAGE = 'Bidding has ended';
    END IF;

    minimum_amount := COALESCE(current_lot.price_cents + current_lot.step_cents, current_lot.start_cents);
    IF p_amount_cents < minimum_amount THEN
        RAISE EXCEPTION USING ERRCODE = 'AUC04',
            MESSAGE = format('Minimum valid bid is %s cents', minimum_amount);
    END IF;

    -- save the bid and update the public price in the same transaction
    INSERT INTO public.bids (lot_id, request_id, bidder, amount_cents, accepted_at)
    VALUES (p_lot_id, p_request_id, p_bidder, p_amount_cents, decision_time)
    RETURNING * INTO saved_bid;

    UPDATE public.lots SET price_cents = p_amount_cents, leader = p_bidder WHERE id = p_lot_id;
    RETURN saved_bid;
END;
$$;
