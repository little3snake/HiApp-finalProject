CREATE OR REPLACE FUNCTION public.close_auction(p_lot_id uuid)
RETURNS boolean
LANGUAGE plpgsql
SET search_path = pg_catalog, public
AS $$
DECLARE
    current_lot public.lots%ROWTYPE;
    decision_time timestamptz;
    closure_event_id uuid;
BEGIN
    -- serialize closure with competing bids on the same row
    SELECT * INTO current_lot FROM public.lots WHERE id = p_lot_id FOR UPDATE;
    IF NOT FOUND OR current_lot.closed_at IS NOT NULL THEN
        RETURN false;
    END IF;

    -- check the deadline again after acquiring the lock
    decision_time := clock_timestamp();
    IF decision_time < current_lot.closes_at THEN
        RETURN false;
    END IF;

    -- commit the final result and its outbox event together
    closure_event_id := gen_random_uuid();
    UPDATE public.lots SET closed_at = decision_time WHERE id = p_lot_id;
    INSERT INTO public.outbox (event_id, lot_id, payload)
    VALUES (
        closure_event_id,
        p_lot_id,
        jsonb_build_object(
            'eventId', closure_event_id,
            'type', 'AuctionClosed',
            'schemaVersion', 1,
            'lotId', p_lot_id,
            'closedAt', decision_time,
            'winner', current_lot.leader,
            'amountCents', current_lot.price_cents
        )
    );
    RETURN true;
END;
$$;
