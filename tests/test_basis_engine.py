from ai_whale_detector.quant.basis_engine import BasisEngine


def test_basis_engine_volume_bucketing_and_carry_forward():
    engine = BasisEngine(bucket_vol_usd=200.0)

    # First spot trade: $100 notional (< $200 bucket threshold)
    emitted0 = engine.ingest_trade(is_spot=True, price=100.0, qty=1.0, is_buy=True, ts_sec=1.0)
    assert emitted0 == []

    # Perp trade: $101 notional (cumulative $201 >= $200 -> flushes bucket 0)
    emitted1 = engine.ingest_trade(is_spot=False, price=101.0, qty=1.0, is_buy=True, ts_sec=2.0)
    assert len(emitted1) == 1
    sig0 = emitted1[0]
    assert sig0["bucket_id"] == 0
    assert sig0["spot_price"] == 100.0
    assert sig0["perp_price"] == 101.0
    assert sig0["basis"] == 1.0
    assert sig0["macro_spot_cvd_delta"] == 0.0
    assert sig0["regime"] == "RANGING"

    # Spot sell: $210 notional -> flushes bucket 1 while carrying forward perp_price=101.0
    emitted2 = engine.ingest_trade(is_spot=True, price=105.0, qty=2.0, is_buy=False, ts_sec=3.0)
    assert len(emitted2) == 1
    sig1 = emitted2[0]
    assert sig1["bucket_id"] == 1
    assert sig1["spot_price"] == 105.0
    assert sig1["perp_price"] == 101.0
    assert sig1["basis"] == -4.0
    assert sig1["macro_spot_cvd_delta"] == -2.0


def test_basis_engine_large_trade_emits_multiple_buckets():
    engine = BasisEngine(bucket_vol_usd=100.0)

    assert engine.ingest_trade(is_spot=True, price=100.0, qty=0.5, is_buy=True, ts_sec=1.0) == []
    emitted = engine.ingest_trade(is_spot=False, price=102.0, qty=2.0, is_buy=True, ts_sec=2.0)

    assert len(emitted) == 2
    assert [b["bucket_id"] for b in emitted] == [0, 1]
    assert all(b["basis"] == 2.0 for b in emitted)
