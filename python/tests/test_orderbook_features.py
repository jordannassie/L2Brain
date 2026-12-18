from l2brain.book.orderbook import OrderBook
from l2brain.features.engine import FeatureEngine


def test_orderbook_reconstruct():
    book = OrderBook()
    book.apply_depth(
        {
            "side": "Bid",
            "operation": "Add",
            "price": 100.0,
            "volume": 10,
            "best_bid": 100.0,
            "best_ask": 100.25,
        }
    )
    book.apply_depth(
        {
            "side": "Ask",
            "operation": "Add",
            "price": 100.25,
            "volume": 8,
            "best_bid": 100.0,
            "best_ask": 100.25,
        }
    )
    assert book.best_bid == 100.0
    assert book.best_ask == 100.25
    assert book.total_volume("bid", 5) == 10


def test_features_imbalance():
    book = OrderBook()
    book.apply_depth(
        {"side": "Bid", "operation": "Add", "price": 100.0, "volume": 20, "best_bid": 100.0, "best_ask": 100.25}
    )
    book.apply_depth(
        {"side": "Ask", "operation": "Add", "price": 100.25, "volume": 10, "best_bid": 100.0, "best_ask": 100.25}
    )
    fe = FeatureEngine()
    snap = fe.on_book(book, 1_000)
    assert snap.imbalance_l5 > 0
    assert snap.mid == 100.125