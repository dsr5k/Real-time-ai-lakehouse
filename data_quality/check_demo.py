"""Independent expected values for an isolated demo topic containing N batches."""

from warehouse.publish import snapshot


def verify() -> None:
    report = snapshot()
    n, remainder = divmod(report["demand"], 30)
    assert n > 0 and remainder == 0
    expected = {"Delhi": (14000, 25), "Mumbai": (13500, 23.75), "Pune": (14500, 26.25)}
    assert {r["city"] for r in report["cities"]} == set(expected)
    for row in report["cities"]:
        fare, minutes = expected[row["city"]]
        assert row["demand"] == 10 * n
        assert row["cancellations"] == 2 * n and row["cancellation_pct"] == 20
        assert row["revenue_cents"] == fare * n and row["avg_minutes"] == minutes
    print("Verified business measures", n, "batches")


if __name__ == "__main__":
    verify()
