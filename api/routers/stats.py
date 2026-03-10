import logging

import psycopg2
import psycopg2.extras
from fastapi import APIRouter, HTTPException

import db

logger = logging.getLogger("api.stats")
router = APIRouter()

STATS_QUERY = """
SELECT
    dealership_id,
    COUNT(*)          AS sale_count,
    SUM(sale_price)   AS total_revenue,
    AVG(sale_price)   AS avg_price,
    MAX(sale_timestamp) AS last_sale
FROM vehicle_sales
GROUP BY dealership_id
ORDER BY total_revenue DESC;
"""


@router.get("/stats/sales-by-dealer")
def sales_by_dealer():
    """Return aggregated sales totals grouped by dealership."""
    try:
        conn = db.get_db_conn()
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(STATS_QUERY)
            rows = cur.fetchall()
        conn.close()
    except psycopg2.Error as exc:
        logger.error("DB error in stats query: %s", exc)
        raise HTTPException(status_code=503, detail="Database unavailable.") from exc

    dealers = [
        {
            "dealership_id": row["dealership_id"],
            "sale_count": int(row["sale_count"]),
            "total_revenue": float(row["total_revenue"]),
            "avg_price": round(float(row["avg_price"]), 2),
            "last_sale": row["last_sale"].isoformat() if row["last_sale"] else None,
        }
        for row in rows
    ]

    return {
        "dealers": dealers,
        "total_sales": sum(d["sale_count"] for d in dealers),
        "total_revenue": round(sum(d["total_revenue"] for d in dealers), 2),
    }
