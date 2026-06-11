from flask import Flask, render_template, request, jsonify
import psycopg2

app = Flask(__name__)

def get_conn():
    return psycopg2.connect(
        host="localhost",
        port=5432,
        dbname="fraud",
        user="postgres",
        password="postgres"
    )

@app.route("/")
def dashboard():
    tab = request.args.get('tab', 'table')
    fraud_only = request.args.get('fraud_only', 'false')

    page = request.args.get('page', 1, type=int)
    per_page = request.args.get('per_page', 20, type=int)
    offset = (page - 1) * per_page

    conn = get_conn()
    cur = conn.cursor()

    cur.execute("SELECT COUNT(*) FROM fraud_predictions")
    total = cur.fetchone()[0]

    cur.execute("SELECT COUNT(*) FROM fraud_predictions WHERE model_label = 1")
    fraud = cur.fetchone()[0]

    cur.execute("SELECT COUNT(*) FROM fraud_predictions WHERE model_label = 0")
    legitimate = cur.fetchone()[0]

    fraud_rate = round((fraud / total) * 100, 2) if total > 0 else 0

    cur.execute("SELECT COALESCE(SUM(amount), 0) FROM fraud_predictions WHERE model_label = 1")
    fraud_amount = round(cur.fetchone()[0], 2)

    cur.execute("SELECT COALESCE(AVG(amount), 0) FROM fraud_predictions WHERE model_label = 1")
    avg_fraud_amount = round(cur.fetchone()[0], 2)

    cur.execute("SELECT COUNT(*) FROM fraud_predictions WHERE model_score >= 0.90")
    high_risk = cur.fetchone()[0]

    cur.execute("""
        SELECT COUNT(*) FROM fraud_predictions
        WHERE created_at >= NOW() - INTERVAL '24 hours' AND model_label = 1
    """)
    fraud_24h = cur.fetchone()[0]

    cur.execute("""
        SELECT model_label, COUNT(*)
        FROM fraud_predictions
        GROUP BY model_label
        ORDER BY model_label
    """)
    prediction_data = cur.fetchall()

    if fraud_only == 'true':
        cur.execute("SELECT COUNT(*) FROM fraud_predictions WHERE model_label = 1")
        filtered_total = cur.fetchone()[0]

        cur.execute("""
            SELECT
                id AS transaction_id,
                client_id,
                card_id,
                amount,
                model_label AS prediction,
                model_score AS fraud_probability,
                created_at
            FROM fraud_predictions
            WHERE model_label = 1
            ORDER BY created_at DESC, id DESC
            LIMIT %s OFFSET %s
        """, (per_page, offset))
        recent_transactions = cur.fetchall()

        total_pages = (filtered_total + per_page - 1) // per_page
    else:
        cur.execute("""
            SELECT
                id AS transaction_id,
                client_id,
                card_id,
                amount,
                model_label AS prediction,
                model_score AS fraud_probability,
                created_at
            FROM fraud_predictions
            ORDER BY created_at DESC, id DESC
            LIMIT %s OFFSET %s
        """, (per_page, offset))
        recent_transactions = cur.fetchall()

        total_pages = (total + per_page - 1) // per_page
        filtered_total = total

    showing_start = (page - 1) * per_page + 1 if filtered_total > 0 else 0
    showing_end = min(page * per_page, filtered_total) if filtered_total > 0 else 0

    start_page = max(1, page - 2) if total_pages > 0 else 1
    end_page = min(total_pages, page + 2) if total_pages > 0 else 1

    cur.execute("""
        SELECT
            id AS transaction_id,
            client_id,
            amount,
            model_score AS fraud_probability,
            created_at
        FROM fraud_predictions
        WHERE model_label = 1
        ORDER BY created_at DESC, id DESC
        LIMIT 5
    """)
    recent_frauds = cur.fetchall()

    cur.execute("""
        SELECT
            DATE_TRUNC('hour', created_at) AS hour,
            COUNT(*) AS total_count,
            SUM(CASE WHEN model_label = 1 THEN 1 ELSE 0 END) AS fraud_count
        FROM fraud_predictions
        GROUP BY hour
        ORDER BY hour
    """)
    hourly_trend = cur.fetchall()

    cur.close()
    conn.close()

    label_map = {0: "Legitimate", 1: "Fraud"}
    pred_labels = [label_map.get(p, str(p)) for p, c in prediction_data]
    pred_values = [c for p, c in prediction_data]

    trend_hours = [t[0].strftime('%H:%M') if t[0] else '' for t in hourly_trend]
    trend_totals = [t[1] for t in hourly_trend]
    trend_frauds = [t[2] for t in hourly_trend]

    return render_template(
        "index.html",
        tab=tab,
        fraud_only=fraud_only,
        total=total,
        fraud=fraud,
        legitimate=legitimate,
        fraud_rate=fraud_rate,
        fraud_amount=fraud_amount,
        avg_fraud_amount=avg_fraud_amount,
        high_risk=high_risk,
        fraud_24h=fraud_24h,
        pred_labels=pred_labels,
        pred_values=pred_values,
        recent_transactions=recent_transactions,
        recent_frauds=recent_frauds,
        trend_hours=trend_hours,
        trend_totals=trend_totals,
        trend_frauds=trend_frauds,
        page=page,
        per_page=per_page,
        total_pages=total_pages,
        showing_start=showing_start,
        showing_end=showing_end,
        start_page=start_page,
        end_page=end_page,
        filtered_total=filtered_total
    )

@app.route("/api/stats")
def api_stats():
    conn = get_conn()
    cur = conn.cursor()

    cur.execute("SELECT COUNT(*) FROM fraud_predictions")
    total = cur.fetchone()[0]

    cur.execute("SELECT COUNT(*) FROM fraud_predictions WHERE model_label = 1")
    fraud = cur.fetchone()[0]

    fraud_rate = round((fraud / total) * 100, 2) if total > 0 else 0

    cur.execute("""
        SELECT COUNT(*) FROM fraud_predictions
        WHERE created_at >= NOW() - INTERVAL '1 minute' AND model_label = 1
    """)
    fraud_last_min = cur.fetchone()[0]

    cur.close()
    conn.close()

    return jsonify({
        "total": total,
        "fraud": fraud,
        "fraud_rate": fraud_rate,
        "fraud_last_min": fraud_last_min
    })

if __name__ == "__main__":
    app.run(debug=True, port=5000)
