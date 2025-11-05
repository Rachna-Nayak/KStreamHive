# admin_api.py
from flask import Flask, request, jsonify
from flask_cors import CORS
import mysql.connector
from mysql.connector import Error

app = Flask(__name__)
CORS(app)  # Enable CORS for all routes

# ---------------- MySQL Config ----------------
DB_CONFIG = {
    'host': '10.241.40.102',  # same as used in producer.py
    'user': 'root',
    'password': '6649a3so4',  # your DB password
    'database': 'bigdata',
    'port': 3306
}

def get_db_connection():
    """Create and return a new database connection."""
    return mysql.connector.connect(**DB_CONFIG)


# =====================================================
# =============== ADMIN ROUTES ========================
# =====================================================

@app.route('/admin/pending', methods=['GET'])
def get_pending_topics():
    """
    Get all topics currently in 'pending' status.
    Used by Admin UI to view topics waiting for approval.
    """
    try:
        conn = get_db_connection()
        cur = conn.cursor(dictionary=True)
        cur.execute("SELECT * FROM topics WHERE status = 'pending'")
        topics = cur.fetchall()
        cur.close()
        conn.close()
        return jsonify(topics), 200
    except Error as e:
        return jsonify({"error": str(e)}), 500


@app.route('/admin/decide', methods=['POST'])
def decide_topic():
    """
    Approve or reject a topic request.
    Body: { "topic_id": <id>, "status": "approved" | "rejected" }
    """
    data = request.json
    topic_id = data.get('topic_id')
    status = data.get('status')

    if not topic_id or status not in ['approved', 'rejected']:
        return jsonify({"error": "Invalid request format"}), 400

    try:
        conn = get_db_connection()
        cur = conn.cursor()
        cur.execute(
            "UPDATE topics SET status=%s WHERE topic_id=%s",
            (status, topic_id)
        )
        conn.commit()
        cur.close()
        conn.close()
        return jsonify({"message": f"Topic {topic_id} marked as {status}"}), 200
    except Error as e:
        return jsonify({"error": str(e)}), 500


@app.route('/admin/all', methods=['GET'])
def get_all_topics():
    """
    Get all topics (pending, approved, active, rejected)
    """
    try:
        conn = get_db_connection()
        cur = conn.cursor(dictionary=True)
        cur.execute("SELECT * FROM topics")
        topics = cur.fetchall()
        cur.close()
        conn.close()
        return jsonify(topics), 200
    except Error as e:
        return jsonify({"error": str(e)}), 500


# =====================================================
# =============== PRODUCER INTERACTION ================
# =====================================================

@app.route('/admin/check_status', methods=['GET'])
def check_status():
    """
    Endpoint called by the producer to check topic approval status.
    Query param: ?topic_name=<name>
    Returns: { "topic_name": "amazon-stock", "status": "approved" }
    """
    topic_name = request.args.get('topic_name')
    if not topic_name:
        return jsonify({"error": "Missing topic_name"}), 400

    try:
        conn = get_db_connection()
        cur = conn.cursor(dictionary=True)
        cur.execute("SELECT topic_name, status FROM topics WHERE topic_name=%s", (topic_name,))
        result = cur.fetchone()
        cur.close()
        conn.close()

        if result:
            return jsonify(result), 200
        else:
            return jsonify({"topic_name": topic_name, "status": "not_found"}), 404
    except Error as e:
        return jsonify({"error": str(e)}), 500


@app.route('/admin/subscriptions', methods=['GET'])
def get_subscriptions():
    """
    Get all user subscriptions with topic details.
    Returns subscription data joined with topic information.
    """
    try:
        conn = get_db_connection()
        cur = conn.cursor(dictionary=True)
        query = """
            SELECT 
                us.subscription_id,
                us.user_id,
                us.topic_id,
                us.subscribed_at,
                t.topic_name
            FROM user_subscriptions us
            JOIN topics t ON us.topic_id = t.topic_id
            ORDER BY us.subscribed_at DESC
        """
        cur.execute(query)
        subscriptions = cur.fetchall()
        cur.close()
        conn.close()
        return jsonify(subscriptions), 200
    except Error as e:
        return jsonify({"error": str(e)}), 500


# =====================================================
# =============== MAIN ================================
# =====================================================
if __name__ == '__main__':
    app.run(host='0.0.0.0', port=5001, debug=True)
