from flask import Flask, request, jsonify
from flask_cors import CORS
from flask_bcrypt import Bcrypt
import mysql.connector
import jwt, datetime

app = Flask(__name__)
CORS(app, resources={r"/*": {"origins": ["http://localhost:3000"], "supports_credentials": True}})
bcrypt = Bcrypt(app)
app.config['SECRET_KEY'] = 'supersecretjwtkey'

DB_CONFIG = {
    'host': 'localhost',
    'user': 'root',
    'password': '6649A3so4@@',
    'database': 'bigdata',
    'port': 3306
}

def get_db_connection():
    return mysql.connector.connect(**DB_CONFIG)

@app.route('/admin/login', methods=['POST'])
def admin_login():
    data = request.json
    email = data.get('email')
    password = data.get('password')

    try:
        conn = get_db_connection()
        cur = conn.cursor(dictionary=True)
        cur.execute("SELECT * FROM admins WHERE email=%s", (email,))
        admin = cur.fetchone()
        cur.close()
        conn.close()

        if not admin or not bcrypt.check_password_hash(admin['password_hash'], password):
            return jsonify({'error': 'Invalid credentials'}), 401

        token = jwt.encode({
            'email': email,
            'exp': datetime.datetime.utcnow() + datetime.timedelta(hours=4)
        }, app.config['SECRET_KEY'], algorithm='HS256')

        return jsonify({'token': token}), 200
    except Exception as e:
        return jsonify({'error': str(e)}), 500

@app.route('/admin/toggle_topic', methods=['POST'])
def toggle_topic_status():
    """
    Toggle a topic's active/inactive status.
    Body: { "topic_id": <id>, "status": "active" | "inactive" }
    """
    data = request.json
    topic_id = data.get('topic_id')
    status = data.get('status')

    if not topic_id or status not in ['active', 'inactive']:
        return jsonify({"error": "Invalid request format"}), 400

    try:
        conn = get_db_connection()
        cur = conn.cursor()

        # Check if topic exists
        cur.execute("SELECT topic_id FROM topics WHERE topic_id=%s", (topic_id,))
        result = cur.fetchone()
        if not result:
            cur.close()
            conn.close()
            return jsonify({"error": "Topic not found"}), 404

        # Update topic status
        cur.execute(
            "UPDATE topics SET status=%s WHERE topic_id=%s",
            (status, topic_id)
        )
        conn.commit()

        cur.close()
        conn.close()

        return jsonify({
            "message": f"Topic {topic_id} successfully set to {status}",
            "topic_id": topic_id,
            "new_status": status
        }), 200

    except Exception as e:
        return jsonify({"error": str(e)}), 500


def get_db_connection():
    """Create and return a new database connection."""
    return mysql.connector.connect(**DB_CONFIG)

# admin routes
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


# @app.route('/admin/check_status', methods=['GET'])
# def check_status():
#     """
#     Endpoint called by the producer to check topic approval status.
#     Query param: ?topic_name=<name>
#     Returns: { "topic_name": "amazon-stock", "status": "approved" }
#     """
#     topic_name = request.args.get('topic_name')
#     if not topic_name:
#         return jsonify({"error": "Missing topic_name"}), 400

#     try:
#         conn = get_db_connection()
#         cur = conn.cursor(dictionary=True)
#         cur.execute("SELECT topic_name, status FROM topics WHERE topic_name=%s", (topic_name,))
#         result = cur.fetchone()
#         cur.close()
#         conn.close()

#         if result:
#             return jsonify(result), 200
#         else:
#             return jsonify({"topic_name": topic_name, "status": "not_found"}), 404
#     except Error as e:
#         return jsonify({"error": str(e)}), 500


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


if __name__ == '__main__':
    app.run(host='127.0.0.1', port=5001, debug=True)