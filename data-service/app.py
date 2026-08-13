"""
app.py - Minimal placeholder data service.

Endpoints:
  GET  /health    -> health check (used by Airflow HttpSensor)
  POST /run-job   -> simulates running a data job (used by Airflow SimpleHttpOperator)

Replace the logic inside run_job() later with your real data processing
(e.g. pulling from an API, transforming a file, loading into a database).
"""
import time
import random
from datetime import datetime

from flask import Flask, jsonify, request

app = Flask(__name__)


@app.route("/health", methods=["GET"])
def health():
    return jsonify({"status": "ok", "timestamp": datetime.utcnow().isoformat()}), 200


@app.route("/run-job", methods=["POST"])
def run_job():
    payload = request.get_json(silent=True) or {}
    job_name = payload.get("job_name", "unnamed_job")

    # Simulate some work being done
    time.sleep(1)
    fake_row_count = random.randint(100, 1000)

    result = {
        "status": "success",
        "job_name": job_name,
        "rows_processed": fake_row_count,
        "started_at": datetime.utcnow().isoformat(),
    }
    app.logger.info(f"Ran job: {result}")
    return jsonify(result), 200


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8080)