from flask import Flask, request, jsonify
import requests
import os

from quant import live, xsmom_live

app = Flask(__name__)

TELEGRAM_TOKEN = os.getenv("TELEGRAM_TOKEN", "")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "")
ADMIN_TOKEN = os.getenv("ADMIN_TOKEN", "")

def send_telegram(message, markdown=True):
    if not TELEGRAM_TOKEN or not TELEGRAM_CHAT_ID:
        return
    url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage"
    body = {"chat_id": TELEGRAM_CHAT_ID, "text": message}
    if markdown:
        body["parse_mode"] = "Markdown"
    try:
        requests.post(url, json=body, timeout=10)
    except requests.RequestException:
        pass

@app.route("/webhook", methods=["POST"])
def webhook():
    data = request.get_json()
    if not data:
        return jsonify({"error": "no data"}), 400
    
    symbol = data.get("symbol", "?")
    timeframe = data.get("timeframe", "?")
    pattern = data.get("pattern", "?")
    direction = data.get("direction", "?")
    prz_low = data.get("prz_low", "?")
    prz_high = data.get("prz_high", "?")
    confidence = data.get("confidence", "?")
    
    emoji_map = {"Gartley": "📐", "Butterfly": "🦋", "Bat": "🦇", "Crab": "🦀"}
    emoji = emoji_map.get(pattern, "📊")
    dir_emoji = "🟢 LONG" if direction == "bullish" else "🔴 SHORT"
    
    msg = f"""{emoji} *{pattern.upper()} PATTERNİ TESPİT EDİLDİ!*
━━━━━━━━━━━━━━━━━━━━
📌 *Parite:* {symbol}
⏱ *Zaman Dilimi:* {timeframe}
📈 *Yön:* {dir_emoji}
🎯 *PRZ Kutusu:* {prz_low} - {prz_high}
🔥 *Güven:* %{confidence}
━━━━━━━━━━━━━━━━━━━━
⚠️ _Finansal tavsiye değildir._"""
    
    send_telegram(msg)
    return jsonify({"status": "ok"}), 200

@app.route("/health", methods=["GET"])
def health():
    return jsonify({"status": "running"}), 200

# ---- Yekta Quant V2 (yalnızca SANAL işlem) ----

def _admin():
    return bool(ADMIN_TOKEN) and request.headers.get("X-Admin-Token") == ADMIN_TOKEN

@app.route("/v2/status", methods=["GET"])
def v2_status():
    data = live.status()
    data["xsmom"] = xsmom_live.status()
    return jsonify(data), 200

@app.route("/v2", methods=["GET"])
def v2_page():
    return app.send_static_file("v2.html")

@app.route("/v2/<action>", methods=["POST"])
def v2_admin(action):
    if not _admin():
        return jsonify({"error": "yetkisiz"}), 403
    if action == "pause":
        events = live.set_paused(True) + xsmom_live.set_paused(True)
    elif action == "resume":
        events = live.set_paused(False) + xsmom_live.set_paused(False)
    elif action == "tick":
        events = xsmom_live.tick() + live.tick()
    else:
        return jsonify({"error": "bilinmeyen işlem"}), 404
    return jsonify({"status": "ok", "events": len(events)}), 200

live.set_notifier(lambda m: send_telegram(m, markdown=False))
if os.getenv("V2_ENABLED") == "1":
    live.start_background()

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.getenv("PORT", "5000")))
