import json
import os

def build_workflow():
    workflow = {
      "name": "Docker Container Crash Alerts",
      "nodes": [],
      "connections": {}
    }

    # WEBHOOK TRIGGER
    workflow["nodes"].append({
      "parameters": {
        "httpMethod": "POST",
        "path": "docker-alerts",
        "responseMode": "onReceived",
        "options": {}
      },
      "type": "n8n-nodes-base.webhook",
      "typeVersion": 1,
      "position": [100, 100],
      "id": "webhook-docker-alerts",
      "name": "Webhook"
    })

    # FORMAT CODE
    workflow["nodes"].append({
      "parameters": {
        "jsCode": """const payload = $input.first().json.body || $input.first().json;
if (!payload) return [];

const container = payload.container || "Unknown Container";
const exitCode = payload.exit_code || "Unknown";
const status = payload.status || "die";
const error = payload.error || "Container exited unexpectedly.";

const utcTime = new Date().toISOString().replace('T', ' ').substring(0, 19) + ' UTC';

let title = "🚨 CRITICAL ALERT: Container Crash";
if (status === "oom") {
  title = "💀 OUT OF MEMORY: Container Crash";
}

let text = `*${title}*\\n\\n`;
text += `📦 *Container:* \`${container}\`\\n`;
text += `⏰ *Time:* ${utcTime}\\n`;
text += `🛑 *Status:* ${status}\\n`;
text += `💥 *Exit Code:* ${exitCode}\\n\\n`;
text += `_Docker Engine is attempting an automatic restart._\\n`;
text += `\\n_🤖 ai_whale_detector monitoring_`;

return [{ json: { formatted_text: text } }];"""
      },
      "type": "n8n-nodes-base.code",
      "typeVersion": 2,
      "position": [300, 100],
      "id": "format-docker-msg",
      "name": "Format Alert Message"
    })

    # TELEGRAM SEND
    telegram_fields = {
      "parse_mode": "Markdown"
    }
    thread_id = os.getenv("TELEGRAM_THREAD_ID", "").strip()
    if thread_id:
      telegram_fields["message_thread_id"] = int(thread_id)

    workflow["nodes"].append({
      "parameters": {
        "chatId": os.getenv("TELEGRAM_CHAT_ID", "YOUR_TELEGRAM_CHAT_ID"),
        "text": "={{ $json.formatted_text }}",
        "additionalFields": telegram_fields
      },
      "type": "n8n-nodes-base.telegram",
      "typeVersion": 1,
      "position": [500, 100],
      "id": "telegram-docker-send",
      "name": "Send Telegram Alert"
    })

    # CONNECTIONS
    workflow["connections"]["Webhook"] = {
      "main": [
        [{"node": "Format Alert Message", "type": "main", "index": 0}]
      ]
    }
    workflow["connections"]["Format Alert Message"] = {
      "main": [
        [{"node": "Send Telegram Alert", "type": "main", "index": 0}]
      ]
    }

    out_path = os.path.join(os.path.dirname(__file__), "..", "n8n_docker_alerts_workflow.json")
    with open(out_path, "w") as f:
        json.dump(workflow, f, indent=2)
    print(f"Workflow saved to {out_path}")

if __name__ == "__main__":
    build_workflow()
