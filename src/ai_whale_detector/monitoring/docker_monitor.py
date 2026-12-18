import asyncio
import aiohttp
import json
import logging
import os

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s")
logger = logging.getLogger("docker-monitor")

N8N_WEBHOOK_URL = os.getenv("N8N_WEBHOOK_URL", "http://n8n:5678/webhook/docker-alerts")
DOCKER_SOCKET = "/var/run/docker.sock"

async def send_alert(http_session, container_name, status, exit_code):
    payload = {
        "container": container_name,
        "status": status,
        "exit_code": exit_code
    }
    # Retry up to 3 times in case n8n is restarting or initializing webhook listeners
    for attempt in range(1, 4):
        try:
            async with http_session.post(N8N_WEBHOOK_URL, json=payload, timeout=5) as resp:
                if resp.status == 200:
                    logger.info(f"Successfully sent alert for {container_name}")
                    return
                else:
                    logger.warning(f"Failed to send alert for {container_name}, status {resp.status} (attempt {attempt}/3)")
        except Exception as e:
            logger.warning(f"Error sending alert for {container_name}: {e} (attempt {attempt}/3)")
        await asyncio.sleep(2)

async def monitor_docker_events():
    conn = aiohttp.UnixConnector(path=DOCKER_SOCKET)
    async with aiohttp.ClientSession(connector=conn) as docker_session, \
               aiohttp.ClientSession() as http_session:
        # Docker Engine API /events endpoint
        # Filter for container events, specifically 'die' and 'oom'
        filters = json.dumps({"type": ["container"], "event": ["die", "oom"]})
        url = f"http://localhost/events?filters={filters}"
        
        logger.info(f"Connecting to docker socket at {DOCKER_SOCKET}")
        
        while True:
            try:
                async with docker_session.get(url, timeout=None) as response:
                    logger.info("Connected to docker events stream.")
                    async for line in response.content:
                        if line:
                            event = json.loads(line.decode('utf-8').strip())
                            
                            container_name = event.get('Actor', {}).get('Attributes', {}).get('name', 'unknown')
                            status = event.get('status', 'unknown')
                            exit_code = str(event.get('Actor', {}).get('Attributes', {}).get('exitCode', 'unknown'))
                            
                            logger.warning(f"Container event detected: {container_name} {status} with exit code {exit_code}")
                            
                            # Ignore 0 exit codes as they are clean exits (e.g. cronjobs or manual stops)
                            if exit_code != "0":
                                await send_alert(http_session, container_name, status, exit_code)
                            else:
                                logger.info(f"Ignoring clean exit of {container_name}")
            except Exception as e:
                logger.error(f"Error reading docker events: {e}. Reconnecting in 5 seconds...")
                await asyncio.sleep(5)

if __name__ == "__main__":
    asyncio.run(monitor_docker_events())
