import os
import ssl
import time
import logging
import threading
from typing import Callable, Optional

try:
    import paho.mqtt.client as mqtt
except Exception as e:
    mqtt = None
    logging.error("paho-mqtt not installed. Please add it to requirements.txt")


class MQTTClient:
    """Thin wrapper around paho-mqtt for simple init, publish, and subscribe."""

    def __init__(
        self,
        host: Optional[str] = None,
        port: Optional[int] = None,
        username: Optional[str] = None,
        password: Optional[str] = None,
        client_id: Optional[str] = None,
        use_tls: bool = False,
        keepalive: int = 60,
    ) -> None:
        if mqtt is None:
            raise RuntimeError("paho-mqtt is required for MQTTClient")

        self.host = host or os.getenv("MQTT_HOST", "localhost")
        self.port = int(port or os.getenv("MQTT_PORT", "1883"))
        self.username = username or os.getenv("MQTT_USER", "pod_0001")
        self.password = password or os.getenv("MQTT_PASS", "pod_0001")
        self.keepalive = keepalive
        self.use_tls = use_tls or (os.getenv("MQTT_TLS", "false").lower() in ("1", "true", "yes", "y"))

        self.client = mqtt.Client(client_id=client_id or os.getenv("MQTT_CLIENT_ID", "regenesis-sync"))
        if self.username:
            self.client.username_pw_set(self.username, self.password or "")

        if self.use_tls:
            # Basic TLS with system CAs
            self.client.tls_set(cert_reqs=ssl.CERT_REQUIRED)
            self.client.tls_insecure_set(False)

        self._on_message_user: Optional[Callable[[str, bytes], None]] = None
        self._connected_event = threading.Event()
        self._stop_flag = False

        # Bind callbacks
        self.client.on_connect = self._on_connect
        self.client.on_disconnect = self._on_disconnect
        self.client.on_message = self._on_message

    # Public API
    def connect(self, timeout: int = 10) -> bool:
        """Connect to MQTT broker with basic retry and wait for connection."""
        retries = 3
        last_exc = None
        for attempt in range(retries):
            try:
                self.client.connect(self.host, self.port, keepalive=self.keepalive)
                self.client.loop_start()
                if self._connected_event.wait(timeout):
                    logging.info(f"[MQTT] Connected to {self.host}:{self.port}")
                    return True
            except Exception as e:
                last_exc = e
                logging.warning(f"[MQTT] Connect attempt {attempt+1}/{retries} failed: {e}")
                time.sleep(1 * (2 ** attempt))
        logging.error(f"[MQTT] Failed to connect to {self.host}:{self.port}: {last_exc}")
        return False

    def disconnect(self) -> None:
        try:
            self._stop_flag = True
            self.client.loop_stop()
            self.client.disconnect()
            logging.info("[MQTT] Disconnected")
        except Exception:
            pass

    def publish(self, topic: str, payload: str | bytes, qos: int = 0, retain: bool = False) -> bool:
        try:
            result = self.client.publish(topic, payload=payload, qos=qos, retain=retain)
            result.wait_for_publish(timeout=5)
            if result.rc == mqtt.MQTT_ERR_SUCCESS:
                logging.debug(f"[MQTT] Published to {topic} (qos={qos}, retain={retain})")
                return True
            logging.warning(f"[MQTT] Publish rc={result.rc} for topic {topic}")
            return False
        except Exception as e:
            logging.error(f"[MQTT] Publish error for {topic}: {e}")
            return False

    def subscribe(self, topic: str, qos: int = 0, on_message: Optional[Callable[[str, bytes], None]] = None) -> bool:
        """Subscribe to topic and optionally set per-client on_message callback (topic, payload)."""
        try:
            self._on_message_user = on_message
            self.client.subscribe(topic, qos=qos)
            logging.info(f"[MQTT] Subscribed to {topic} (qos={qos})")
            return True
        except Exception as e:
            logging.error(f"[MQTT] Subscribe error for {topic}: {e}")
            return False

    # Internal callbacks
    def _on_connect(self, client, userdata, flags, rc):
        if rc == 0:
            self._connected_event.set()
        else:
            logging.warning(f"[MQTT] on_connect rc={rc}")

    def _on_disconnect(self, client, userdata, rc):
        self._connected_event.clear()
        if self._stop_flag:
            return
        # Auto-reconnect
        logging.warning(f"[MQTT] Disconnected (rc={rc}), trying to reconnect...")
        try:
            self.client.reconnect()
        except Exception as e:
            logging.error(f"[MQTT] Reconnect failed: {e}")

    def _on_message(self, client, userdata, msg):
        try:
            if self._on_message_user:
                self._on_message_user(msg.topic, msg.payload)
            else:
                logging.debug(f"[MQTT] Message on {msg.topic}: {msg.payload[:128]}")
        except Exception as e:
            logging.error(f"[MQTT] on_message handler error: {e}")


