import os
from dotenv import load_dotenv


class EnvConfig:
    def __init__(self, default_env: str = ".env", fallback_env: str = ".env.example") -> None:
        self.default_env = default_env
        self.fallback_env = fallback_env
        self.env_file: str | None = None

    def load(self) -> set[str]:
        env_file = self.default_env if os.path.exists(self.default_env) else self.fallback_env
        self.env_file = env_file
        load_dotenv(env_file, override=True)

        server_ids, key_to_server = self._extract_server_ids_and_mapping()

        global SERVER_IDS_FROM_ENV
        global CENTRAL_MONITORING_KEY_TO_SERVER_ID
        SERVER_IDS_FROM_ENV = server_ids
        CENTRAL_MONITORING_KEY_TO_SERVER_ID = key_to_server
        return server_ids

    @staticmethod
    def _extract_server_ids_and_mapping() -> tuple[set[str], dict[str, str]]:
        server_ids: set[str] = set()
        key_to_server: dict[str, str] = {}
        for key in os.environ.keys():
            if key.startswith("CENTRAL_") and key.endswith("_BUCKET_MONITORING"):
                core = key[len("CENTRAL_"):-len("_BUCKET_MONITORING")]
                if core:
                    server_ids.add(core)
                    key_to_server[key] = core
        return server_ids, key_to_server


ENV_CONFIG = EnvConfig()
SERVER_IDS_FROM_ENV: set[str] = set()
CENTRAL_MONITORING_KEY_TO_SERVER_ID: dict[str, str] = {}
