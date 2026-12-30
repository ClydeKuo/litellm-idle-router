"""litellm-idle-router: send new sessions to the deployment that has been idle the longest."""

from idle_router.handler import IdleRouter
from idle_router.settings import Settings

__version__ = "0.1.0"

proxy_handler_instance = IdleRouter(Settings.from_env())

__all__ = ["IdleRouter", "Settings", "proxy_handler_instance", "__version__"]
