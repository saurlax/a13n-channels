"""Exercise the installed distribution, never a sys.path-injected source tree."""

from importlib import metadata, resources

from a13n_service.app_definitions import discover_apps
from a13n_service.app_plugin_runtime import app_webhook_routers


def test_entry_point_discovery_and_packaged_frontend():
    installed = metadata.distribution("a13n-channels")
    discovered = next(item for item in discover_apps() if item.app_id == "saurlax.channels")
    assert discovered.distribution == installed.name
    assert discovered.version == installed.version
    (router,) = app_webhook_routers((discovered,))
    webhook = router.routes[0]
    assert webhook.path == "/api/v1/app-webhooks/saurlax.channels/github-app/{channel_id}"
    assert webhook.methods == {"POST"}
    frontend = discovered.definition.frontend
    assert frontend is not None and frontend.bridge == 1
    root = resources.files(frontend.package).joinpath(frontend.directory)
    script = root.joinpath(frontend.entry).read_text(encoding="utf-8")
    assert "@a13n/console" in script
    assert "createRoot" not in script and "react/jsx-runtime" not in script
    assert "/conversations/messages?" in script and "Load earlier messages" in script
    assert "webhook_secret" in script and "Webhook configured" in script
    assert "/api/v1/app-webhooks/saurlax.channels/github-app/" in script
    css = root.joinpath("index.css").read_text(encoding="utf-8")
    assert ".a13n-chat-bubble" in css and ".a13n-channel-webhook-actions" in css
