"""Exercise the installed distribution, never a sys.path-injected source tree."""

from importlib import metadata, resources

from a13n_service.app_definitions import discover_apps


def test_entry_point_discovery_and_packaged_frontend():
    installed = metadata.distribution("a13n-channels")
    discovered = next(item for item in discover_apps() if item.app_id == "saurlax.channels")
    assert discovered.distribution == installed.name
    assert discovered.version == installed.version
    frontend = discovered.definition.frontend
    assert frontend is not None and frontend.bridge == 1
    root = resources.files(frontend.package).joinpath(frontend.directory)
    script = root.joinpath(frontend.entry).read_text(encoding="utf-8")
    assert "@a13n/console" in script
    assert "createRoot" not in script and "react/jsx-runtime" not in script
    assert "/conversations/messages?" in script and "Load earlier messages" in script
    assert ".a13n-chat-bubble" in root.joinpath("index.css").read_text(encoding="utf-8")
