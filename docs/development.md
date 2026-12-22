# Develop Channels

See the [README](../README.md#build-and-install) for prerequisites and installation.

## Build and test

`make setup` installs the plugin editable after building its frontend. To reuse a compatible source checkout, run `make setup HOST_SOURCE=/absolute/path/to/agent-foundation`. The checkout must match `.service-ref`; its own virtual environment is left unchanged. `make verify` builds the frontend, wheel and sdist, checks Python code, installs the wheel and tests real entry-point discovery and packaged assets. Run `make setup` again to return to editable development after `make verify`.

| Command                                                   | Purpose                                                                 |
| --------------------------------------------------------- | ----------------------------------------------------------------------- |
| `make frontend`                                           | Build frontend assets into `src/a13n_channels/static/` |
| `make dev`                                                | Watch frontend source and rebuild the host-mounted bundle               |
| `make build`                                              | Create wheel and sdist in `dist/`                                       |
| `make check`                                              | Check Python formatting and lint                                        |
| `make test`                                               | Test the installed plugin                                               |
| `make install HOST_PYTHON=/path/to/host/.venv/bin/python` | Build and install into a compatible Service environment                 |

Persistence tests use a disposable PostgreSQL database and the packaged App migrations. Set `A13N_DATABASE__URL` to a local PostgreSQL URL with permission to create databases. The default is `postgresql+psycopg:///postgres`.

## Build a deployment image

Run `make build` from the revision you want to deploy. Use the resulting wheel and the pinned Service 1.2.0 image to build an image for all Service roles. Copy the chosen wheel to an isolated image build context as its original filename and add this Dockerfile beside it.

```dockerfile
FROM ghcr.io/converge-ai-labs/a13n-service:1.2.0
USER root
COPY --from=ghcr.io/astral-sh/uv:0.11 /uv /usr/local/bin/uv
COPY a13n_channels-*.whl /tmp/channels/
RUN printf 'a13n-service==1.2.0\n' > /tmp/channels/constraints.txt \
    && uv pip install --python /app/.venv/bin/python --constraint /tmp/channels/constraints.txt /tmp/channels/*.whl \
    && rm -r /tmp/channels
USER app
```

Build with `docker build -t a13n-service-channels:<revision> .` and follow the [distributed upgrade steps](distributed-deployment.md) for the App schema and role rollout.

## Develop the Console frontend

For live frontend development, install this project editable into the prepared host environment with `uv pip install --python /path/to/host/.venv/bin/python -e .`, run `make dev` here, and reload the App page after each build. `make dev` emits the real host-mounted bundle; it does not run a separate React application. Restart Service after Python changes, installation or upgrades. Service versions its frontend URLs by the installed Python distribution version. The Makefile installs the wheel produced by the current build even when older artifacts remain in `dist/`.

## Release

The [Build and Publish workflow](../.github/workflows/publish.yml) builds a source distribution, builds the wheel from it, and tests the installed wheel on branch pushes, pull requests, and releases.

The Python distribution version comes from Git. Use a checkout with full history and tags to build from Git. An untagged commit produces a development version, and a source distribution records its resolved version so it can be rebuilt without Git.

Publish a GitHub Release with a `vX.Y.Z` tag on the commit you want to release. The workflow checks the installed wheel version against the tag before uploading the distributions to [PyPI](https://pypi.org/project/a13n-channels/) through Trusted Publishing. The PyPI publisher uses owner `saurlax`, repository `a13n-channels`, workflow `publish.yml`, and GitHub environment `pypi`.

## Source map

| Path | Owns |
| --- | --- |
| [`src/a13n_channels/`](../src/a13n_channels/) | App APIs, delivery routes, and Agent tools |
| [`src/a13n_channels/channels/`](../src/a13n_channels/channels/) | Channel adapters |
| [`frontend/`](../frontend/) | Console pages and [channel icons](../frontend/src/icons/NOTICE.md) |
| [`pyproject.toml`](../pyproject.toml) | Entry points and package assets |

See [AGENTS.md](../AGENTS.md) for project boundaries and Conventional Commit guidance.
