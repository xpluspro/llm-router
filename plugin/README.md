# LLM Router Pi/omp plugin

This package registers the local router as an OpenAI-compatible provider for both Pi and omp.

## Install

Install or link this directory as a Pi/omp package. The manifest declares separate entry points for each host:

```sh
pi install ./plugin
omp plugin link ./plugin
```

The plugin discovers models from `GET /v1/models` and adds `X-Session-Id` from the native host session manager to every provider request. Router SSE events are consumed only for the active session, so retry and route highlights from another conversation cannot change the current status line.

## Configuration

Configuration is available through environment variables:

- `LLM_ROUTER_URL` or `LLM_ROUTER_BASE_URL`: router URL, default `http://127.0.0.1:8080`
- `LLM_ROUTER_API_KEY`: optional management API key
- `LLM_ROUTER_OFFLINE=1`: skip the event connection and make management commands no-op with a warning
- `LLM_ROUTER_AUTOSTART=1`: start `LLM_ROUTER_BINARY` when the health endpoint is unavailable
- `LLM_ROUTER_BINARY`: executable to start, default `llm-router`
- `LLM_ROUTER_CONFIG`: optional config path passed as `-config`

Autostart is opt-in. Starting the plugin never makes provider requests or fingerprint/calibration calls; model discovery and commands handle an unavailable router without failing host startup.

## Commands

The extension registers `/router` and `/router-status`, plus:

- `/router mode STRATEGY` or `/router-mode STRATEGY` sets the persistent strategy override for the active native session.

- `/router-pin MODEL CHANNEL`
- `/router-unpin MODEL`
- `/router-disable MODEL CHANNEL`
- `/router-enable MODEL CHANNEL`
- `/router-recover MODEL CHANNEL`
- `/router-probe MODEL CHANNEL`
- `/router-fingerprint MODEL CHANNEL`
- `/router-calibrate MODEL CHANNEL`

The model argument defaults to the active model. `unpin` intentionally omits `channel`; the router removes the pin for the current session and model.
