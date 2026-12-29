LIVE_COMPOSE := docker compose --project-name uvibe-youtube-live -f compose.yaml -f compose.youtube.yaml -f compose.youtube-live.yaml --profile processing

define LIVE_IMAGE_PLAN
import json
import sys

for service in json.load(sys.stdin)["services"].values():
    if "build" in service:
        print(service["build"].get("target", "runtime"), service["image"])
endef
export LIVE_IMAGE_PLAN

.PHONY: dev stop

dev:
	$(LIVE_COMPOSE) config --quiet
	@set -eu; \
	images=$$($(LIVE_COMPOSE) config --format json | python3 -c "$$LIVE_IMAGE_PLAN"); \
	printf '%s\n' "$$images" | while read -r target image; do \
		if ! docker image inspect "$$image" >/dev/null 2>&1; then \
			docker buildx build --load --target "$$target" --tag "$$image" .; \
		fi; \
	done
	$(LIVE_COMPOSE) up --no-build -d --wait db
	$(LIVE_COMPOSE) run --rm --no-deps --pull never provision /app/.venv/bin/python -m uvibe.bootstrap.migrate provision --if-uninitialized
	$(LIVE_COMPOSE) run --rm --no-deps --pull never migrate
	$(LIVE_COMPOSE) up --no-build --pull never -d --wait api worker maintenance

stop:
	$(LIVE_COMPOSE) stop
