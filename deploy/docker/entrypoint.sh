#!/bin/sh
# Entrypoint for the unified QA Agent image.
#
# ROLE selects the runtime component and its working directory. Both Python
# services share one virtualenv, so the same "uvicorn", "celery", and "python"
# executables serve every role.
set -eu

APP_VENV=/opt/venv
PATH="$APP_VENV/bin:$PATH"

ROLE=${ROLE:-}

case "$ROLE" in
    web|celery)
        PYTHONPATH=${PYTHONPATH:-/app/backend}
        cd /app/backend
        ;;
    orchestration)
        PYTHONPATH=${PYTHONPATH:-/app/orchestration_service/src}
        cd /app/orchestration_service
        ;;
    nginx)
        # Fail at startup on a broken configuration instead of serving a
        # half-configured proxy. The master process keeps running as root so it
        # can bind 80 and 8000; workers drop to www-data.
        /usr/sbin/nginx -t
        exec /usr/sbin/nginx -g 'daemon off;'
        ;;
    '')
        echo 'entrypoint: ROLE is not set; expected web, celery, orchestration, or nginx' >&2
        exit 64
        ;;
    *)
        echo "entrypoint: unknown ROLE '$ROLE'; expected web, celery, orchestration, or nginx" >&2
        exit 64
        ;;
esac

export PATH PYTHONPATH

case "$ROLE" in
    web|celery)
        token_name=AGENT_TOKEN
        platform_token=${AGENT_TOKEN:-}
        ;;
    orchestration)
        token_name=WEB_PLATFORM_TOKEN
        platform_token=${WEB_PLATFORM_TOKEN:-}
        ;;
esac

if [ -z "$platform_token" ] || [ "${#platform_token}" -gt 40 ]; then
    echo "entrypoint: $token_name must contain 1-40 characters; set AGENT_TOKEN in envs/platform-auth.env" >&2
    exit 64
fi

case "$platform_token" in
    *[[:space:]]*)
        echo "entrypoint: $token_name must not contain whitespace" >&2
        exit 64
        ;;
esac

if [ -n "${AGENT_TOKEN:-}" ] && [ -n "${WEB_PLATFORM_TOKEN:-}" ] \
    && [ "$AGENT_TOKEN" != "$WEB_PLATFORM_TOKEN" ]; then
    echo 'entrypoint: AGENT_TOKEN and WEB_PLATFORM_TOKEN must match; check envs/platform-auth.env' >&2
    exit 64
fi
unset token_name platform_token

# Only the web role owns schema changes. RUN_MIGRATIONS=0 skips the step for
# deployments that run migrations out of band.
if [ "$ROLE" = web ] && [ "${RUN_MIGRATIONS:-1}" != 0 ]; then
    echo 'entrypoint: applying Django migrations and synchronizing the platform API token' >&2
    python manage.py migrate --noinput
fi

if [ "$#" -eq 0 ]; then
    echo "entrypoint: ROLE=$ROLE requires a command" >&2
    exit 64
fi

exec "$@"
