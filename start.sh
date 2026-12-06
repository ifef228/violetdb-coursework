#!/bin/sh

project_dir="$(CDPATH= cd "$(dirname "$0")" && pwd)" || exit 1
cd "$project_dir" || exit 1
panel_url="http://127.0.0.1:8000/"

panel_ready() {
    [ "$(curl --noproxy '*' -fsS --max-time 1 "${panel_url}api/health" 2>/dev/null)" = '{"app":"violetdb-sim"}' ]
}

if panel_ready; then
    printf '%s\n' "$panel_url"
    if command -v open >/dev/null 2>&1; then
        open "$panel_url"
    fi
    exit 0
fi

if [ ! -x .venv/bin/python ]; then
    printf '%s\n' 'Подготовьте Python и зависимости по разделу «Запуск» в README.md.' >&2
    exit 1
fi

if command -v open >/dev/null 2>&1; then
    launcher_pid=$$
    (
        attempt=0
        while [ "$attempt" -lt 60 ] && kill -0 "$launcher_pid" 2>/dev/null; do
            if panel_ready; then
                open "$panel_url"
                exit
            fi
            attempt=$((attempt + 1))
            sleep 0.2
        done
    ) &
fi

exec .venv/bin/python -m violetdb_sim serve
