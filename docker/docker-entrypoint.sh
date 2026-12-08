#!/bin/sh
set -eu

if [ "${1:-}" = backup ]; then
    exec /usr/local/bin/wodenbase "$@"
fi

default_config=/etc/wodenbase/wodenbase.cnf
has_explicit_config=false

for argument in "$@"; do
    case "$argument" in
        --config | --config=*)
            has_explicit_config=true
            break
            ;;
    esac
done

if [ "$has_explicit_config" = false ] && [ -f "$default_config" ]; then
    set -- --config "$default_config" "$@"
fi

exec /usr/local/bin/wodenbase "$@"
