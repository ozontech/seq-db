#!/bin/sh
# Runs a seq-db CLI tool (cmd/replay, cmd/fraction) with --config pointing to
# the config file of the seq-db process running in the same container.
#
# The seq-db process is found by scanning /proc; the value of its --config
# flag (or the flag default "config.yaml" resolved against the process working
# directory) is appended to the command arguments unless the command already
# passes --config itself. Without a running seq-db the command runs as-is and
# the tool falls back to its defaults.

set -eu

if [ "$#" -eq 0 ]; then
	echo "usage: $0 <command> [args...]" >&2
	exit 2
fi

# Resolve a bare command name against the directory holding this script,
# the tools live next to it in the container image.
cmd=$1
if [ "${cmd#*/}" = "$cmd" ] && ! command -v "$cmd" >/dev/null 2>&1; then
	selfdir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
	if [ -x "$selfdir/$cmd" ]; then
		shift
		set -- "$selfdir/$cmd" "$@"
	fi
fi

for arg in "$@"; do
	case "$arg" in
	--config | --config=*)
		exec "$@"
		;;
	esac
done

proc=${SEQDB_PROC_DIR:-/proc}

config=$(
	for cmdline in "$proc"/[0-9]*/cmdline; do
		[ -r "$cmdline" ] || continue
		pid=${cmdline#"$proc"/}
		pid=${pid%/cmdline}
		set -- $(tr '\0' '\n' <"$cmdline" 2>/dev/null)
		[ "$#" -gt 0 ] || continue
		name=${1##*/}
		if [ "$name" != seq-db ]; then
			continue
		fi
		prev=
		for a in "$@"; do
			suffix=${a#--config=}
			if [ "$prev" = --config ]; then
				echo "$a"
				break 2
			fi
			if [ "$suffix" != "$a" ]; then
				echo "$suffix"
				break 2
			fi
			prev=$a
		done
		cwd=$(readlink "$proc/$pid/cwd" 2>/dev/null || true)
		echo "${cwd:+$cwd/}config.yaml"
		break
	done
)

if [ -n "$config" ] && [ -r "$config" ]; then
	echo "using seq-db config: $config" >&2
	exec "$@" --config "$config"
fi

echo "no running seq-db found, falling back to tool defaults" >&2
exec "$@"
