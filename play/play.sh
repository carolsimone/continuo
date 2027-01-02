#!/bin/bash
# usage: play.sh <engine> <case>   writes play-<engine>/<case>.txt
S=$(cd "$(dirname "$0")" && pwd)
mkdir -p "$S/said"
"$S/venv-$1/bin/python" "$S/play.py" "$1" "$2" > "$S/said/$1-$2.txt" 2>&1
tail -n 1 "$S/said/$1-$2.txt" | cut -c1-300
