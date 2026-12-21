#!/usr/bin/env bash
set -euo pipefail

# This is used to send back to retry annotation matching a given pattern.
# The pattern can be the error message, annotation id or anything in rety
#
# It writes one entry per annotation from giveup to retry (two would make triage
# give up again before the rerun) and removes all matching entries from giveup

giveup=$1
retry=$2
pattern=$3

grep "$pattern" "$giveup" | awk -F'\t' '!seen[$1]++' >> "$retry"
cp "$giveup" "$giveup.tmp"
grep -v "$pattern" "$giveup.tmp" > "$giveup"
rm "$giveup.tmp"
