#!/usr/bin/env bash
# Adapted for Kascada on 2026-10-08 from Kyomi/Trakkt sign-verification.sh;
# AGPL-3.0. Source, license and modifications: scripts/README.md.
# Signs only the exact PR SHA, using the existing gh wrapper's three-line format.
set -euo pipefail
umask 077
usage() {
  echo 'Usage: scripts/sign-verification.sh PR PRIVATE_KEY_PEM [--repo OWNER/REPO] [--verified-head SHA]' >&2
  exit 2
}
fail() { echo "sign-verification: $*" >&2; exit 1; }
[[ $# -ge 2 ]] || usage
pr="$1"
private_key="$2"
shift 2
[[ "$pr" =~ ^[1-9][0-9]*$ && -n "$private_key" ]] || usage
requested_repo=''
verified_head=''
while [[ $# -gt 0 ]]; do
  case "$1" in
    --repo)
      [[ $# -ge 2 && -z "$requested_repo" && "$2" =~ ^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$ ]] || usage
      requested_repo="$2"; shift 2 ;;
    --verified-head)
      [[ $# -ge 2 && -z "$verified_head" && "$2" =~ ^[0-9a-f]{40}$ ]] || usage
      verified_head="$2"; shift 2 ;;
    *) usage ;;
  esac
done
common_dir="$(git rev-parse --path-format=absolute --git-common-dir)" || fail 'cannot resolve Git common directory.'
origin="$(git remote get-url origin)" || fail 'origin remote is required.'
case "$origin" in
  https://github.com/*) repo="${origin#https://github.com/}" ;;
  git@github.com:*) repo="${origin#git@github.com:}" ;;
  ssh://git@github.com/*) repo="${origin#ssh://git@github.com/}" ;;
  *) fail 'origin must identify a GitHub repository using HTTPS or SSH.' ;;
esac
repo="${repo%.git}"
[[ "$repo" =~ ^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$ ]] || fail 'origin does not identify an exact OWNER/REPO.'
[[ -z "$requested_repo" || "$requested_repo" == "$repo" ]] || fail '--repo does not match origin.'
read_head() {
  local row state sha extra
  row="$(gh pr view "$pr" --repo "$repo" --json state,headRefOid --jq '[.state,.headRefOid] | @tsv')" || return 1
  [[ "$row" != *$'\n'* ]] || return 1
  IFS=$'\t' read -r state sha extra <<< "$row"
  [[ "$state" == OPEN && "$sha" =~ ^[0-9a-f]{40}$ && -z "$extra" ]] || return 1
  printf '%s' "$sha"
}
head="$(read_head)" || fail 'cannot resolve a well-formed head of an open PR.'
[[ -z "$verified_head" || "$head" == "$verified_head" ]] || fail 'PR head differs from the verified head.'
# Private key and raw SHA exist only in a mode-0700 temporary directory.
scratch="$(mktemp -d)" || fail 'cannot create signing workspace.'
pending=''
cleanup() {
  rm -rf -- "$scratch"
  [[ -z "$pending" ]] || rm -f -- "$pending"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
printf '%s\n' "$private_key" > "$scratch/key.pem"
unset private_key
printf '%s' "$head" > "$scratch/head"
openssl pkeyutl -sign -rawin -inkey "$scratch/key.pem" -in "$scratch/head" -out "$scratch/signature" \
  || fail 'signing failed.'
[[ -s "$scratch/signature" ]] || fail 'signing produced no signature.'
signature="$(base64 -w 0 < "$scratch/signature")" || fail 'signature encoding failed.'
[[ -n "$signature" ]] || fail 'signature encoding produced no output.'
approvals="$common_dir/verification-approvals"
mkdir -p -- "$approvals"
pending="$(mktemp "$approvals/.pr-$pr.XXXXXXXX")" || fail 'cannot create pending approval.'
printf '%s\n%s\n%s\n' "$pr" "$head" "$signature" > "$pending"
# Re-read immediately before publication. The merge wrapper independently checks
# the live head again, covering changes after this last lookup.
current="$(read_head)" || fail 'cannot recheck the open PR before publishing.'
[[ "$current" == "$head" ]] || fail 'PR head changed during signing; verify the new head.'
mv -f -- "$pending" "$approvals/pr-$pr"
pending=''
echo "Verification approval signed for $repo PR #$pr at SHA $head"
