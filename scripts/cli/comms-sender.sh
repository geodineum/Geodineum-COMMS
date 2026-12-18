#!/bin/bash
# geodineum comms sender — show or change the From a site's email channel sends as, and what a message type
# of the site is sent as instead.
# The site's own: {site}:comms:config channels.email.config from_email/from_name, then settings.reload.
# A type's: the operators' /etc/geodineum/mail/site-senders, which COMMS reads for every mail (no reload) and
# no site can write. COMMS sends as a domain only when it is in authorized-domains.
set -uo pipefail
usage() {
    echo "Usage: sudo geodineum comms sender <site_id> [show | set <email> [--name <display name>]] [--env <dtap>]"
    echo "       sudo geodineum comms sender <site_id> type <message_type> [from <email>] [reply <email>]"
    echo "       sudo geodineum comms sender <site_id> type <message_type> remove [from | reply]"
    echo ""
    echo "  show  (default) the current sender, and the message types with their own"
    echo "  set   send as <email>; a domain that is not the site's own is also granted to it"
    echo "  type  mail of that type (guest, staff, ...) leaves as the from address, answers go to the reply"
    echo "        address; the display name stays the site's. Without an address: what that type has now"
    echo "A from address needs its domain provisioned first:"
    echo "        sudo bash /opt/geodineum/Geodineum/scripts/setup-mail-stack.sh <domain>"
}
SENDERS="${COMMS_SITE_SENDERS_FILE:-/etc/geodineum/mail/site-senders}"
auth="${COMMS_AUTHORIZED_DOMAINS_FILE:-/etc/geodineum/mail/authorized-domains}"
site_id="${1:-}"; [[ "$site_id" == -h || "$site_id" == --help || -z "$site_id" ]] && { usage; [[ -z "$site_id" ]] && exit 2 || exit 0; }
only() { local LC_ALL=C; [[ "$2" =~ ^[$1]{1,64}$ ]]; }  # ASCII ranges, whatever the operator's locale
only 'a-z0-9_-' "$site_id" || { echo "not a site id: $site_id" >&2; exit 2; }
shift; action=show; env_name=production; from=; name=; reply=; kind=; drop=
address() {  # <what> <value>: the address in lower case, or a refusal
    local LC_ALL=C a="${2,,}"; local box="${a%@*}"
    [[ ${#a} -le 254 && ${#box} -le 64 && "$a" =~ ^[a-z0-9_%+-]+(\.[a-z0-9_%+-]+)*@([a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z]([a-z0-9-]{0,61}[a-z0-9])?$ ]] \
        || { echo "$1 needs an email address, not '$2'" >&2; return 1; }
    printf '%s' "$a"
}
[[ $# -gt 0 && "$1" != --* ]] && { action="$1"; shift; }
if [[ "$action" == type ]]; then
    kind="${1:-}"
    only 'A-Za-z0-9_.-' "$kind" || { echo "type needs a message type: letters, digits, _ - . (guest, staff, ...)" >&2; exit 2; }
    shift; action=type-show
    if [[ "${1:-}" == remove ]]; then
        action=type-remove; drop="${2:-both}"
        [[ $# -le 2 && "$drop" =~ ^(both|from|reply)$ ]] || { usage; exit 2; }
        shift $#
    fi
    while [[ $# -gt 0 ]]; do
        case "$1" in
            from) [[ -z "$from" ]] || { usage; exit 2; }; from="$(address from "${2:-}")" || exit 2 ;;
            reply) [[ -z "$reply" ]] || { usage; exit 2; }; reply="$(address reply "${2:-}")" || exit 2 ;;
            *) usage; exit 2 ;;
        esac
        action=type-set; shift 2
    done
else
    [[ "$action" == set && $# -gt 0 && "$1" != --* ]] && { from="$1"; shift; }
    while [[ $# -gt 0 ]]; do case "$1" in --env) env_name="${2:-}"; shift; shift || true ;; --name) name="${2:-}"; shift; shift || true ;; *) usage; exit 2 ;; esac; done
fi
case "$action" in
    show|type-*) ;;
    set) from="$(address set "$from")" || exit 2
         [[ "$name" != *[$'\r\n']* ]] || { echo "--name must be one line" >&2; exit 2; } ;;
    *) usage; exit 2 ;;
esac
dir="$(dirname "$SENDERS")"
if [[ -e "$SENDERS" && ! -r "$SENDERS" ]] || [[ ! -e "$SENDERS" && -e "$dir" && ! -x "$dir" ]]; then
    echo "cannot read $SENDERS — run with sudo" >&2; exit 1
fi

provisioned() { grep -qixF -- "${1##*@}" "$auth" 2>/dev/null; }
must_be_provisioned() {
    provisioned "$1" && return 0
    echo "STOP: ${1##*@} is not in $auth — COMMS would not send as $1." >&2
    echo "      Provision it first: sudo bash /opt/geodineum/Geodineum/scripts/setup-mail-stack.sh ${1##*@}" >&2
    return 1
}

# The site's words in the operators' file; every other line, the comments and the order stay as they are.
read -r -d '' words <<'PY'
import sys
path, action, site, args = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4:]
try:
    with open(path, encoding="utf-8", errors="surrogateescape", newline="") as f:
        lines = f.read().split("\n")
except FileNotFoundError:
    lines = []
if lines and not lines[-1]:
    lines.pop()
split = lambda l: l.split("#", 1)[0].split()
mine = [i for i, l in enumerate(lines) if split(l)[:1] == [site]]
have = [w for i in mine for w in split(lines[i])[1:]]
if action == "types":
    seen = []
    for w in have:
        side, _, rest = w.partition(":")
        kind, _, addr = rest.partition("=")
        if side in ("type", "reply") and addr and (side, kind) not in seen and args[0] in ("", kind):
            seen.append((side, kind))
            print(kind, "from" if side == "type" else "reply", addr)
    sys.exit(0)
if action == "granted":
    addr = args[0]
    dom, own = addr.rsplit("@", 1)[1], site.replace("_", ".")
    under = lambda base: dom == base or dom.endswith("." + base)
    grants = [w.lower().rstrip(".") for w in have if ":" not in w]
    sys.exit(0 if ("." in own and under(own)) or any(addr == g if "@" in g else under(g) for g in grants) else 1)
of = lambda w: w.split("=", 1)[0] if ":" in w else w.lower()
replaced = {of(a) for a in args}
add = args if action == "add" else []
if add and not mine:
    mine = [len(lines)]
    lines.append(site)
for i in mine:
    code, mark, comment = lines[i].partition("#")
    old = code.split()
    new = [w for w in old if of(w) not in replaced]
    if i == mine[0]:
        new += add
    if new != old:
        lines[i] = (" ".join(new) + " " + mark + comment).rstrip() if mark or len(new) > 1 else None
sys.stdout.buffer.write("".join(l + "\n" for l in lines if l is not None).encode("utf-8", "surrogateescape"))
PY
edit_senders() {  # add|remove <word>...
    local tmp verb="$1"; shift
    if [[ ! -d "$dir" ]]; then
        install -d -m 0750 -o root -g geodineum-comms "$dir" 2>/dev/null || install -d -m 0750 "$dir" || { echo "cannot create $dir — run with sudo" >&2; return 1; }
    fi
    [[ -w "$dir" ]] || { echo "cannot write $dir — run with sudo" >&2; return 1; }
    tmp="$(mktemp "$dir/.site-senders.XXXXXX")" || return 1
    if ! python3 -I -c "$words" "$SENDERS" "$verb" "$site_id" "$@" > "$tmp"; then
        rm -f "$tmp"; echo "could not edit $SENDERS" >&2; return 1
    fi
    if [[ -e "$SENDERS" ]]; then
        chown --reference="$SENDERS" "$tmp" && chmod --reference="$SENDERS" "$tmp"
    else
        chmod 0640 "$tmp" && { chgrp geodineum-comms "$tmp" 2>/dev/null || true; }
    fi && mv -f "$tmp" "$SENDERS" || { rm -f "$tmp"; echo "could not replace $SENDERS" >&2; return 1; }
}
show_types() {  # [message type]
    local k side addr any=
    while read -r k side addr; do
        any=1; [[ "$side" == from ]] && ! provisioned "$addr" && addr+="  (NOT used: ${addr##*@} is not in $auth)"
        echo "  type $k  $side  $addr"
    done < <(python3 -I -c "$words" "$SENDERS" types "$site_id" "${1:-}")
    [[ -n "$any" || -z "${1:-}" ]] || echo "  type $1  has no address of its own: the site's sender and reply address count"
}

if [[ "$action" == type-* ]]; then
    case "$action" in
        type-set) [[ -z "$from" ]] || must_be_provisioned "$from" || exit 1
                  edit_senders add ${from:+"type:$kind=$from"} ${reply:+"reply:$kind=$reply"} || exit 1 ;;
        type-remove) set --; [[ "$drop" == reply ]] || set -- "type:$kind"; [[ "$drop" == from ]] || set -- "$@" "reply:$kind"
                  [[ ! -e "$SENDERS" ]] || edit_senders remove "$@" || exit 1 ;;
    esac
    echo "$site_id:"; show_types "$kind"; exit 0
fi

cred="${GEODINEUM_CREDENTIALS_DIR:-/etc/geodineum/credentials}/valkey.password"
[[ -r "$cred" ]] || { echo "cannot read $cred — run with sudo" >&2; exit 1; }
vk() { REDISCLI_AUTH="$(<"$cred")" valkey-cli --no-auth-warning --raw -p "${VALKEY_PORT:-47445}" --user default "$@"; }
key="{${site_id}}:comms:config"
current="$(vk GET "$key")"
[[ -n "$current" ]] || { echo "no $key — configure the site's COMMS first" >&2; exit 1; }

read -r -d '' edit <<'PY'
import json, sys
cfg = json.loads(sys.stdin.read())
c = cfg.setdefault("channels", {}).setdefault("email", {"enabled": True, "config": {}}).setdefault("config", {})
if sys.argv[1] == "show":
    print("  %s <%s>" % (c.get("from_name") or "(no name)", c.get("from_email") or "(default sender)"))
    sys.exit(0)
c["from_email"] = sys.argv[2]
if sys.argv[3]:
    c["from_name"] = sys.argv[3]
print(json.dumps(cfg, separators=(",", ":")))
PY
if [[ "$action" == show ]]; then
    echo "$site_id sends as:"; printf '%s' "$current" | python3 -I -c "$edit" show || exit $?
    show_types; exit 0
fi
must_be_provisioned "$from" || exit 1
updated="$(printf '%s' "$current" | python3 -I -c "$edit" set "$from" "$name")" || { echo "could not parse $key" >&2; exit 1; }
if ! python3 -I -c "$words" "$SENDERS" granted "$site_id" "$from"; then
    edit_senders add "$from" || exit 1
    echo "granted to $site_id in $SENDERS: $from"
fi
[[ "$(vk SET "$key" "$updated")" == OK ]] || { echo "SET $key failed" >&2; exit 1; }
id="$(vk XADD "{${site_id}}:gnode:comms:${env_name}" '*' \
    id "$(cat /proc/sys/kernel/random/uuid)" type settings.reload timestamp "$(date -Iseconds)" site_id "$site_id" environment "$env_name" priority 5 \
    sender '{}' content '{}' metadata '{}' dispatch '{"channels":[],"status":"pending"}')"
[[ "$id" =~ ^[0-9]+-[0-9]+$ ]] || echo "warning: settings.reload not published ($id) — restart geodineum-comms to apply" >&2
echo "$site_id sends as:"; printf '%s' "$updated" | python3 -I -c "$edit" show
show_types
