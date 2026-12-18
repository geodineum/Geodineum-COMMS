#!/bin/bash
# geodineum comms sender on scratch files and a throwaway ValKey (:47985): bash tests/comms-sender.sh
set -uo pipefail
HERE="$(cd "$(dirname "$0")/.." && pwd)"; C="$HERE/scripts/cli/comms-sender.sh"
D="$(mktemp -d)"; P=47985
trap 'valkey-cli -p $P -a throwaway --no-auth-warning SHUTDOWN NOSAVE >/dev/null 2>&1; rm -rf "${D:?}"' EXIT
export COMMS_SITE_SENDERS_FILE="$D/mail/site-senders" COMMS_AUTHORIZED_DOMAINS_FILE="$D/mail/authorized-domains" GEODINEUM_CREDENTIALS_DIR="$D/creds" VALKEY_PORT=$P
F="$COMMS_SITE_SENDERS_FILE"
pass=0; fail=0; ok() { pass=$((pass+1)); echo "  ok   $*"; }; bad() { fail=$((fail+1)); echo "  FAIL $*"; }
is() { [[ "$2" == "$3" ]] && ok "$1" || bad "$1: got '$2', want '$3'"; }
refused() { local want=$1 what=$2 before after out rc; shift 2; before="$(cat "$F")"; out="$("$C" "$@" 2>&1)"; rc=$?; after="$(cat "$F")"
    [[ $rc -eq $want && -n "$out" && "$before" == "$after" ]] && ok "refused: $what" || bad "$what: exit $rc, '$out'"; }

mkdir -p "$D/mail"
"$C" a_nl type guest from guests@mail.hotel.example >/dev/null 2>&1; is "no provisioned domains at all: refused" "$?" 1
[[ ! -e "$F" ]] && ok "and no file written" || bad "a refused change wrote $F"
printf 'mail.hotel.example\nstrata.hotel.example\n' > "$COMMS_AUTHORIZED_DOMAINS_FILE"
"$C" a_nl type guest from Guests@mail.hotel.example reply Desk@hotel.example >/dev/null; is "a new file" "$?/$(cat "$F")" "0/a_nl type:guest=guests@mail.hotel.example reply:guest=desk@hotel.example"
is "the new file is 0640" "$(stat -c %a "$F")" 640

printf '# senders\n\na_nl_shop  type:guest=shop@mail.hotel.example\na_nl strata.hotel.example  type:guest  type:guest=old@mail.hotel.example # the hotel\nb_nl\tb.example # kept  as it is\na_nl type:guest=older@mail.hotel.example type:staff=staff@strata.hotel.example\n' > "$F"
chmod 0600 "$F"; inode="$(stat -c %i "$F")"
"$C" a_nl type guest from guests@mail.hotel.example >/dev/null
is "a type's sender replaces every earlier one, other lines untouched" "$(cat "$F")" \
"$(printf '# senders\n\na_nl_shop  type:guest=shop@mail.hotel.example\na_nl strata.hotel.example type:guest=guests@mail.hotel.example # the hotel\nb_nl\tb.example # kept  as it is\na_nl type:staff=staff@strata.hotel.example')"
is "mode and owner kept" "$(stat -c '%a %u' "$F")" "600 $(id -u)"
[[ "$(stat -c %i "$F")" != "$inode" && -z "$(find "$D/mail" -name '.site-senders.*')" ]] && ok "replaced in one step, no leftovers" || bad "not replaced atomically"
"$C" a_nl type staff reply office@hotel.example >/dev/null
is "a reply address on its own" "$(grep -c '^a_nl strata.hotel.example type:guest=guests@mail.hotel.example reply:staff=office@hotel.example # the hotel$' "$F")" 1
is "show one type" "$("$C" a_nl type staff)" "$(printf 'a_nl:\n  type staff  reply  office@hotel.example\n  type staff  from  staff@strata.hotel.example')"
"$C" a_nl type staff remove from >/dev/null; is "remove only the sender" "$("$C" a_nl type staff | tail -n +2)" "  type staff  reply  office@hotel.example"
is "a line left empty goes" "$(grep -c '^a_nl' "$F")/$(grep -c '^a_nl_shop' "$F")" "2/1"
"$C" a_nl type staff remove >/dev/null; is "remove both" "$("$C" a_nl type staff | tail -n +2)" "  type staff  has no address of its own: the site's sender and reply address count"
"$C" a_nl type gue remove >/dev/null; "$C" a type guest remove >/dev/null; [[ "$("$C" a_nl type guest)" == *"from  guests@mail.hotel.example"* ]] && ok "a prefix of a type or a site is another" || bad "prefix removed"

refused 1 "a sender on an unprovisioned domain" a_nl type guest from x@news.hotel.example
refused 1 "a sender on the parent of a provisioned domain" a_nl type guest from x@hotel.example
for a in guests 'a b@mail.hotel.example' 'a@b@mail.hotel.example' '@mail.hotel.example' 'x@mail' 'x#y@mail.hotel.example' '.x@mail.hotel.example' $'x@mail.hotel.example\nb_nl' 'gäste@mail.hotel.example' "$(printf 'x%.0s' {1..65})@mail.hotel.example" ''; do
    refused 2 "sender '${a//$'\n'/\\n}'" a_nl type guest from "$a"; refused 2 "reply address '${a//$'\n'/\\n}'" a_nl type guest reply "$a"
done
for k in '' 'a b' 'a=b' 'a:b' 'a/b' 'a#b' 'gäst'; do refused 2 "type '$k'" a_nl type "$k" from x@mail.hotel.example; done
refused 2 "a site id with a space" 'a nl' type guest from x@mail.hotel.example
refused 2 "from twice" a_nl type guest from x@mail.hotel.example from y@mail.hotel.example
refused 2 "an unknown word" a_nl type guest to x@mail.hotel.example
refused 2 "remove of something else" a_nl type guest remove all
sed -i '/^mail/d' "$COMMS_AUTHORIZED_DOMAINS_FILE"
[[ "$("$C" a_nl type guest)" == *"NOT used: mail.hotel.example"* ]] && ok "a domain no longer provisioned is said" || bad "unprovisioned not said"

if command -v valkey-server >/dev/null; then
    mkdir -p "$D/creds" "$D/vk"; printf 'throwaway' > "$D/creds/valkey.password"
    vk() { valkey-cli -p $P -a throwaway --no-auth-warning --raw "$@"; }
    valkey-server --port $P --bind 127.0.0.1 --dir "$D/vk" --save '' --requirepass throwaway --daemonize yes --logfile "$D/vk/v.log" >/dev/null
    for _ in $(seq 50); do vk PING 2>/dev/null | grep -F PONG >/dev/null && break; sleep 0.1; done
    printf 'hotel.example\nstrata.hotel.example\n' > "$COMMS_AUTHORIZED_DOMAINS_FILE"; printf 'c_nl type:guest=guests@strata.hotel.example\n' > "$F"
    for s in c_nl hotel_example; do vk SET "{$s}:comms:config" '{"channels":{"email":{"enabled":true,"config":{"from_name":"Hotel"}}}}' >/dev/null; done
    out="$("$C" c_nl set Office@strata.hotel.example)"
    is "set writes the sender" "$(vk GET '{c_nl}:comms:config')" '{"channels":{"email":{"enabled":true,"config":{"from_name":"Hotel","from_email":"office@strata.hotel.example"}}}}'
    is "and grants a domain that is not the site's own" "$(cat "$F")" "c_nl type:guest=guests@strata.hotel.example office@strata.hotel.example"
    is "and signals the reload" "$(vk XLEN '{c_nl}:gnode:comms:production')" 1
    [[ "$out" == *"Hotel <office@strata.hotel.example>"*"type guest  from  guests@strata.hotel.example"* ]] && ok "the result shows both" || bad "output: $out"
    is "show says the same" "$("$C" c_nl | tail -n +2)" "$(tail -n 2 <<<"$out")"
    "$C" c_nl set office@strata.hotel.example >/dev/null; is "a second set adds no second grant" "$(cat "$F")" "c_nl type:guest=guests@strata.hotel.example office@strata.hotel.example"
    "$C" hotel_example set info@strata.hotel.example >/dev/null; is "the site's own domain needs no grant" "$?/$(wc -l < "$F")" "0/1"
    refused 1 "set on an unprovisioned domain" c_nl set x@news.hotel.example
else echo "  ..   no valkey-server: the site's own sender is skipped"; fi
echo "== $pass ok, $fail failed"; exit $(( fail > 0 ))
