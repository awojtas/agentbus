#!/usr/bin/env bash
# Follows the README, docs/api.md and docs/upgrading.md on a clean Linux machine, with the published
# release and real systemd user services, for the Standalone workflow (docs/releasing.md).
#
#   scripts/standalone-check.sh <step>
#
# It creates users and changes /etc, so it runs only on GitHub's own runners, which are thrown away
# afterwards. Two new users stand for two machines: "hub" runs the broker and "desk" is a
# workstation. Every command runs in a fresh login of theirs. A command the docs give goes through
# `follow`, which fails when the doc no longer gives it, so a wrong document fails here as a wrong
# command does.
set -euo pipefail

if [ "${RUNNER_ENVIRONMENT:-}" != github-hosted ]; then
	echo "$0: this changes the machine's users and services, so it runs only on GitHub's own runners" >&2
	exit 1
fi

repo=$(cd "$(dirname "$0")/.." && pwd)
state=${STANDALONE_STATE:-/tmp/standalone}
moved=$state/moved # what one machine hands the next
broker_name=agentbus-broker.test
releases=https://github.com/awojtas/agentbus/releases
install='curl -fsSL https://github.com/awojtas/agentbus/releases/latest/download/install.sh | sh'
mkdir -p "$state" "$moved"

say() { echo "== $*" >&2; }
fail() {
	echo "::error::$*" >&2
	exit 1
}

# as <user> <command>: runs command in a new login shell of user's.
as() {
	ssh -n -i "$state/key" -o BatchMode=yes -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null \
		-o LogLevel=ERROR "$1@localhost" "bash -lc $(printf %q "set -euo pipefail; $2")"
}

# documented <doc> <text> [<name>=<value>...]: prints text with each <name> filled in, once sure the
# doc has it.
documented() {
	local doc=$1 text=$2 all pair
	all=$(sed 's/^ *//' "$repo/$doc")
	[[ $all == *"$text"* ]] || fail "$doc no longer says: $text"
	for pair in "${@:3}"; do text=${text//"<${pair%%=*}>"/"${pair#*=}"}; done
	printf '%s' "$text"
}

# follow <user> <doc> <command> [<name>=<value>...]: runs a command the doc gives, as user.
follow() {
	local cmd
	cmd=$(documented "${@:2}")
	say "$1: $cmd"
	as "$1" "$cmd"
}

# wait_for <seconds> <what> <command>...: retries command until it succeeds.
wait_for() {
	local limit=$1 what=$2 end=$((SECONDS + $1))
	shift 2
	until "$@" >"$state/wait.log" 2>&1; do
		if ((SECONDS >= end)); then
			cat "$state/wait.log" >&2
			fail "not within ${limit}s: $what"
		fi
		sleep 1
	done
}

latest_release() { basename "$(curl -fsSLo /dev/null -w '%{url_effective}' "$releases/latest")"; }

# running <user> <broker|daemon>: the release the user's service is running.
running() {
	local pid
	pid=$(as "$1" "systemctl --user show --property MainPID --value agentbus-$2")
	[ "$pid" != 0 ] && sudo "/proc/$pid/exe" version | cut -d' ' -f1
}
runs() { [ "$(running "$1" "$2")" = "$3" ]; }

# --- agent sessions: alice is hub's, bob is desk's ---

user_of() { case $1 in alice) echo hub ;; bob) echo desk ;; esac; }

start_session() {
	local user
	user=$(user_of "$1")
	say "$user: start a Claude Code session in $1"
	as "$user" "mkdir -p $1 && cd $1 && rm -f session.env && { setsid nohup claude >claude.log 2>&1 </dev/null & }"
	wait_for 20 "$1's session started" as "$user" "cat $1/claude.log; test -f $1/session.env"
	wait_for 20 "agentbus status is happy in $1" agent "$1" "$(documented README.md 'agentbus status')"
	agent "$1" 'agentbus status' >&2
}

# agent <session> <command>: runs command as the session's agent does, in its folder and environment.
agent() { as "$(user_of "$1")" "cd $1 && . ./session.env && $2"; }

got() { agent "$1" "grep -qF -- $(printf %q "$2") inbox.txt"; }

messages() { # <user> <thread>
	as "$1" "agentbus thread $2 --json" |
		jq -S '[.messages[] | {id, fromTitle, toTitle, text, sent, state}]'
}
settled() { messages "$1" "$2" | jq -e 'length == 2 and all(.state == "delivered")'; }

# exchange <from> <to> <text>: sends text, answers it, and keeps the thread to look for later.
exchange() {
	local from=$1 to=$2 text=$3 out thread cmd
	cmd=$(documented README.md 'agentbus send bob "What'\''s left on the release checklist?"')
	[ "$text" = first ] || cmd="agentbus send $to \"$text\""
	[ "$text" = first ] && text="What's left on the release checklist?"
	say "$from: $cmd"
	out=$(agent "$from" "$cmd")
	echo "$out" >&2
	thread=$(tail -n 1 <<<"$out" | sed -n 's/^sent .* · thread \([^ ]*\) · .*/\1/p')
	[ -n "$thread" ] || fail "send didn't end with its thread"
	wait_for 60 "$to got: $text" got "$to" "$text"
	got "$to" "agentbus reply $thread" || fail "the message $to got doesn't give the command that answers it"
	cmd=$(documented README.md 'agentbus reply <thread> "..."' thread="$thread")
	agent "$to" "${cmd/.../Answer to: $text}" >&2
	wait_for 60 "$from got the reply" got "$from" "Answer to: $text"
	wait_for 60 "both messages show as delivered" settled hub "$thread"
	messages hub "$thread" >"$moved/thread-$thread.json"
	say "$from and $to have thread $thread"
}

# history_kept: every thread so far reads the same from both machines.
history_kept() {
	local f thread user n=0
	for f in "$moved"/thread-*.json; do
		thread=$(basename "$f" .json)
		thread=${thread#thread-}
		for user in hub desk; do
			messages "$user" "$thread" | diff "$f" - >&2 || fail "$user no longer reads thread $thread as it was"
		done
		n=$((n + 1))
	done
	say "history kept: threads read the same from both machines ($n)"
}

# --- setup's answers ---

# setup_broker [<flags>]: runs setup broker as hub, and keeps its output and the token it prints.
setup_broker() {
	local cmd
	cmd="$(documented README.md 'agentbus setup broker')${1:+ $1}"
	say "hub: $cmd"
	as hub "$cmd" | tee "$state/setup.out" >&2
	grep -o 'agentbus1\.[A-Za-z0-9_-]*' "$state/setup.out" >"$moved/token" || fail "setup broker printed no token"
}

setup_workstation() {
	local cmd
	cmd=$(documented README.md 'agentbus setup workstation <token>' token="$(cat "$moved/token")")
	# Both users are on one machine, so they can't both be listed under its name.
	documented README.md '`--host` picks another' >/dev/null
	say "desk: agentbus setup workstation <token> --host desk"
	as desk "$cmd --host desk" >&2
}

# files <user>: every file in the user's home that agentbus could have written, with its SHA-256. The
# installed binary and the PATH line its installer asked for aren't setup's.
files() {
	as "$1" "find . -type f ! -path './.cache/*' ! -path './.ssh/*' ! -path './.bash_history' \
		! -path './.*profile' ! -path ./.local/bin/agentbus ! -path './alice/*' ! -path './bob/*' ! -name 'broker-copy*.db' \
		-exec sha256sum {} + | sort -k2"
}

# --- steps ---

# machine: two clean users whose services outlive their logins, with every harness there. hub has
# settings of its own in each harness, and desk has none.
step_machine() {
	local user
	say "this machine: $(uname -srm), $(systemctl --version | head -n 1)"
	command -v sshd >/dev/null || [ -x /usr/sbin/sshd ] || sudo apt-get install -y openssh-server
	# GitHub's image gives every login the runner user's XDG folders; a clean machine doesn't.
	grep '^XDG_' /etc/environment >&2 || true
	sudo sed -i '/^XDG_/d' /etc/environment
	sudo systemctl start ssh
	(cd "$repo" && go build -o "$state/claude" ./internal/fakeclaude/claude)
	sudo install -m 755 "$state/claude" /usr/local/bin/claude
	echo "127.0.0.1 $broker_name" | sudo tee -a /etc/hosts
	ssh-keygen -q -t ed25519 -N '' -f "$state/key"
	for user in hub desk; do
		sudo useradd --create-home --shell /bin/bash "$user"
		sudo install -d -m 700 -o "$user" -g "$user" "/home/$user/.ssh"
		sudo install -m 600 -o "$user" -g "$user" "$state/key.pub" "/home/$user/.ssh/authorized_keys"
		as "$user" 'mkdir -p .claude .codex .config/opencode
			printf "{\n  \"mcpServers\": {}\n}\n" >.claude.json'
		wait_for 20 "systemd runs for $user" as "$user" 'systemctl --user show-environment'
	done
	as hub 'cat >.claude/settings.json <<END
{
  "hooks": {
    "SessionStart": [
      {
        "hooks": [
          {
            "command": "true",
            "type": "command"
          }
        ]
      }
    ]
  },
  "model": "opus"
}
END
		cp .claude/settings.json .codex/hooks.json
		printf "model = \"gpt\"\n" >.codex/config.toml'
	# GitHub's image gives new users a ~/.bash_profile, which hides ~/.profile from bash, as some
	# tools' installers do. hub keeps it, and desk is a plain Ubuntu user.
	as desk 'rm .bash_profile'
	for user in hub desk; do files "$user" >"$state/files-$user"; done
}

# install <user> [<release>]
step_install() {
	local cmd=$install
	if [ -n "${2:-}" ]; then
		cmd="${install% sh} $(documented docs/upgrading.md 'AGENTBUS_VERSION=<version>' version="$2") sh"
		documented README.md "$install" >/dev/null
		say "$1: $cmd"
		as "$1" "$cmd" | tee "$state/install.out" >&2
	else
		follow "$1" README.md "$install" | tee "$state/install.out" >&2
	fi
	# What it says to do when its folder isn't on PATH.
	cmd=$(sed -n "s/^  \(echo 'export PATH=.*\)/\1/p" "$state/install.out")
	if [ -n "$cmd" ]; then
		say "$1: $cmd"
		as "$1" "$cmd" >&2
	fi
	as "$1" 'agentbus version' | tee "$state/version" >&2
	[ "$(cut -d' ' -f1 "$state/version")" = "${2:-$(latest_release)}" ] || fail "that isn't the release asked for"
}

# older-release: the newest release a protocol minor behind the latest, the furthest apart that
# machines may run, or the one before the latest when there is none.
older_release() {
	local latest old
	latest=$(latest_release)
	old=$(cd "$repo" && go run ./scripts/compatreleases | tail -n 1)
	if [ "$old" = "$latest" ]; then
		old=$(git -C "$repo" tag --list 'v*' --sort=-v:refname | grep -E '^v[0-9.]+$' | grep -A1 -xF "$latest" | tail -n 1)
	fi
	[ -n "$old" ] && [ "$old" != "$latest" ] || fail "found no release older than $latest"
	echo "$old"
}

step_setup() {
	local old
	old=$(older_release)
	step_install hub "$old"
	step_install desk "$old"

	setup_broker "--url https://$broker_name:7300 --keep 365d"
	grep -q 'sudo loginctl enable-linger hub' "$state/setup.out" || fail "setup didn't warn that lingering is off"
	linger
	setup_workstation
	start_session alice
	start_session bob
	exchange alice bob first
	history_kept
}

linger() {
	local user cmd
	cmd=$(documented README.md "sudo loginctl enable-linger \$USER")
	for user in hub desk; do USER=$user bash -c "$cmd"; done
}

step_upgrade() {
	local latest
	latest=$(latest_release)
	step_install hub
	# "within a minute or so".
	wait_for 120 "hub's broker runs $latest" runs hub broker "$latest"
	wait_for 120 "hub's daemon runs $latest" runs hub daemon "$latest"
	history_kept
	exchange bob alice "Sent with the workstation a release behind"

	step_install desk
	wait_for 120 "desk's daemon runs $latest" runs desk daemon "$latest"
	for user in hub desk; do follow "$user" docs/upgrading.md 'agentbus setup' >&2; done
	history_kept
	exchange alice bob "Sent after the upgrade"
}

step_secret() {
	local old
	old=$(cat "$moved/token")
	documented README.md "on the broker's machine delete \`keys.pem\` in \`~/.config/agentbus/broker\`" >/dev/null
	as hub 'rm ~/.config/agentbus/broker/keys.pem'
	setup_broker
	[ "$(cat "$moved/token")" != "$old" ] || fail "the token is the same after changing the secret"
	if agent bob 'agentbus status'; then fail "the broker still takes the old secret"; fi
	setup_workstation
	wait_for 60 "bob is registered again" agent bob 'agentbus status'
	history_kept
	exchange alice bob "Sent with the new secret"
}

# keys, retention and URL are what they were: a restored broker is the same broker.
broker_unchanged() {
	as hub 'cat ~/.config/systemd/user/agentbus-broker.service' | grep -- --keep | grep -q -e 365d -e 8760h ||
		fail "the broker lost its --keep"
}

# restore_copy <file>: puts a copy in hub's home in place of the broker's database.
restore_copy() {
	follow hub docs/api.md 'systemctl --user stop agentbus-broker'
	documented docs/api.md 'delete any `broker.db-wal` and `broker.db-shm`, and put the copy in place' >/dev/null
	as hub "cd ~/.config/agentbus/broker && rm -f broker.db-wal broker.db-shm && cp ~/$1 broker.db"
	follow hub docs/api.md 'systemctl --user start agentbus-broker'
}

step_restore_here() {
	local lost
	follow hub docs/api.md 'agentbus broker backup <file>' file=broker-copy-1.db >&2
	exchange bob alice "Sent after the backup"
	lost=$(grep -l 'Sent after the backup' "$moved"/thread-*.json)
	rm "$lost"
	lost=$(basename "$lost" .json)

	restore_copy broker-copy-1.db
	wait_for 60 "alice reaches the broker" agent alice 'agentbus status'
	wait_for 60 "bob reaches the broker" agent bob 'agentbus status'
	if as hub "agentbus thread ${lost#thread-}"; then fail "the broker isn't running from the copy"; fi
	history_kept
	broker_unchanged
	exchange alice bob "Sent after restoring on the same machine"
}

# move-out: takes the broker off this machine, as "Moving the broker" says, leaving its files in
# $moved.
step_move_out() {
	# As if this machine died now, with alice and bob running: lost-machine restores it.
	follow hub docs/api.md 'agentbus broker backup <file>' file=broker-copy-died.db >&2
	as hub 'cat broker-copy-died.db' >"$moved/broker-copy-died.db"
	as hub 'agentbus list --json' | jq -er '.[] | select(.title == "alice") | .host' >"$moved/died-host"

	follow hub docs/api.md 'agentbus setup --undo' | tee "$state/undo-hub" >&2
	follow hub docs/api.md 'agentbus broker backup broker-copy.db' >&2
	as hub 'pkill -u "$USER" -x claude'
	as desk 'pkill -u "$USER" -x claude'
	as hub 'cat broker-copy.db' >"$moved/broker-copy.db"
	as hub 'cat ~/.config/agentbus/broker/keys.pem' >"$moved/keys.pem"
	as hub 'cat ~/.config/agentbus/broker-setup.json' >"$moved/broker-setup.json"
}

# undone <user>: nothing of agentbus's is running or installed as a service, and prints the files
# undo left that weren't there before setup, or that differ.
undone() {
	as "$1" '! systemctl --user list-unit-files "agentbus*" --no-legend | grep . &&
		! pgrep -u "$USER" -x agentbus' >&2 || fail "$1 still has agentbus services"
	files "$1" | { diff "$state/files-$1" - || true; } | sed -n 's/^[<>] [0-9a-f]*  //p' | sort -u
}

step_undo() {
	follow desk README.md 'agentbus setup --undo' >&2
	undone desk >"$state/left-desk"
	undone hub >"$state/left-hub"
	printf '%s\n' ./.config/agentbus/broker-setup.json ./.config/agentbus/broker/broker.db \
		./.config/agentbus/broker/keys.pem | diff - "$state/left-hub" >&2 ||
		fail "on the broker's machine, undo should leave only the messages, the secret, --keep and --url"
	grep -qF /home/hub/.config/agentbus/broker "$state/undo-hub" || fail "undo didn't print the folder it kept"
	diff /dev/null "$state/left-desk" >&2 || fail "undo should leave nothing on a workstation"
}

# put-back: the machine undone is set up again from what undo kept.
step_put_back() {
	local old
	old=$(cat "$moved/token")
	setup_broker
	[ "$(cat "$moved/token")" = "$old" ] || fail "setting up again after --undo changed the token"
	setup_workstation
	history_kept
	broker_unchanged
}

# restore-new: a clean machine takes over from what move-out left. The broker's name now points here,
# so the workstation joins with the token it already had.
step_restore_new() {
	local old block f user before
	old=$(cat "$moved/token")
	# GitHub's runners can share a name, and a new machine has its own.
	echo "127.0.1.1 new-machine" | sudo tee -a /etc/hosts >&2
	sudo hostnamectl set-hostname new-machine
	for user in hub desk; do step_install "$user"; done
	block=$(sed 's/^ *//' "$repo/docs/api.md" | sed -n '/^dir="\${XDG_CONFIG_HOME/,/^```$/p' | sed '$d')
	[ "$(wc -l <<<"$block")" -ge 5 ] || fail "docs/api.md no longer has the commands that put the files in place"
	as hub 'mkdir copied'
	for f in broker-copy.db keys.pem broker-setup.json; do
		sudo install -m 600 -o hub -g hub "$moved/$f" "/home/hub/copied/$f"
	done
	say "hub: $block"
	as hub "cd copied; $block"
	setup_broker
	[ "$(cat "$moved/token")" = "$old" ] || fail "the restored broker's token isn't the old one"
	linger
	setup_workstation
	history_kept
	broker_unchanged
	start_session alice
	start_session bob
	exchange alice bob "Sent after moving to a new machine"
	exchange bob alice "Sent to a title the old machine had too"

	# "running it again is safe and interrupts nothing".
	for user in hub desk; do
		before=$(as "$user" 'systemctl --user show --property MainPID agentbus-daemon agentbus-broker')
		follow "$user" README.md 'agentbus setup' >&2
		[ "$(as "$user" 'systemctl --user show --property MainPID agentbus-daemon agentbus-broker')" = "$before" ] ||
			fail "running setup again restarted a service of $user's"
	done
	history_kept
}

# lost-machine: the new machine's broker, restored from one that died with sessions running, lists
# the dead machine's alice beside its own until a person ends them.
step_lost_machine() {
	local died out f
	died=$(cat "$moved/died-host")
	# The threads made on this machine since aren't in the copy.
	for f in "$moved"/thread-*.json; do
		if grep -qF -e 'Sent after moving to a new machine' -e 'Sent to a title the old machine had too' "$f"; then rm "$f"; fi
	done
	sudo install -m 600 -o hub -g hub "$moved/broker-copy-died.db" /home/hub/broker-copy-died.db
	restore_copy broker-copy-died.db
	wait_for 90 "both machines report to the restored broker" reporting new-machine/alice desk/bob
	history_kept

	if out=$(agent bob 'agentbus send alice "Which alice?"' 2>&1); then fail "alice is on two machines, and a send to alice went"; fi
	echo "$out" >&2
	grep -qF "$died/alice, not heard from since 20" <<<"$out" || fail "the refusal doesn't say which machine is lost"
	agent bob "agentbus send $died/alice 'To the dead machine'" >&2

	as desk 'systemctl --user stop agentbus-daemon'
	agent alice 'agentbus send bob "To a machine that is off"' >&2

	if as hub 'agentbus broker end-host new-machine'; then fail "end-host took a machine that is reporting"; fi
	follow hub docs/api.md 'agentbus broker end-host <host>' host="$died" >&2
	as desk 'systemctl --user start agentbus-daemon'
	wait_for 90 "bob got what waited for its machine" got bob "To a machine that is off"
	wait_for 90 "bob is told why its message failed" got bob "a person has ended the sessions there"
	wait_for 60 "bob is registered again" agent bob 'agentbus status'
	exchange bob alice "Sent by title once the dead machine's sessions ended"
	history_kept
}

# reporting <host/title>...: the broker has each, from a machine it hears from.
reporting() {
	local s
	for s in "$@"; do
		as hub 'agentbus list --json' |
			jq -e --arg s "$s" 'any(.[]; .host + "/" + .title == $s and (.unheard | not))' || return
	done
}

# npm: the package, as far as setup, run by the user whose Node.js it is.
step_npm() {
	local cmd
	sudo loginctl enable-linger "$USER"
	XDG_RUNTIME_DIR=/run/user/$(id -u)
	export XDG_RUNTIME_DIR
	wait_for 20 "systemd runs for $USER" systemctl --user show-environment
	mkdir -p ~/.claude
	for cmd in 'npm install -g @grainboxlimited/agentbus' 'agentbus setup broker'; do
		cmd=$(documented README.md "$cmd")
		say "$cmd"
		bash -c "$cmd"
	done
	agentbus version
	[ "$(agentbus version | cut -d' ' -f1)" = "v$(npm view @grainboxlimited/agentbus version)" ] || fail "that isn't npm's latest"
	systemctl --user is-active agentbus-broker agentbus-daemon
	agentbus threads
	agentbus setup --undo
	! systemctl --user is-active agentbus-broker agentbus-daemon
}

# logs: what the services said, for a failed run.
step_logs() {
	sudo journalctl --no-pager -n 200 _SYSTEMD_USER_UNIT=agentbus-broker.service + _SYSTEMD_USER_UNIT=agentbus-daemon.service || true
	sudo tail -n +1 /home/hub/alice/claude.log /home/desk/bob/claude.log || true
}

step=${1:-}
shift || true
case $step in
machine | setup | upgrade | secret | restore-here | move-out | undo | put-back | restore-new | lost-machine | npm | logs)
	"step_${step//-/_}"
	;;
*) fail "usage: $0 <step>, one of those above" ;;
esac
