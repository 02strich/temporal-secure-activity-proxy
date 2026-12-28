# Only for lifecycle = "per-session" on Modal and OpenShell, where the workers of several proxies share
# the sandbox of a workflow. The proxies do not know each other, so this keeps track in the sandbox of
# who is in it, for the last one to end it. Each proxy runs one worker in it, under a name of its own.
# A proxy cannot tell whether there are others, so it is also used when there is only one. Usage:
#   run NAME COMMAND...   runs a worker. First writes "J" if it can, or "E" if the sandbox is ending.
#   leave NAME [created]  kills the worker NAME. Exits with 3 if nobody else is in the sandbox, which
#                         then has to be ended, because it takes no more workers.
#
# Each side first says what it is about to do and then looks at the other, so that no worker joins
# a sandbox that is being ended.
dir=/tmp/.temporal-secure-activity-proxy
action=$1
name=$2
shift 2

# Whether a directory has entries.
any() {
  for entry in "$1"/*; do
    [ -e "$entry" ] && return 0
  done
  return 1
}

# Kills every process of a session. One by one, because OpenShell refuses to signal a group, and
# again while there are any, because they can start others meanwhile.
kill_session() {
  for round in 1 2 3 4 5; do
    found=
    for process in /proc/[0-9]*; do
      { read -r stat < "$process/stat"; } 2>/dev/null || continue
      # The name of the program comes first, in parentheses, and can have spaces.
      set -- "$1" ${stat##*) }
      if [ "$5" = "$1" ] && [ "$2" != Z ]; then
        found=1
        kill -s KILL "${process#/proc/}" 2>/dev/null
      fi
    done
    [ -z "$found" ] && break
  done
}

case $action in
run)
  mkdir -p "$dir/known" "$dir/workers" "$dir/ending"
  : > "$dir/known/$name"
  echo "$$" > "$dir/workers/$name"
  # Whoever wants to end the sandbox may still see this worker and change its mind.
  tries=0
  while any "$dir/ending" && [ "$tries" -lt 5 ]; do
    sleep 1
    tries=$((tries + 1))
  done
  if any "$dir/ending"; then
    rm -f "$dir/workers/$name"
    printf E
    exit 1
  fi
  printf J
  # The worker gets its input through descriptor 3, because a shell gives a background command an
  # empty input otherwise.
  exec 3<&0
  setsid "$@" <&3 3<&- &
  worker=$!
  echo "$$ $worker" > "$dir/workers/$name"
  exec <&- 3<&-
  wait "$worker"
  code=$?
  # What is left could keep the output open.
  kill_session "$worker"
  rm -f "$dir/workers/$name"
  exit "$code"
  ;;
leave)
  # Another sandbox can have the same name by now.
  [ -e "$dir/known/$name" ] || [ "$1" = created ] || exit 0
  mkdir -p "$dir/workers" "$dir/ending"
  : > "$dir/ending/$name"
  file=$dir/workers/$name
  if [ -e "$file" ]; then
    # The shell first, so that it does not start the worker after this.
    read -r shell worker < "$file"
    [ -n "$shell" ] && kill -s KILL "$shell" 2>/dev/null
    read -r shell worker < "$file"
    [ -n "$worker" ] && kill_session "$worker"
    rm -f "$file"
  fi
  for file in "$dir/workers"/*; do
    [ -e "$file" ] || continue
    shell=
    { read -r shell worker < "$file"; } 2>/dev/null
    # A worker is gone without a trace if its proxy crashed.
    if [ -z "$shell" ] || [ -d "/proc/$shell" ]; then
      rm -f "$dir/ending/$name"
      exit 0
    fi
  done
  exit 3
  ;;
esac
