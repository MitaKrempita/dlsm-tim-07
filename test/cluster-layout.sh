#!/bin/sh
# Owner: Fića. Check CP2 §3 isolation without requiring a live bootstrap.
# Run after ./dbctl build. Only this test's fresh project is removed.
set -eu
cd "$(dirname "$0")/.."
unset COMPOSE_PROJECT_NAME COMPOSE_FILE COMPOSE_PROFILES
suffix=$(od -An -N8 -tx1 /dev/urandom | tr -d ' \n')
[ "${#suffix}" = 16 ]
. ./test/cluster-run.sh
first="dlsm-layout-$suffix-first"
second="dlsm-layout-$suffix-second"
worker_active=no
cleanup_layout() {
	status=$?
	for cluster_project in "$first" "$second"; do
		cleanup_cluster_project || status=1
	done
	exit "$status"
}
trap cleanup_layout EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

cluster_project=$first
services=$(cluster_compose config --services | LC_ALL=C sort)
expected=$(printf '%s\n' meta-1 meta-2 meta-3 storage-1 storage-2 storage-3 storage-4 storage-5)
if [ "$services" != "$expected" ]; then
	echo "unexpected cluster services: $services" >&2
	exit 1
fi
verify_project() {
	create_cluster_project
	set --
	for node in $services; do
		container=$(cluster_compose ps --all --quiet "$node")
		# Exactly one volume at the data root, unique per project and per
		# node. No extra mounts, published ports, automatic restart or socket.
		data=$(docker inspect --format '{{range .Mounts}}{{.Type}}:{{.Name}}:{{.Destination}}:{{.RW}}{{end}}' "$container")
		policy=$(docker inspect --format '{{.HostConfig.RestartPolicy.Name}}' "$container")
		ports=$(docker inspect --format '{{len .HostConfig.PortBindings}}' "$container")
		args=$(docker inspect --format '{{join .Config.Cmd " "}}' "$container")
		case "$node" in
			meta-*) cmd=meta ;;
			storage-*) cmd='serve --cluster' ;;
		esac
		if [ "$data" != "volume:${cluster_project}_$node-data:/var/lib/dlsm:true" ] ||
			[ "$ports" != 0 ] || { [ -n "$policy" ] && [ "$policy" != no ]; }; then
			echo "$node: unexpected mounts, ports or restart policy: $data $ports $policy" >&2
			exit 1
		fi
		[ "$args" = "$cmd --node-id=$node --data-dir=/var/lib/dlsm --config=/etc/dlsm/cluster.json" ] || {
			echo "$node: unexpected command $args" >&2
			exit 1
		}
		net=$(docker inspect --format '{{range $name, $_ := .NetworkSettings.Networks}}{{$name}}{{end}}' "$container")
		[ "$net" = "${cluster_project}_default" ] || exit 1
		set -- "$@" --mount "type=volume,source=${cluster_project}_$node-data,target=/nodes/$node"
	done
	# Writing one marker per volume also catches aliasing within a project.
	docker run --rm --network none --no-healthcheck "$@" --entrypoint /bin/sh dlsm-standalone:local -euc '
		for dir in /nodes/*; do
			[ -z "$(ls -A "$dir")" ]
			echo "$1" > "$dir/project"
		done
	' sh "$cluster_project"
	echo "$cluster_project: eight isolated cluster services and volumes verified"
}

verify_project
cluster_project=$second
verify_project
cleanup_cluster_project
cleanup_cluster_project
docker network inspect "${first}_default" >/dev/null
docker run --rm --network none --no-healthcheck \
	--mount "type=volume,source=${first}_storage-1-data,target=/node,readonly" \
	--entrypoint /bin/sh dlsm-standalone:local -euc '[ "$(cat /node/project)" = "$1" ]' sh "$first"
echo "second project removed, first project intact"

# A real worker survives replacement of the eight volumes. The protocol
# probe has no database and cannot produce a graded result. Skip only the
# database start after create, so all eight new volumes must be empty.
test_run_id="layout-$suffix"
suffix=first
cluster_project=$first
start_cluster_project() { :; }
cluster_signal=0
transition_number=0
cluster_deadline=$(($(date +%s) + 60))
worker_active=yes
cluster_compose --profile tests run --rm --no-deps -T --name "$cluster_project-tests" \
	--entrypoint /bin/sh student-tests -euc '
		echo fresh > /tmp/one
		mv /tmp/one /tmp/1.request
		while [ ! -f /tmp/1.reply ]; do sleep 1; done
		[ "$(cat /tmp/1.reply)" = ok ]
		echo unknown > /tmp/two
		mv /tmp/two /tmp/2.request
		while [ ! -f /tmp/2.reply ]; do sleep 1; done
		[ "$(cat /tmp/2.reply)" = failed ]
	' &
worker_pid=$!
serve_cluster_transitions
wait "$worker_pid"
worker_active=no
[ "$transition_number" = 2 ]
verify_project
echo "worker survived volume replacement and invalid request was rejected"
