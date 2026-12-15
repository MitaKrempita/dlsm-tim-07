# Owner: Fića. Host side of CP2 §31.2, §32.6. Only dbctl can start,
# stop or replace a node. No Docker socket or host paths in requests.
cluster_nodes="meta-1 meta-2 meta-3 storage-1 storage-2 storage-3 storage-4 storage-5"

cluster_bootstrap_available() {
	[ -f config/bootstrap.json ]
}

bootstrap_cluster_project() {
	cluster_compose --profile tests run --no-deps --rm -T \
		--env "DLSM_TESTS_RUN_ID=$test_run_id" \
		--volume "$PWD/config/bootstrap.json:/bootstrap.json:ro" \
		student-tests bootstrap-project /bootstrap.json "$1" "$cluster_case" "$cluster_seed" \
		"reports/artifacts/$cluster_seed/$test_run_id/$cluster_case/bootstrap-$transition_number.json"
}

# Destroy just the eight services of this generated test project. The
# worker, its independent model, the project network and trace survive.
fresh_cluster_fixture() {
	[ "$cluster_project" = "dlsm-${test_run_id:?}-${suffix:?}" ] || return 1
	cluster_compose stop --timeout 10 $cluster_nodes >&2 || return 1
	cluster_compose rm --force $cluster_nodes >&2 || return 1
	set -- "$1"
	for node in $cluster_nodes; do
		volume="${cluster_project}_$node-data"
		owner=$(docker volume inspect --format '{{index .Labels "com.docker.compose.project"}}' "$volume") || return 1
		[ "$owner" = "$cluster_project" ] || return 1
		set -- "$@" "$volume"
	done
	mode=$1
	shift
	docker volume rm "$@" >&2 || return 1
	create_cluster_project || return 1
	if [ "$mode" = fresh-metadata ]; then
		cluster_compose start meta-1 meta-2 meta-3 >&2
	else
		start_cluster_project bootstrap_cluster_project
	fi
}

inspect_cluster_fixture() {
	# Copy only the requested journal during the pause, and run the
	# read-only inspector on that copy. No recovery on an uncertain tail.
	cluster_compose pause "$1" >&2 || return 1
	inspect_status=0
	docker run --rm --network none --no-healthcheck \
		--mount "type=volume,source=${cluster_project}_$1-data,target=/src,readonly" \
		--entrypoint /bin/sh dlsm-standalone:local -euc '
			dir=partitions/p-$(printf "%02d" "$1")/replication
			mkdir -p "/tmp/copy/$dir"
			cp "/src/$dir/replication.log" "/tmp/copy/$dir/"
			exec dlsm inspect replication --data-dir=/tmp/copy --partition="$1"
		' sh "$2" || inspect_status=$?
	cluster_compose unpause "$1" >&2 || return 1
	return "$inspect_status"
}

cluster_transition() {
	case "$1" in
		restart) restart_cluster_project || return 1 ;;
		fresh|fresh-metadata) fresh_cluster_fixture "$1" || return 1 ;;
		"inspect storage-"[1-5]" "[0-9]|"inspect storage-"[1-5]" "1[0-5])
			target=${1#inspect }
			inspect_cluster_fixture "${target% *}" "${target#* }"
			return "$?" ;;
		*) return 1 ;;
	esac
	printf 'ok\n'
}

# Poll a numbered request and the worker together. An in-container wait
# would block host signal handling if a worker never produced a request.
serve_cluster_transitions() {
	worker="$cluster_project-tests"
	while [ "$cluster_signal" = 0 ] && kill -0 "$worker_pid" 2>/dev/null; do
		if [ "$(date +%s)" -ge "$cluster_deadline" ]; then
			return 1
		fi
		base="/tmp/$((transition_number + 1))"
		if ! action=$(docker exec "$worker" cat "$base.request" 2>/dev/null); then
			sleep 1
			continue
		fi
		[ "$cluster_signal" = 0 ] || return 1
		transition_number=$((transition_number + 1))
		echo "dbctl: $cluster_project transition $transition_number $action" >&2
		reply=$(cluster_transition "$action") || reply=failed
		printf '%s\n' "$reply" | docker exec -i "$worker" /bin/sh -euc '
			cat > "$1.reply.tmp"
			mv "$1.reply.tmp" "$1.reply"
		' sh "$base" || return 1
	done
	[ "$cluster_signal" = 0 ]
}
