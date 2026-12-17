# Owner: Fića. Sourced by dbctl. Only this host script talks to Docker.
# Selection and aggregation run offline. The worker joins exactly one
# project, and writes its result to the reports bind mount before teardown.
. ./test/cluster-lifecycle.sh

cluster_control() {
	docker run --rm --network none \
		--mount "type=bind,source=$PWD/reports,target=/work/reports" \
		--env "DLSM_TESTS_RUN_ID=$test_run_id" \
		--env "DLSM_TESTS_STAGE=$cluster_stage" \
		--env "DLSM_TESTS_OUTCOMES=$cluster_outcomes" \
		dlsm-student-tests:local "$@"
}

cluster_compose() {
	docker compose -p "${cluster_project:?}" --profile cluster "$@"
}

create_cluster_project() {
	cluster_compose create --no-build --pull never >&2
}

# CP2 §9.3. The bootstrap client must verify the committed revision and
# digest, honoring the remaining seconds passed to it. No fallback map.
cluster_remaining() {
	remaining=$((ready_by - $(date +%s)))
	if [ "$remaining" -le 0 ]; then
		echo "dbctl: $cluster_project readiness deadline exceeded" >&2
		return 1
	fi
}

start_cluster_project() {
	ready_by=$(($(date +%s) + 45))
	if [ "$ready_by" -gt "$cluster_deadline" ]; then ready_by=$cluster_deadline; fi
	cluster_remaining || return 1
	cluster_compose start meta-1 meta-2 meta-3 >&2 || return 1
	if [ "$#" -gt 0 ]; then
		cluster_remaining || return 1
		"$@" "$remaining" >&2 || return 1
	fi
	cluster_remaining || return 1
	cluster_compose start --wait --wait-timeout "$remaining" $cluster_nodes >&2 || return 1
	cluster_remaining
}

# Only after the caller has verified full convergence (§31.2). A Docker
# stop that escalated to SIGKILL is not evidence of a clean restart.
restart_cluster_project() {
	cluster_compose stop --timeout 10 $cluster_nodes >&2 || return 1
	stopped=$(cluster_compose ps --all --quiet $cluster_nodes) || return 1
	set -- $stopped
	[ "$#" = 8 ] || return 1
	states=$(docker inspect --format '{{.State.Status}}:{{.State.ExitCode}}' "$@") || return 1
	set -- $states
	[ "$#" = 8 ] || return 1
	for state do
		if [ "$state" != exited:0 ]; then
			echo "dbctl: $cluster_project did not stop cleanly ($state)" >&2
			return 1
		fi
	done
	# Start the existing containers over the same eight volumes, without
	# resubmitting bootstrap.
	start_cluster_project
}

cluster_worker() {
	docker compose -p "$cluster_project" --profile cluster --profile tests run --no-deps --rm -T \
		--name "$cluster_project-tests" \
		--env "DLSM_TESTS_RUN_ID=$test_run_id" \
		--env "DLSM_TESTS_STAGE=$cluster_case" \
		--env "DLSM_TESTS_PROJECT=$cluster_project" \
		--env "DLSM_TESTS_DEADLINE=$cluster_deadline" \
		--volume "$test_volume:/var/lib/dlsm-tests" \
		"$@"
}

cleanup_cluster_project() {
	[ -n "$cluster_project" ] || return 0
	if [ "$worker_active" = yes ]; then
		docker container stop --timeout 10 "$cluster_project-tests" >/dev/null 2>&1 || true
		docker container rm --force "$cluster_project-tests" >/dev/null 2>&1 || true
	fi
	if [ "${cluster_case:-}" = CP2-RTE-006 ]; then
		cleanup_layout_fixture || return 1
	fi
	cluster_compose --profile tests down --volumes --timeout 10 >&2 || return 1
	cluster_project=
	worker_active=no
}

# Preserve signal exit codes. A failed teardown must also fail the report.
finish_cluster_tests() {
	trap - EXIT
	trap '' INT TERM
	if ! cleanup_cluster_project; then
		echo "dbctl: cleanup failed for $cluster_project" >&2
		if [ "$worker_status" != cleanup ]; then
			cluster_outcomes="$cluster_outcomes $cluster_case=cleanup"
		fi
		if [ "$test_status" = 0 ]; then test_status=1; fi
	fi
	if [ "$work_created" = yes ] && ! docker volume rm "$test_volume" >/dev/null; then
		if [ "$test_status" = 0 ]; then test_status=1; fi
	fi
	cluster_stage=merge
	merge_status=0
	cluster_control "$@" || merge_status=$?
	if [ "$test_status" = 0 ]; then test_status=$merge_status; fi
	exit "$test_status"
}

# Invoke with the unchanged script arguments. dash restores the script's
# positional parameters before EXIT, while other shells keep the function's.
run_cluster_tests() {
	compose --profile tests --profile standalone build student-tests standalone >&2
	cluster_stage=plan
	cluster_outcomes=
	selection=$(cluster_control "$@") || exit "$?"
	case "$selection" in
		"run "*) selection=${selection#run } ;;
		"") return 0 ;;
		*) printf '%s\n' "$selection"; return 0 ;; # --list
	esac
	cluster_deadline=${selection%% *}
	selection=${selection#* }
	cluster_seed=${selection%% *}
	cluster_project=
	worker_active=no
	work_created=no
	trap 'test_status=$?; finish_cluster_tests "$@"' EXIT
	# A signal may arrive inside cluster_compose. Return to this function
	# before exiting so the EXIT handler receives the original suite args.
	cluster_signal=0
	trap 'cluster_signal=130' INT
	trap 'cluster_signal=143' TERM
	docker volume create --label "dlsm.test-run=$test_run_id" "$test_volume" >/dev/null
	work_created=yes
	# The Go registry has already checked and deduplicated these IDs.
	for cluster_case in ${selection#* }; do
		if [ "$cluster_signal" != 0 ]; then exit "$cluster_signal"; fi
		if [ "$(date +%s)" -ge "$cluster_deadline" ]; then
			cluster_outcomes="$cluster_outcomes $cluster_case=timeout"
			continue
		fi
		suffix=$(printf '%s' "$cluster_case" | LC_ALL=C tr '[:upper:]' '[:lower:]')
		cluster_project="dlsm-$test_run_id-$suffix"
		echo "dbctl: $cluster_case project $cluster_project" >&2
		worker_status=setup
		if create_cluster_project && [ "$cluster_signal" = 0 ]; then
			transition_number=0
			cluster_live=no
			case "$cluster_case" in
				CP2-META-00[1-4])
					if cluster_compose start meta-1 meta-2 meta-3 >&2; then
						cluster_live=yes
					else
						worker_status=bootstrap
					fi
					;;
			esac
			if [ "$cluster_live" = no ] && [ "$worker_status" != bootstrap ] && cluster_bootstrap_available; then
				if start_cluster_project bootstrap_cluster_project; then
					cluster_live=yes
				else
					worker_status=bootstrap
				fi
			fi
			if [ "$cluster_signal" != 0 ]; then exit "$cluster_signal"; fi
			if [ "$worker_status" != bootstrap ]; then
				worker_active=yes
				worker_status=0
				if [ "$cluster_live" = yes ]; then
					cluster_worker --env "DLSM_TESTS_CLUSTER_CASE=$cluster_case" \
						--env DLSM_TESTS_CONTROL=/tmp --env DLSM_TESTS_BOOTSTRAP=/bootstrap.json \
						--volume "$PWD/config/bootstrap.json:/bootstrap.json:ro" student-tests "$@" &
				else
					cluster_worker student-tests "$@" &
				fi
				worker_pid=$!
				if [ "$cluster_live" = yes ]; then
					if ! serve_cluster_transitions; then
						worker_status=control
						kill -TERM "$worker_pid" 2>/dev/null || true
					fi
				fi
				worker_exit=0
				wait "$worker_pid" || worker_exit=$?
				if [ "$worker_status" = 0 ]; then worker_status=$worker_exit; fi
				if [ "$cluster_signal" != 0 ]; then
					kill -TERM "$worker_pid" 2>/dev/null || true
					exit "$cluster_signal"
				fi
				case "$worker_status" in 0|1) worker_active=no ;; esac
			fi
		fi
		if [ "$cluster_signal" != 0 ]; then exit "$cluster_signal"; fi
		if ! cleanup_cluster_project; then
			worker_status=cleanup
			cluster_outcomes="$cluster_outcomes $cluster_case=cleanup"
			exit 1
		fi
		cluster_outcomes="$cluster_outcomes $cluster_case=$worker_status"
	done
	exit "$cluster_signal"
}
