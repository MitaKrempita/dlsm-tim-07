#!/bin/sh
# Unit tests for dbctl's CP2 host orchestration. No daemon or data required.
set -eu
cd "$(dirname "$0")/.."
. ./test/cluster-run.sh

# Run each EXIT/TERM path in its own shell. The fake CLI records only calls
# made by the host. It does not supply a scenario result.
if [ "$#" -gt 0 ]; then
	mode=$1
	test_run_id=unit
	test_volume=dlsm-tests-unit
	compose() { :; }
	cluster_bootstrap_available() {
		case "$mode" in live|bootstrap) return 0 ;; *) return 1 ;; esac
	}
	docker() {
		echo "$*" >&2
		case "$*" in
			"run "*DLSM_TESTS_STAGE=plan*)
				if [ "$mode" = timeout ]; then
					echo "run 1 42 CP2-RTE-005"
				else
					echo "run 4102444800 42 CP2-RTE-005"
				fi ;;
			"run "*DLSM_TESTS_STAGE=merge*) return 1 ;;
			"compose "*" create "*)
				case "$mode" in
					partial) return 1 ;;
					interrupt) kill -TERM "$$" ;;
				esac ;;
			"compose "*" bootstrap-project "*) [ "$mode" = live ] ;;
			"compose "*" run "*) return 125 ;;
			"compose "*" down "*) if [ "$mode" = cleanup ]; then return 1; fi ;;
		esac
	}
	set -- checkpoint-2 --seed 42
	run_cluster_tests "$@"
fi

for mode in partial worker timeout interrupt cleanup live bootstrap; do
	status=0
	log=$(sh test/cluster-run-test.sh "$mode" 2>&1) || status=$?
	contains() {
		case "$log" in *"$1"*) return 0 ;; esac
		echo "$mode missing $1 in $log" >&2
		exit 1
	}
	contains "volume rm dlsm-tests-unit"
	contains "DLSM_TESTS_STAGE=merge"
	case "$log" in *"DLSM_TESTS_STAGE=merge "*"dlsm-student-tests:local checkpoint-2 --seed 42") ;; *) exit 1 ;; esac
	case "$log" in
		*docker.sock*) exit 1 ;;
		*DLSM_TESTS_CLUSTER_CASE*) [ "$mode" = live ] ;;
	esac
	if [ "$mode" = timeout ]; then
		contains "CP2-RTE-005=timeout"
		case "$log" in *"compose -p"*) exit 1 ;; esac
	else
		contains "compose -p dlsm-unit-cp2-rte-005 --profile cluster --profile tests down --volumes --timeout 10"
	fi
	case "$mode" in
		live)
			contains "bootstrap-project /bootstrap.json"
			contains "start --wait --wait-timeout"
			contains "DLSM_TESTS_CLUSTER_CASE=CP2-RTE-005"
			contains "DLSM_TESTS_CONTROL=/tmp"
			contains "CP2-RTE-005=125" ;;
		bootstrap)
			contains "CP2-RTE-005=bootstrap"
			case "$log" in *"start --wait"*) exit 1 ;; esac ;;
		partial) contains "CP2-RTE-005=setup" ;;
		worker) contains "CP2-RTE-005=125" ;;
		cleanup) contains "CP2-RTE-005=cleanup" ;;
	esac
	if [ "$mode" = interrupt ]; then
		[ "$status" = 143 ]
	else
		[ "$status" = 1 ]
	fi
	echo "$mode: ok"
done

# The metadata bootstrap CLI belongs to A. Exercise the host sequencing,
# shared readiness deadline and clean exit check with a recording adapter.
cluster_project=dlsm-unit
cluster_deadline=140
now=100
date() { echo "$now"; }
cluster_compose() {
	echo "$*" >&2
	case "$1" in
		start) [ "$2" != --wait ] || [ "$mode" != unready ] ;;
		ps) echo "a b c d e f g h" ;;
	esac
}
docker() {
	if [ "$mode" = killed ]; then echo exited:137; else echo exited:0; fi
	printf '%s\n' exited:0 exited:0 exited:0 exited:0 exited:0 exited:0 exited:0
}
test_bootstrap() {
	echo "bootstrap $1" >&2
	now=111
	case "$mode" in
		expired) now=140 ;;
		refused) return 1 ;;
	esac
}
for mode in ready expired refused unready; do
	status=0
	log=$(start_cluster_project test_bootstrap 2>&1) || status=$?
	case "$log" in
		"start meta-1 meta-2 meta-3
bootstrap 40"*) ;;
		*) exit 1 ;;
	esac
	case "$mode" in
		ready|unready) contains "start --wait --wait-timeout 29" ;;
		*) case "$log" in *"--wait"*) exit 1 ;; esac ;;
	esac
	if [ "$mode" = ready ]; then [ "$status" = 0 ]; else [ "$status" = 1 ]; fi
	echo "$mode: ok"
done
for mode in restart killed; do
	status=0
	log=$(restart_cluster_project 2>&1) || status=$?
	contains "stop --timeout 10"
	if [ "$mode" = restart ]; then
		[ "$status" = 0 ]
		contains "start --wait --wait-timeout 40"
		case "$log" in *bootstrap*|*create*|*down*) exit 1 ;; esac
	else
		[ "$status" = 1 ]
		case "$log" in *start*) exit 1 ;; esac
	fi
	echo "$mode: ok"
done

test_run_id=unit
suffix=cp2-mdl-002
cluster_project=dlsm-unit-cp2-mdl-002
cluster_seed=42
cluster_case=CP2-MDL-002
transition_number=2
docker() {
	case "$*" in
		"volume inspect "*)
			if [ "$mode" = foreign ] && [ "${4:-}" != "" ]; then
				echo dlsm-other
			else
				echo "$cluster_project"
			fi ;;
		"volume rm "*) [ "$#" = 10 ] || return 1; echo "$*" >&2 ;;
		*) return 1 ;;
	esac
}
for mode in fresh fresh-metadata foreign; do
	status=0
	action=$mode
	if [ "$mode" = foreign ]; then action=fresh; fi
	log=$(cluster_transition "$action" 2>&1) || status=$?
	contains "stop --timeout 10 meta-1"
	contains "rm --force meta-1"
	if [ "$mode" = foreign ]; then
		[ "$status" = 1 ]
		case "$log" in *"volume rm"*|*create*) exit 1 ;; esac
	else
		[ "$status" = 0 ]
		contains "volume rm ${cluster_project}_meta-1-data"
		contains "create --no-build --pull never"
		contains "start meta-1 meta-2 meta-3"
		if [ "$mode" = fresh ]; then
			contains "reports/artifacts/42/unit/CP2-MDL-002/bootstrap-2.json"
			contains "start --wait"
		else
			case "$log" in *"start --wait"*|*bootstrap*) exit 1 ;; esac
		fi
	fi
	echo "$mode: ok"
done
inspect_cluster_fixture() { echo "$1/$2"; }
[ "$(cluster_transition 'inspect storage-5 15')" = "storage-5/15" ]
for action in 'inspect storage-1 16' 'inspect storage-0 1' 'inspect storage-1 -1' 'restart now' 'fresh; exit' '../x'; do
	if cluster_transition "$action"; then exit 1; fi
done
echo "transition allow list: ok"
