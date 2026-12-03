#!/bin/bash
# RF=1, each database lives on one node. node1 on .18, node2 on .19, node3 on .12.
set -u
KEY=/root/.ssh/id_load5
SSH=(ssh -i "$KEY" -o StrictHostKeyChecking=no -o BatchMode=yes)
IOTDB=/ssd/iotdb-loadtest/iotdb
NODES="192.168.130.18 192.168.130.19 192.168.130.12"
LOG=/ssd/iotdb-loadtest/suite-db.log
mkdir -p /ssd/iotdb-loadtest

log() { echo "$(date '+%F %T') $*" | tee -a "$LOG"; }
remote() { "${SSH[@]}" "root@$1" "${@:2}"; }
on() {
  local h=$1
  shift
  if [ "$h" = "192.168.130.18" ]; then
    bash -lc "$*"
  else
    remote "$h" "$*"
  fi
}

wait_copies() {
  log "WAIT copies node2=44 node3=46"
  local n2=0 n3=0 i
  for i in $(seq 1 80); do
    if pgrep -f "rsync -a --delete" >/dev/null; then
      log "rsync still running"
      sleep 15
      continue
    fi
    n2=$(on 192.168.130.19 "find /ssd/tsfile-tests/node2 -name '*.tsfile' 2>/dev/null | wc -l")
    n3=$(on 192.168.130.12 "find /ssd/tsfile-tests/node3 -name '*.tsfile' 2>/dev/null | wc -l")
    log "copy progress node2=$n2 node3=$n3"
    if [ "$n2" -eq 44 ] && [ "$n3" -eq 46 ]; then
      return 0
    fi
    sleep 15
  done
  log "COPY SHORT node2=$n2 node3=$n3"
  exit 1
}

set_rf() {
  local rf=$1
  for h in $NODES; do
    on "$h" "sed -i 's/^schema_replication_factor=.*/schema_replication_factor=${rf}/; s/^data_replication_factor=.*/data_replication_factor=${rf}/' /ssd/iotdb-loadtest/iotdb/conf/iotdb-system.properties && grep replication_factor /ssd/iotdb-loadtest/iotdb/conf/iotdb-system.properties"
  done
  log "replication factor set to $rf"
}

reset_cluster() {
  log "RESET begin"
  for h in $NODES; do
    on "$h" "bash /root/cluster-ctl.sh kill-all; rm -rf /ssd/iotdb-loadtest/iotdb/data /ssd/iotdb-loadtest/iotdb/logs; if [ -d /ssd/iotdb-loadtest/iotdb/data ]; then echo WIPE_FAILED; exit 1; fi; echo wiped" || { log "WIPE FAILED on $h"; exit 1; }
  done
  on 192.168.130.18 "bash /root/cluster-ctl.sh start-cn" >/dev/null
  sleep 25
  on 192.168.130.19 "bash /root/cluster-ctl.sh start-cn" >/dev/null &
  on 192.168.130.12 "bash /root/cluster-ctl.sh start-cn" >/dev/null &
  wait
  sleep 30
  for h in $NODES; do
    on "$h" "bash /root/cluster-ctl.sh start-dn" >/dev/null &
  done
  wait
  local n=0
  for i in $(seq 1 40); do
    n=$(cd "$IOTDB" && timeout 30 bash sbin/start-cli.sh -h 192.168.130.18 -p 6667 -e "show cluster" 2>/dev/null | grep -c Running || true)
    log "cluster running=$n"
    [ "$n" -ge 6 ] && break
    sleep 8
  done
  if [ "$n" -lt 6 ]; then
    log "RESET FAILED running=$n"
    exit 1
  fi
  for db in $(ls /ssd/tsfile-tests/all); do
    cd "$IOTDB" && timeout 90 bash sbin/start-cli.sh -h 192.168.130.18 -p 6667 -sql_dialect table -e "create database $db" >/dev/null || log "create failed $db"
  done
  log "RESET done"
}

run_one() {
  local host=$1 script=$2 dir=$3 tag=$4
  on "$host" "rm -f /ssd/load-${tag}.log; nohup bash /root/${script} ${host} ${dir} ${tag} >/tmp/load-${tag}.nohup 2>&1 &"
  log "started $host $tag $script $dir"
}

wait_end() {
  local host=$1 tag=$2
  while true; do
    if on "$host" "grep -q '^END ' /ssd/load-${tag}.log"; then
      local line
      line=$(on "$host" "grep -E '^(START|END) ' /ssd/load-${tag}.log")
      log "finished $host $tag :: $line"
      return 0
    fi
    sleep 20
  done
}

snapshot_regions() {
  local tag=$1
  cd "$IOTDB" && timeout 60 bash sbin/start-cli.sh -h 192.168.130.18 -p 6667 -e "show regions" > "/ssd/iotdb-loadtest/regions-${tag}.txt" 2>/dev/null || true
  log "regions saved regions-${tag}.txt"
}

run_case() {
  local rf=$1 script=$2 tag=$3
  log "======== RF=$rf whole-db $tag ========"
  set_rf "$rf"
  reset_cluster
  run_one 192.168.130.18 "$script" /ssd/tsfile-tests/node1 "$tag"
  run_one 192.168.130.19 "$script" /ssd/tsfile-tests/node2 "$tag"
  run_one 192.168.130.12 "$script" /ssd/tsfile-tests/node3 "$tag"
  wait_end 192.168.130.18 "$tag"
  wait_end 192.168.130.19 "$tag"
  wait_end 192.168.130.12 "$tag"
  snapshot_regions "$tag"
}

log "clock .18 $(date '+%T.%3N')"
log "clock .19 $(on 192.168.130.19 "date '+%T.%3N'")"
log "clock .12 $(on 192.168.130.12 "date '+%T.%3N'")"
wait_copies
run_case 1 run_load_all_flag.sh rf1-db-aff
run_case 1 run_load_all.sh rf1-db
log "WHOLE DB done"
