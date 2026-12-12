set -euo pipefail
cd "$(dirname "$0")/.."

nn() { docker compose exec -T namenode "$@"; }
file=/input/events.csv
node=datanode-3

wait_live() {
    local report
    for ((i = 0; i < 60; i++)); do
        report=$(nn hdfs dfsadmin -report -live)
        if [[ "$report" == *"Live datanodes ($1)"* ]]; then return 0; fi
        sleep 2
    done
    return 1
}

wait_live 3
nn hdfs dfs -setrep -w 3 "$file"
nn hdfs fsck "$file" -files -blocks -locations
expected=$(nn hdfs dfs -stat '%b' "$file")
trap 'docker compose start "$node"' EXIT
docker compose stop "$node"
wait_live 2
nn hdfs fsck "$file" -files -blocks -locations
read_bytes=$(nn hdfs dfs -cat "$file" | wc -c)
(( read_bytes == expected ))
echo "read_bytes=$((read_bytes))"
output="/results/outage-$(date +%s)-$$"
nn bash /opt/hw4/job.sh with "$output"
nn hdfs dfs -cat "$output/part-*"
docker compose start "$node"
trap - EXIT
wait_live 3
nn hdfs dfs -setrep -w 3 "$file"
nn hdfs fsck "$file" -files -blocks -locations
