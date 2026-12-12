set -euo pipefail

file=/input/events.csv
for ((i = 0; i < 60; i++)); do
    report=$(hdfs dfsadmin -report -live)
    if [[ "$report" == *"Live datanodes (3)"* ]]; then break; fi
    sleep 2
done
[[ "$report" == *"Live datanodes (3)"* ]]
hdfs dfsadmin -safemode wait
hdfs dfs -mkdir -p /input
if ! hdfs dfs -test -e "$file"; then
    awk -f /opt/hw4/generate.awk | hdfs dfs -put -f - "$file.partial"
    hdfs dfs -mv "$file.partial" "$file"
fi
hdfs dfs -setrep -w 3 "$file"
hdfs fsck "$file" -files -blocks -locations
