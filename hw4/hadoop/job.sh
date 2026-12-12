set -euo pipefail

case "${1:-}" in
    with) combiner=(-combiner "awk -f /opt/hw4/aggregate.awk") ;;
    without) combiner=() ;;
    *) echo "usage: bash job.sh with|without /output/path" >&2; exit 2 ;;
esac
streaming=("${HADOOP_HOME:-/opt/hadoop}"/share/hadoop/tools/lib/hadoop-streaming-*.jar)
hadoop jar "${streaming[0]}" \
    -D mapreduce.job.reduces=1 \
    -input /input/events.csv -output "${2:?missing HDFS output path}" \
    -mapper "awk -f /opt/hw4/mapper.awk" \
    "${combiner[@]}" \
    -reducer "awk -v final=1 -f /opt/hw4/aggregate.awk"
