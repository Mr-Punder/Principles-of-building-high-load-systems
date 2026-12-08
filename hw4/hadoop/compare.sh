set -euo pipefail

run=$(mktemp -d)
for mode in without with; do
    output="/results/compare-${run##*/}/$mode"
    bash /opt/hw4/job.sh "$mode" "$output" > "$run/$mode.log" 2>&1 || {
        cat "$run/$mode.log" >&2
        exit 1
    }
    hdfs dfs -cat "$output/part-*" > "$run/$mode.tsv"
    echo "$mode"
    grep -E 'Map output records=|Reduce input records=|BadRows=' "$run/$mode.log"
done
diff -u "$run/without.tsv" "$run/with.tsv"
cat "$run/with.tsv"
