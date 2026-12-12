BEGIN { FS = "," }
function timestamp_shape(value) {
    gsub(/[0-9]/, "0", value)
    return value == "0000-00-00T00:00:00Z"
}
NF != 5 || $1 !~ /^[0-9]+$/ || $2 !~ /^[0-9]+$/ ||
    $3 !~ /^(view|click|add_to_cart|purchase|refund)$/ ||
    !timestamp_shape($4) || $5 !~ /^[0-9]+\.[0-9][0-9]$/ {
    bad++
    next
}
{
    split($5, money, /\./)
    printf "%s\t1\t%d\n", $3, money[1] * 100 + money[2]
}
END {
    if (bad) printf "reporter:counter:Events,BadRows,%d\n", bad > "/dev/stderr"
}
