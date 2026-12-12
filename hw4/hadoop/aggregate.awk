BEGIN { FS = "\t" }
function emit() {
    if (!count) return
    if (final)
        printf "%s\t%.0f\t%.0f.%02d\n", type, count, int(cents / 100), cents % 100
    else
        printf "%s\t%.0f\t%.0f\n", type, count, cents
}
$1 != type {
    emit()
    type = $1
    count = cents = 0
}
{ count += $2; cents += $3 }
END { emit() }
