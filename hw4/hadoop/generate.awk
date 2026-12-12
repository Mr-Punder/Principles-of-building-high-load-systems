BEGIN {
    split("view click add_to_cart purchase refund", types, " ")
    for (i = 1; bytes < 210 * 1024 * 1024; i++) {
        type = types[(i - 1) % 5 + 1]
        cents = (type == "view" || type == "click") ? 0 : (i * 17) % 100000
        row = sprintf("%d,%d,%s,2025-01-01T00:%02d:%02dZ,%d.%02d",
                      i, i % 100000 + 1, type, int(i / 60) % 60, i % 60,
                      int(cents / 100), cents % 100)
        if (i % 10000 == 0) row = "invalid," i
        print row
        bytes += length(row) + 1
    }
}
