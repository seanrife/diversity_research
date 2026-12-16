# Descriptive selection checks using only aggregated pilot counts.
root <- commandArgs(trailingOnly=TRUE)[1]
papers <- read.csv(file.path(root, "round2", "papers.csv"), check.names=FALSE)
divide <- function(x, n) ifelse(n > 0, x/n, NA_real_)
selection <- within(papers, {
    paper_share <- divide(complete, papers)
    position_share <- divide(assigned, positions)
    mean_size <- divide(positions, papers)
    mean_size_complete <- divide(complete_positions, complete)
    mean_total <- divide(total_sum, total_n)
    mean_total_complete <- divide(complete_total_sum, complete_total_n)
    mean_total_excluded <- divide(total_sum-complete_total_sum, total_n-complete_total_n)
    complete_mixed <- divide(mixed_complete, complete_multi)
    mixed_lower <- divide(mixed_seen, multi)
    mixed_upper <- divide(mixed_possible, multi)
    f_assigned <- divide(female, assigned)
    f_lower <- divide(female, positions)
    f_upper <- divide(female+positions-assigned, positions)
})
stopifnot(all(selection$mixed_lower <= selection$mixed_upper, na.rm=TRUE))
result <- file.path(root, "checks", "selection.csv")
stopifnot(!file.exists(result))
write.csv(selection[c("method","dimension","level","papers","complete",
                      setdiff(names(selection),names(papers)))], result, row.names=FALSE, na="")
