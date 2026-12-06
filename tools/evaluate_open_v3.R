# Model v3 vs OPENING lines: accuracy, betting at opening prices, and closing-line value.
suppressMessages(library(dplyr))
tt <- readRDS("cache/tune_v3_single.rds"); SPLIT <- tt$split
W <- as.numeric(Sys.getenv("W", "1"))
dec <- function(p) ifelse(p > 0, 1 + p / 100, 1 + 100 / abs(p)); imp <- function(p) 1 / dec(p)
clip <- function(p) pmin(pmax(p, 0.01), 0.99)
ll <- function(p, y) -mean(y * log(clip(p)) + (1 - y) * log(1 - clip(p)))
d <- tt$res %>% filter(w == W, is.finite(p_over_open), is.finite(open_over_price), is.finite(open_under_price)) %>%
  mutate(p_open = imp(open_over_price) / (imp(open_over_price) + imp(open_under_price)),
         p_close = imp(over_price) / (imp(over_price) + imp(under_price)),
         over_o = as.integer(actual > open_total), push_o = actual == open_total,
         half = ifelse(date < SPLIT, "tune", "test"))
for (h in c("test", "all")) {
  x <- if (h == "all") d else d[d$half == h, ]
  x <- x[!x$push_o, ]
  cat(sprintf("\n== %s period vs OPENING line: %d games ==\n", h, nrow(x)))
  cat(sprintf("log loss: market open %.4f | model %.4f | market close (at close line) %.4f\n",
              ll(x$p_open, x$over_o), ll(x$p_over_open, x$over_o),
              ll(x$p_close[x$actual != x$line], as.integer(x$actual > x$line)[x$actual != x$line])))
  x$dis <- qlogis(clip(x$p_over_open)) - qlogis(clip(x$p_open))
  g <- glm(over_o ~ offset(qlogis(clip(p_open))) + dis, family = binomial, data = x)
  cat(sprintf("result ~ disagreement at open: coef %.3f (se %.3f, z %.2f)\n", coef(g)[2], sqrt(vcov(g)[2, 2]), coef(g)[2] / sqrt(vcov(g)[2, 2])))
  # closing line value: same line at open and close, compare no-vig prob movement
  s <- x[x$open_total == x$line, ]
  s$move <- qlogis(clip(s$p_close)) - qlogis(clip(s$p_open))
  m <- lm(move ~ dis, data = s)
  cat(sprintf("CLV: price move toward model ~ disagreement (same-line games n=%d): slope %.3f (se %.3f, t %.2f)\n",
              nrow(s), coef(m)[2], sqrt(vcov(m)[2, 2]), coef(m)[2] / sqrt(vcov(m)[2, 2])))
  # line moves (open != close): did the line move in the model's direction?
  mv <- x[x$open_total != x$line, ]
  if (nrow(mv)) cat(sprintf("Line moved in %d games; moved toward model side %.1f%% of the time\n",
                            nrow(mv), 100 * mean(sign(mv$line - mv$open_total) == sign(mv$dis))))
  ev_o <- x$p_over_open * (dec(x$open_over_price) - 1) - (1 - x$p_over_open)
  ev_u <- (1 - x$p_over_open) * (dec(x$open_under_price) - 1) - x$p_over_open
  so <- ev_o >= ev_u; ev <- pmax(ev_o, ev_u); win <- ifelse(so, x$over_o == 1, x$over_o == 0)
  pay <- ifelse(so, dec(x$open_over_price) - 1, dec(x$open_under_price) - 1)
  for (t in c(0, 0.02, 0.04, 0.06)) { k <- ev > t; if (!any(k)) next
    pnl <- ifelse(win[k], pay[k], -1)
    cat(sprintf("  bet at open EV>%.2f: %4d bets (O %3d/U %3d) win %.3f ROI %+6.1f%% (se %4.1f%%)\n", t, sum(k), sum(so[k]), sum(!so[k]),
                mean(win[k]), 100 * mean(pnl), 100 * sd(pnl) / sqrt(sum(k)))) }
}
