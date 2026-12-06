# Score backtest output against the closing market.  Rscript tools/evaluate_backtest.R
suppressMessages(library(dplyr))
res <- readRDS("cache/backtest_results.rds")
dec <- function(p) ifelse(p > 0, 1 + p / 100, 1 + 100 / abs(p))
imp <- function(p) 1 / dec(p)
res <- res %>%
  mutate(p_mkt = imp(over_price) / (imp(over_price) + imp(under_price)),
         over = as.integer(actual > line), push = actual == line) %>%
  filter(!push, is.finite(old_p_over))
clip <- function(p) pmin(pmax(p, 0.01), 0.99)
ll <- function(p, y) -mean(y * log(clip(p)) + (1 - y) * log(1 - clip(p)))
cat(sprintf("Games: %d (%s to %s)   over rate %.3f   mean line %.2f   mean actual %.2f\n\n",
            nrow(res), min(res$date), max(res$date), mean(res$over), mean(res$line), mean(res$actual)))

models <- c(market = "p_mkt", old = "old_p_over", v2_no_goalies = "v2ng_p_over", v2 = "v2_p_over")
mus <- c(old = "old_mu", v2_no_goalies = "v2ng_mu", v2 = "v2_mu")
cat("Log loss (lower is better; market is the bar to beat) and Brier:\n")
for (m in names(models)) {
  p <- res[[models[m]]]
  cat(sprintf("  %-14s logloss %.4f  brier %.4f  mean p_over %.3f  share leaning over %.2f\n",
              m, ll(p, res$over), mean((p - res$over)^2), mean(p), mean(p > 0.5)))
}
cat("\nMean predicted total vs actual:\n")
for (m in names(mus)) cat(sprintf("  %-14s %.3f (actual %.3f)\n", m, mean(res[[mus[m]]]), mean(res$actual)))

# Out-of-sample blend: fit on the first half, evaluate on the second half.
res <- res %>% arrange(date)
half <- floor(nrow(res) / 2)
tr <- res[1:half, ]; te <- res[(half + 1):nrow(res), ]
add_x <- function(d, col) { d$x_mkt <- qlogis(clip(d$p_mkt)); d$x_mod <- qlogis(clip(d[[col]])); d }
blend_fit <- function(col, d) glm(over ~ x_mkt + x_mod, family = binomial, data = add_x(d, col))
cat("\nBlend weights (fit on first half): coef on market logit, coef on model logit\n")
for (m in c("old", "v2_no_goalies", "v2")) {
  f <- blend_fit(models[m], tr)
  te[[paste0("blend_", m)]] <- predict(f, newdata = add_x(te, models[m]), type = "response")
  cf <- coef(f); se <- sqrt(diag(vcov(f)))
  cat(sprintf("  %-14s mkt %.2f  model %.2f (se %.2f)   2nd-half logloss: market %.4f  model %.4f  blend %.4f\n",
              m, cf[2], cf[3], se[3], ll(te$p_mkt, te$over), ll(te[[models[m]]], te$over), ll(te[[paste0("blend_", m)]], te$over)))
}

bet_sim <- function(d, pcol, thresholds = c(0, 0.02, 0.04, 0.06, 0.08)) {
  p <- d[[pcol]]
  ev_o <- p * (dec(d$over_price) - 1) - (1 - p)
  ev_u <- (1 - p) * (dec(d$under_price) - 1) - p
  side_over <- ev_o >= ev_u
  ev <- pmax(ev_o, ev_u)
  win <- ifelse(side_over, d$over == 1, d$over == 0)
  pay <- ifelse(side_over, dec(d$over_price) - 1, dec(d$under_price) - 1)
  for (t in thresholds) {
    k <- ev > t
    if (!any(k)) next
    pnl <- ifelse(win[k], pay[k], -1)
    cat(sprintf("    EV>%.2f  bets %4d (over %3d / under %3d)  win %.3f  ROI %+6.1f%%  (se %4.1f%%)\n",
                t, sum(k), sum(side_over[k]), sum(!side_over[k]), mean(win[k]), 100 * mean(pnl), 100 * sd(pnl) / sqrt(sum(k))))
  }
}
cat("\nFlat 1u bets at DK closing prices, full period, raw model probabilities:\n")
for (m in c("old", "v2_no_goalies", "v2")) { cat(" ", m, "\n"); bet_sim(res, models[m]) }
cat("\nSecond half only, blended probabilities (out-of-sample):\n")
for (m in c("old", "v2_no_goalies", "v2")) { cat(" ", m, "\n"); bet_sim(te, paste0("blend_", m)) }

cat("\nCalibration of v2 (deciles of model p_over):\n")
print(res %>% mutate(bin = ntile(v2_p_over, 5)) %>% group_by(bin) %>%
        summarise(n = n(), model = mean(v2_p_over), market = mean(p_mkt), actual = mean(over)) %>% as.data.frame(), digits = 3)
ff <- blend_fit("v2_p_over", res)
cat(sprintf("
Full-sample v2 blend for live use: a %.4f  b_mkt %.4f  b_model %.4f
", coef(ff)[1], coef(ff)[2], coef(ff)[3]))
cat(sprintf("Mean kappa %.3f, late-rate ratio %.3f
", mean(res$kappa), mean(res$late_ratio)))
saveRDS(list(full = res), "cache/backtest_scored.rds")
