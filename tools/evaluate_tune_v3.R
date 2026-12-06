# Pick the v3 configuration on the tuning half, report it on the untouched test half.
suppressMessages(library(dplyr))
tt <- readRDS("cache/tune_v3.rds"); res <- tt$res; configs <- tt$configs; SPLIT <- tt$split
dec <- function(p) ifelse(p > 0, 1 + p / 100, 1 + 100 / abs(p)); imp <- function(p) 1 / dec(p)
clip <- function(p) pmin(pmax(p, 0.01), 0.99)
ll <- function(p, y) -mean(y * log(clip(p)) + (1 - y) * log(1 - clip(p)))
res <- res %>% mutate(p_mkt = imp(over_price) / (imp(over_price) + imp(under_price)),
                      over = as.integer(actual > line)) %>% filter(actual != line)
res$half <- ifelse(res$date < SPLIT, "tune", "test")

score <- res %>% group_by(cfg, w, half) %>%
  summarise(n = n(), logloss = ll(p_over, over), mkt = ll(p_mkt, over), bias = mean(mu - actual), .groups = "drop")
tune <- score %>% filter(half == "tune") %>% arrange(logloss)
cat("Top configurations on the TUNING half (log loss; market for reference):\n")
print(as.data.frame(head(tune %>% left_join(configs %>% mutate(cfg = row_number()), by = "cfg"), 8)), digits = 4)
best <- tune[1, ]
cat("\nWorst on tuning half:", round(max(tune$logloss), 4), "\n")

b <- res %>% filter(cfg == best$cfg, w == best$w)
tr <- b %>% filter(half == "tune"); te <- b %>% filter(half == "test")
cat(sprintf("\nBest config %d, xG weight %.2f\n", best$cfg, best$w)); print(configs[best$cfg, ])
cat(sprintf("TEST half (%d games): market %.4f  model %.4f  bias %+.3f goals\n",
            nrow(te), ll(te$p_mkt, te$over), ll(te$p_over, te$over), mean(te$mu - te$actual)))
add_x <- function(d) { d$x_mkt <- qlogis(clip(d$p_mkt)); d$x_mod <- qlogis(clip(d$p_over)); d }
f <- glm(over ~ x_mkt + x_mod, family = binomial, data = add_x(tr))
cf <- coef(f); se <- sqrt(diag(vcov(f)))
te$p_blend <- predict(f, newdata = add_x(te), type = "response")
cat(sprintf("Blend fit on tuning half: a %.3f  b_mkt %.3f  b_model %.3f (se %.3f)\n", cf[1], cf[2], cf[3], se[3]))
cat(sprintf("TEST half blend log loss %.4f (market %.4f)\n", ll(te$p_blend, te$over), ll(te$p_mkt, te$over)))
# a simpler, more robust check: does the model's disagreement with the market predict the result?
te$dis <- qlogis(clip(te$p_over)) - qlogis(clip(te$p_mkt))
g2 <- glm(over ~ offset(qlogis(clip(p_mkt))) + dis, family = binomial, data = te)
cat(sprintf("TEST half: coefficient on (model - market) logit disagreement %.3f (se %.3f, z %.2f)\n",
            coef(g2)[2], sqrt(vcov(g2)[2, 2]), coef(g2)[2] / sqrt(vcov(g2)[2, 2])))
cat("By disagreement quintile (test half):\n")
print(te %>% mutate(q = ntile(dis, 5)) %>% group_by(q) %>%
        summarise(n = n(), model = mean(p_over), market = mean(p_mkt), actual = mean(over)) %>% as.data.frame(), digits = 3)

bet <- function(d, pcol, ths = c(0, 0.02, 0.04, 0.06)) {
  p <- d[[pcol]]
  eo <- p * (dec(d$over_price) - 1) - (1 - p); eu <- (1 - p) * (dec(d$under_price) - 1) - p
  so <- eo >= eu; ev <- pmax(eo, eu); win <- ifelse(so, d$over == 1, d$over == 0)
  pay <- ifelse(so, dec(d$over_price) - 1, dec(d$under_price) - 1)
  for (t in ths) { k <- ev > t; if (!any(k)) next
    pnl <- ifelse(win[k], pay[k], -1)
    cat(sprintf("    EV>%.2f bets %4d (O %3d/U %3d) win %.3f ROI %+6.1f%% (se %4.1f%%)\n", t, sum(k), sum(so[k]), sum(!so[k]),
                mean(win[k]), 100 * mean(pnl), 100 * sd(pnl) / sqrt(sum(k)))) }
}
cat("\nTEST half betting at DK closing prices, raw model:\n"); bet(te, "p_over")
cat("TEST half betting, blended (blend fit on tuning half):\n"); bet(te, "p_blend")
saveRDS(list(best = best, blend = cf, configs = configs), "cache/tune_v3_best.rds")
