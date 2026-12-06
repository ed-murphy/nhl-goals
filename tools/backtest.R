# Walk-forward backtest: old app model vs model v2 against DraftKings closing totals.
# Run from the repo root:  Rscript tools/backtest.R [start_date]
suppressMessages({ library(dplyr); library(parallel) })
args <- commandArgs(trailingOnly = TRUE)
TEST_START <- as.Date(if (length(args)) args[1] else "2025-12-15")

hist <- readRDS("cache/nhl/hist_all.rds")
lines <- readRDS("cache/espn_lines/lines.rds")

games <- hist$meta %>%
  inner_join(lines %>% select(date, home, away, total, over_price, under_price), by = c("date", "home", "away")) %>%
  filter(date >= TEST_START, is.finite(over_price), is.finite(under_price)) %>%
  arrange(date)
starters <- hist$goalies %>% filter(started) %>% select(game_id, side, goalie_id)
games$home_goalie <- starters$goalie_id[match(paste(games$game_id, "home"), paste(starters$game_id, starters$side))]
games$away_goalie <- starters$goalie_id[match(paste(games$game_id, "away"), paste(starters$game_id, starters$side))]
cat("Backtest games with closing lines:", nrow(games), "\n")

# Old model's functions, pulled out of app.R without running its startup code.
old_env <- new.env()
local({
  exprs <- parse("app.R")
  for (e in exprs) {
    if (is.call(e) && identical(e[[1]], as.name("<-")) && is.name(e[[2]])) {
      nm <- as.character(e[[2]])
      rhs <- e[[3]]
      if ((is.call(rhs) && identical(rhs[[1]], as.name("function"))) || (grepl("^[A-Z_]+$", nm) && is.numeric(rhs)) ||
          nm %in% c("%||%")) eval(e, old_env)
    }
  }
}, envir = environment())

run_date <- function(D) {
  suppressMessages({ library(dplyr) })
  source("R/nhl_data.R"); source("R/model_v2.R")
  gd <- games[games$date == D, ]
  gr <- estimate_goalie_ratings(hist, D)
  tm <- fit_team_model(hist, D, gr)
  dyn <- estimate_dynamics(hist, D, tm)
  cal <- calibrate_v2(hist, D, gr, tm, dyn, n_games = 120, n_sims = 1000)
  tm <- cal$tm; dyn <- cal$dyn
  tm0 <- tm; tm0$kappa <- 1
  # old model training data: final scores, last 90 days
  old_train <- hist$meta %>% filter(date < D, date >= D - 89) %>%
    transmute(game_id, date, home_team = home, away_team = away, home_goals = home_score, away_goals = away_score)
  old_model <- tryCatch(suppressWarnings(old_env$build_count_model(old_train)), error = function(e) NULL)
  out <- lapply(seq_len(nrow(gd)), function(i) {
    g <- gd[i, ]
    hf <- goalie_factor_for(gr, g$home_goalie); af <- goalie_factor_for(gr, g$away_goalie)
    lam <- team_base_lambdas(tm, g$home, g$away, hf, af)
    lam0 <- team_base_lambdas(tm, g$home, g$away, 1, 1)
    sim <- simulate_game(lam[["home"]], lam[["away"]], dyn, n = 6000, seed = i)
    pr <- sim_line_probs(sim, g$total)
    sim0 <- simulate_game(lam0[["home"]], lam0[["away"]], dyn, n = 6000, seed = i)
    pr0 <- sim_line_probs(sim0, g$total)
    old_p <- NA_real_; old_mu <- NA_real_
    if (!is.null(old_model)) {
      ol <- old_env$predict_expected_goals(old_model, old_env$normalize_team_name(g$home), old_env$normalize_team_name(g$away))
      op <- old_env$calculate_over_under_prob(ol$home_lambda, ol$away_lambda, g$total, ol$theta)
      old_p <- op$prob_over / (op$prob_over + op$prob_under); old_mu <- ol$home_lambda + ol$away_lambda
    }
    data.frame(game_id = g$game_id, date = D, home = g$home, away = g$away, line = g$total,
               over_price = g$over_price, under_price = g$under_price,
               actual = g$home_score + g$away_score,
               v2_mu = mean(sim$total), v2_p_over = pr[["over"]] / (pr[["over"]] + pr[["under"]]),
               v2ng_mu = mean(sim0$total), v2ng_p_over = pr0[["over"]] / (pr0[["over"]] + pr0[["under"]]),
               home_gf = hf, away_gf = af, kappa = tm$kappa, late_ratio = dyn$calibration$late_ratio_final,
               old_mu = old_mu, old_p_over = old_p)
  })
  bind_rows(out)
}

cl <- makeCluster(min(10, detectCores() - 1))
clusterExport(cl, c("hist", "games", "old_env"))
clusterEvalQ(cl, setwd(getwd()))
t0 <- Sys.time()
res <- bind_rows(parLapply(cl, sort(unique(games$date)), run_date))
stopCluster(cl)
cat("Backtest time:", format(Sys.time() - t0), "\n")
saveRDS(res, "cache/backtest_results.rds")
