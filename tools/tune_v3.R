# Tune model v3 on the first half of the backtest window, evaluate on the second half.
# Uses a precomputed simulator lookup grid so each configuration runs in seconds.
#   Rscript tools/tune_v3.R
suppressMessages({ library(dplyr); library(parallel) })
for (f in c("R/nhl_data.R", "R/model_v2.R", "R/model_v3.R")) source(f)

TEST_START <- as.Date("2025-12-15")
hist <- readRDS("cache/nhl/hist_all.rds")
xf <- fit_xg_model(hist, before = TEST_START)   # xG model never sees test games
hist <- add_xg(hist, xf)
lines <- readRDS(if (file.exists("cache/espn_lines_v2/lines.rds")) "cache/espn_lines_v2/lines.rds" else "cache/espn_lines/lines.rds")
for (nm in c("open_total", "open_over_price", "open_under_price")) if (!nm %in% names(lines)) lines[[nm]] <- NA_real_
games <- hist$meta %>%
  inner_join(lines %>% select(date, home, away, total, over_price, under_price, open_total, open_over_price, open_under_price), by = c("date", "home", "away")) %>%
  filter(date >= TEST_START, is.finite(over_price), is.finite(under_price)) %>% arrange(date)
SPLIT <- games$date[floor(nrow(games) / 2)]
cat("Games:", nrow(games), " tune:", sum(games$date < SPLIT), " test:", sum(games$date >= SPLIT), " split", format(SPLIT), "\n")

starters <- hist$goalies %>% filter(started)
sid <- function(gid, side) starters$goalie_id[match(paste(gid, side), paste(starters$game_id, starters$side))]
rest <- team_rest_table(hist$meta)
b2b <- function(gid, team) rest$b2b[match(paste(gid, team), paste(rest$game_id, rest$team))]

# ---- simulator lookup grid: P(total = k), k = 0..15, over (lam_home, lam_away)
grid_path <- "cache/sim_grid_v3.rds"
LAM <- seq(1.4, 4.8, by = 0.1)
if (!file.exists(grid_path)) {
  dyn <- estimate_dynamics(hist, SPLIT, fit_team_model(hist, SPLIT, estimate_goalie_ratings(hist, SPLIT)))
  dyn <- calibrate_v2(hist, SPLIT, estimate_goalie_ratings(hist, SPLIT), fit_team_model(hist, SPLIT, estimate_goalie_ratings(hist, SPLIT)), dyn, n_games = 20, n_sims = 200)$dyn
  pts <- expand.grid(i = seq_along(LAM), j = seq_along(LAM))
  cl <- makeCluster(10); clusterExport(cl, c("dyn", "LAM", "pts")); clusterEvalQ(cl, { suppressMessages(library(dplyr)); source("R/nhl_data.R"); source("R/model_v2.R") })
  t0 <- Sys.time()
  dist <- parLapply(cl, seq_len(nrow(pts)), function(k) {
    s <- simulate_game(LAM[pts$i[k]], LAM[pts$j[k]], dyn, n = 6000, seed = k)
    as.numeric(table(factor(pmin(s$total, 15), levels = 0:15))) / 6000
  })
  stopCluster(cl)
  G <- array(0, dim = c(length(LAM), length(LAM), 16))
  for (k in seq_len(nrow(pts))) G[pts$i[k], pts$j[k], ] <- dist[[k]]
  saveRDS(G, grid_path); cat("grid built in", format(Sys.time() - t0), "\n")
}
G <- readRDS(grid_path)
grid_dist <- function(lh, la) {
  fi <- (pmin(pmax(lh, min(LAM)), max(LAM) - 1e-9) - min(LAM)) / 0.1 + 1
  fj <- (pmin(pmax(la, min(LAM)), max(LAM) - 1e-9) - min(LAM)) / 0.1 + 1
  i <- floor(fi); j <- floor(fj); u <- fi - i; v <- fj - j
  (1 - u) * (1 - v) * G[i, j, ] + u * (1 - v) * G[i + 1, j, ] + (1 - u) * v * G[i, j + 1, ] + u * v * G[i + 1, j + 1, ]
}
p_over_line <- function(lh, la, line) {
  d <- grid_dist(lh, la); k <- 0:15
  po <- sum(d[k > line]); pu <- sum(d[k < line]); po / (po + pu)
}
mean_total <- function(lh, la) sum(grid_dist(lh, la) * (0:15))

W_GRID <- c(0, 0.25, 0.5, 0.75, 1)

# For one date and config: component rates for the date's games and the last
# 150 completed games (for the kappa calibration), for every xG weight.
run_date <- function(D, cfg) {
  p <- modifyList(V3, cfg)
  gr <- estimate_goalie_gsax(hist, D, p)
  tm <- fit_team_model_v3(hist, D, gr, p)
  gd <- games[games$date == D, ]
  recent <- hist$meta[hist$meta$date < D & hist$meta$game_type == 2L, ]
  recent <- utils::tail(recent[order(recent$date), ], 150)
  comp <- function(g) {
    hf <- goalie_factor_for(gr, sid(g$game_id, "home")); af <- goalie_factor_for(gr, sid(g$game_id, "away"))
    if (nzchar(Sys.getenv("NO_GOALIES"))) { hf <- 1; af <- 1 }   # leakage check: no starter knowledge
    hb <- dplyr::coalesce(b2b(g$game_id, g$home), 0L); ab <- dplyr::coalesce(b2b(g$game_id, g$away), 0L)
    sapply(W_GRID, function(w) { tm$xg_weight <- w; team_lambdas_v3(tm, g$home, g$away, hf, af, hb, ab) })
  }
  rc <- lapply(seq_len(nrow(recent)), function(i) comp(recent[i, ]))
  kap <- sapply(seq_along(W_GRID), function(wi) {
    pred <- vapply(rc, function(l) mean_total(l[1, wi], l[2, wi]), numeric(1))
    base <- vapply(rc, function(l) sum(l[, wi]), numeric(1))
    min(max(1 + (mean(recent$home_score + recent$away_score) - mean(pred)) / mean(base), 0.9), 1.15)
  })
  out <- lapply(seq_len(nrow(gd)), function(i) {
    g <- gd[i, ]; L <- comp(g)
    po <- sapply(seq_along(W_GRID), function(wi) p_over_line(kap[wi] * L[1, wi], kap[wi] * L[2, wi], g$total))
    mu <- sapply(seq_along(W_GRID), function(wi) mean_total(kap[wi] * L[1, wi], kap[wi] * L[2, wi]))
    po_open <- if (is.finite(g$open_total)) sapply(seq_along(W_GRID), function(wi) p_over_line(kap[wi] * L[1, wi], kap[wi] * L[2, wi], g$open_total)) else NA_real_
    data.frame(game_id = g$game_id, date = D, w = W_GRID, p_over = po, mu = mu,
               line = g$total, over_price = g$over_price, under_price = g$under_price,
               p_over_open = po_open, open_total = g$open_total, open_over_price = g$open_over_price, open_under_price = g$open_under_price,
               actual = g$home_score + g$away_score)
  })
  bind_rows(out)
}

configs <- expand.grid(team_halflife_days = c(30, 60, 120), team_prior_games = c(5, 15),
                       goalie_prior_xga = c(40, 150))
OUT <- "cache/tune_v3.rds"
if (nzchar(Sys.getenv("TUNE_ONLY"))) {   # e.g. TUNE_ONLY=12 to rerun one configuration
  configs <- configs[as.integer(Sys.getenv("TUNE_ONLY")), , drop = FALSE]
  OUT <- "cache/tune_v3_single.rds"
}
cl <- makeCluster(10)
clusterExport(cl, c("hist", "games", "starters", "sid", "rest", "b2b", "G", "LAM", "grid_dist", "p_over_line",
                    "mean_total", "W_GRID", "run_date"))
clusterEvalQ(cl, { suppressMessages(library(dplyr)); for (f in c("R/nhl_data.R", "R/model_v2.R", "R/model_v3.R")) source(f) })
dates <- sort(unique(games$date))
all <- list()
for (ci in seq_len(nrow(configs))) {
  cfg <- as.list(configs[ci, ])
  t0 <- Sys.time()
  r <- bind_rows(parLapply(cl, dates, run_date, cfg = cfg))
  r$cfg <- ci
  all[[ci]] <- r
  cat(sprintf("config %2d done in %s\n", ci, format(Sys.time() - t0)))
}
stopCluster(cl)
res <- bind_rows(all)
saveRDS(list(res = res, configs = configs, split = SPLIT), OUT)
