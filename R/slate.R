# ======================================================================
# Predict a full slate with model v2: goalie-adjusted rates, late-game
# simulation, market blend and EV at the current price.
# ======================================================================

# Blend of model and market (logit scale): p = plogis(a + b_mkt*logit(p_mkt) + b_model*logit(p_model)).
# Backtest (tools/backtest.R, 1,325 games Dec 2025 - Dec 2026 vs DraftKings closing totals):
# the out-of-sample weight on the model was -0.01 (se 0.32), i.e. the model adds no
# information beyond the closing market. So the blend trusts the market; the raw
# model probability and EV are still reported for information. Re-fit after model
# changes with tools/evaluate_backtest.R and update these weights.
V2_BLEND <- list(a = 0, b_mkt = 1, b_model = 0)

# Model v3 (xG team rates + GSAx goalies + rest) was validated against OPENING
# lines (tools/evaluate_open_v3.R, held-out Mar 31 - Dec 4 2026, 680 games): the
# market moved toward the model between open and close (t = 10.6), and bets with
# EV >= 4% at opening prices returned +7.1% (se 6.7%). Against closing prices
# there was no edge. So v3 uses the raw model probability, and picks need EV >= 4%
# at the price actually available, which is only meaningful early in the market.
V3_BLEND <- list(a = 0, b_mkt = 0, b_model = 1)

american_to_decimal <- function(p) ifelse(p > 0, 1 + p / 100, 1 + 100 / abs(p))

no_vig_over <- function(over_price, under_price) {
  io <- 1 / american_to_decimal(over_price); iu <- 1 / american_to_decimal(under_price)
  io / (io + iu)
}

blend_prob <- function(p_model, p_mkt, blend = V2_BLEND) {
  if (!is.finite(p_mkt)) return(p_model)
  cl <- function(p) pmin(pmax(p, 0.01), 0.99)
  stats::plogis(blend$a + blend$b_mkt * stats::qlogis(cl(p_mkt)) + blend$b_model * stats::qlogis(cl(p_model)))
}

# Load (and top up) history. Returns the cached play-by-play summaries.
load_history_v2 <- function(start_date = as.Date("2025-10-01"), refresh = TRUE, verbose = TRUE) {
  if (refresh) {
    # A fresh deployment has no cache/ folder (it is gitignored), and saveRDS
    # does not create directories.
    dir.create(NHL_CACHE_DIR, recursive = TRUE, showWarnings = FALSE)
    sched_path <- file.path(NHL_CACHE_DIR, "schedule_hist.rds")
    old <- if (file.exists(sched_path)) readRDS(sched_path) else data.frame()
    from <- if (nrow(old)) max(old$date[old$state %in% c("OFF", "FINAL")]) - 3 else start_date
    new <- nhl_schedule_range(from, Sys.Date() - 1)
    sched <- dplyr::bind_rows(old[!(old$game_id %in% new$game_id), , drop = FALSE], new)
    saveRDS(sched, sched_path)
    update_game_cache(sched$game_id[sched$state %in% c("OFF", "FINAL")], verbose = verbose)
  }
  load_game_cache()
}

# Add games completed since a saved history (e.g. the bundled snapshot) without
# re-downloading the whole season: only the new games' play-by-play is fetched.
top_up_history <- function(hist, verbose = TRUE) {
  dir.create(NHL_CACHE_DIR, recursive = TRUE, showWarnings = FALSE)
  from <- max(hist$meta$date) - 3
  sched <- nhl_schedule_range(from, Sys.Date() - 1)
  ids <- setdiff(sched$game_id[sched$state %in% c("OFF", "FINAL")], as.character(hist$meta$game_id))
  if (!length(ids)) return(hist)
  update_game_cache(ids, verbose = verbose)
  new <- load_game_cache(ids)
  out <- hist
  for (nm in intersect(names(hist), names(new))) out[[nm]] <- dplyr::bind_rows(hist[[nm]], new[[nm]])
  out$goalie_names <- dplyr::distinct(out$goalie_names, goalie_id, .keep_all = TRUE)
  out
}

# Pre-fitted model + history bundled with the app (built by tools/build_snapshot.R),
# so a fresh server can start without downloading a season of play-by-play.
MODEL_SNAPSHOT_PATH <- file.path("snapshot", "model_v3.rds")
MODEL_REFRESH_PATH <- file.path("cache", "model_refresh.rds")

# Refit in a separate R process so the app can answer requests meanwhile
# (Posit Connect gives the app 60 s to start). The result lands in
# MODEL_REFRESH_PATH; poll_model_refresh() picks it up.
start_model_refresh <- function() {
  dir.create("cache", showWarnings = FALSE)
  unlink(MODEL_REFRESH_PATH)
  rscript <- file.path(R.home("bin"), if (.Platform$OS.type == "windows") "Rscript.exe" else "Rscript")
  Sys.setenv(R_LIBS = paste(.libPaths(), collapse = .Platform$path.sep))
  log <- file.path("cache", "model_refresh.log")
  tryCatch({
    system2(rscript, "tools/refresh_model.R", wait = FALSE, stdout = log, stderr = log)
    TRUE
  }, error = function(e) { cat("MODEL: background refresh failed to start:", conditionMessage(e), "\n"); FALSE })
}

# Live fit used by the app: model v3.
fit_live <- function(hist, as_of = Sys.Date()) fit_v3(hist, as_of)

fit_v2 <- function(hist, as_of = Sys.Date()) {
  gr <- estimate_goalie_ratings(hist, as_of)
  tm <- fit_team_model(hist, as_of, gr)
  dyn <- estimate_dynamics(hist, as_of, tm)
  cal <- calibrate_v2(hist, as_of, gr, tm, dyn)
  tm <- cal$tm; dyn <- cal$dyn
  list(goalies = gr, teams = tm, dynamics = dyn, as_of = as_of, goalie_names = hist$goalie_names)
}

# Base scoring rates for either fit version (v3 adds back-to-back effects).
fit_lambdas <- function(fit, home, away, hf, af, date) {
  if (identical(fit$version, "v3")) {
    team_lambdas_v3(fit$teams, home, away, hf, af,
                    as.integer(is_back_to_back(fit$meta, home, date)), as.integer(is_back_to_back(fit$meta, away, date)))
  } else {
    team_base_lambdas(fit$teams, home, away, hf, af)
  }
}

predict_game_v2 <- function(fit, home, away, line, home_goalie_id = NA, away_goalie_id = NA,
                            over_price = NA, under_price = NA, n = V2$n_sims, seed = 42, date = Sys.Date()) {
  hf <- goalie_factor_for(fit$goalies, home_goalie_id)
  af <- goalie_factor_for(fit$goalies, away_goalie_id)
  lam <- fit_lambdas(fit, home, away, hf, af, date)
  sim <- simulate_game(lam[["home"]], lam[["away"]], fit$dynamics, n = n, seed = seed)
  pr <- sim_line_probs(sim, line)
  p_over_model <- pr[["over"]] / (pr[["over"]] + pr[["under"]])
  p_mkt <- if (is.finite(over_price) && is.finite(under_price)) no_vig_over(over_price, under_price) else NA_real_
  p_over <- blend_prob(p_over_model, p_mkt, if (identical(fit$version, "v3")) V3_BLEND else V2_BLEND)
  # EV per 1u stake, using push-adjusted win/loss probabilities
  p_push <- pr[["push"]]
  ev_over <- if (is.finite(over_price)) p_over * (1 - p_push) * (american_to_decimal(over_price) - 1) - (1 - p_over) * (1 - p_push) else NA_real_
  ev_under <- if (is.finite(under_price)) (1 - p_over) * (1 - p_push) * (american_to_decimal(under_price) - 1) - p_over * (1 - p_push) else NA_real_
  ev_over_raw <- if (is.finite(over_price)) p_over_model * (1 - p_push) * (american_to_decimal(over_price) - 1) - (1 - p_over_model) * (1 - p_push) else NA_real_
  ev_under_raw <- if (is.finite(under_price)) (1 - p_over_model) * (1 - p_push) * (american_to_decimal(under_price) - 1) - p_over_model * (1 - p_push) else NA_real_
  list(
    ev_over_raw = ev_over_raw, ev_under_raw = ev_under_raw,
    lam_home = lam[["home"]], lam_away = lam[["away"]],
    home_goalie_factor = hf, away_goalie_factor = af,
    expected_total = mean(sim$total), p_tie_reg = mean(sim$tie),
    p_over_model = p_over_model, p_over_market = p_mkt, p_over = p_over, p_push = p_push,
    ev_over = ev_over, ev_under = ev_under,
    total_dist = table(factor(pmin(sim$total, 12), levels = 0:12)) / length(sim$total)
  )
}

predict_slate_v2 <- function(fit, date = Sys.Date(), lines = NULL, starters = NULL) {
  slate <- nhl_slate(date)
  if (!nrow(slate)) return(data.frame())
  if (is.null(lines)) lines <- fetch_current_lines(date)
  if (is.null(starters)) starters <- fetch_starting_goalies(date)
  slate <- slate %>%
    dplyr::left_join(lines, by = c("home", "away")) %>%
    dplyr::left_join(starters, by = c("home", "away"))
  rows <- lapply(seq_len(nrow(slate)), function(i) {
    g <- slate[i, ]
    hid <- match_goalie_id(g$home_goalie, g$home, fit$goalie_names)
    aid <- match_goalie_id(g$away_goalie, g$away, fit$goalie_names)
    if (!is.finite(g$line)) return(NULL)
    pr <- predict_game_v2(fit, g$home, g$away, g$line, hid, aid, g$over_price, g$under_price, date = as.Date(date))
    best_over <- isTRUE(pr$ev_over >= pr$ev_under)
    data.frame(
      game_id = g$game_id, start_utc = g$start_utc, state = g$state,
      matchup = paste(g$away, "@", g$home), line = g$line,
      over_price = g$over_price, under_price = g$under_price, book = g$book,
      open_line = g$open_line, open_over_price = g$open_over_price, open_under_price = g$open_under_price,
      p_over_open_market = round(if (all(is.finite(c(g$open_over_price, g$open_under_price)))) no_vig_over(g$open_over_price, g$open_under_price) else NA_real_, 3),
      away_goalie = g$away_goalie, away_status = g$away_status, away_gsf = round(pr$away_goalie_factor, 3),
      home_goalie = g$home_goalie, home_status = g$home_status, home_gsf = round(pr$home_goalie_factor, 3),
      away_b2b = is_back_to_back(fit$meta %||% data.frame(home = character(), away = character(), date = as.Date(character())), g$away, date),
      home_b2b = is_back_to_back(fit$meta %||% data.frame(home = character(), away = character(), date = as.Date(character())), g$home, date),
      exp_total = round(pr$expected_total, 2), p_ot = round(pr$p_tie_reg, 3),
      p_over_model = round(pr$p_over_model, 3), p_over_market = round(pr$p_over_market, 3),
      p_over = round(pr$p_over, 3),
      pick = ifelse(best_over, "OVER", "UNDER"),
      price = ifelse(best_over, g$over_price, g$under_price),
      ev = round(max(pr$ev_over, pr$ev_under), 3),
      raw_pick = ifelse(isTRUE(pr$ev_over_raw >= pr$ev_under_raw), "OVER", "UNDER"),
      raw_ev = round(max(pr$ev_over_raw, pr$ev_under_raw), 3),
      stringsAsFactors = FALSE)
  })
  dplyr::bind_rows(rows) %>% dplyr::arrange(dplyr::desc(ev))
}
