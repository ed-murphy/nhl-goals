# ======================================================================
# Model v3 additions on top of v2's simulator and game dynamics:
#   - expected-goals (xG) model for unblocked shots
#   - goalie quality as goals saved above expected (GA vs xGA), so goalies
#     are no longer credited/blamed for their team's shot quality
#   - team scoring rates blended from an xG-based model and a goals-based
#     model, both with back-to-back terms
# ======================================================================

# Defaults chosen by tools/tune_v3.R (best of 12 configs x 5 xG weights on the
# Dec 2025 - Mar 2026 tuning half, by log loss vs actual results).
V3 <- list(
  xg_weight = 1.0,             # weight on the xG-based team rate (vs goals-based)
  team_halflife_days = 120,
  team_window_days = 365,
  team_prior_games = 15,
  goalie_halflife_days = 365,
  goalie_prior_xga = 150,      # GSAx shrinkage, in expected goals faced
  goalie_prior_ratio = 1.03,   # unknown / low-sample goalies start slightly below average
  goalie_factor_clamp = c(0.80, 1.25)
)

# ---------------------------------------------------------------------
# xG model
# ---------------------------------------------------------------------

xg_features <- function(shots) {
  st <- shots$shot_type
  st[st %in% c("tip-in", "deflected", "bat", "between-legs")] <- "tip"
  st[!st %in% c("tip", "wrist", "snap", "slap", "backhand", "wrap-around")] <- "other"
  data.frame(
    goal = as.integer(shots$goal),
    ldist = log(pmax(shots$dist, 1)),
    dist = pmin(shots$dist, 100),
    angle = shots$angle,
    behind = as.integer(shots$behind_net),
    stype = factor(st, levels = c("wrist", "snap", "slap", "backhand", "tip", "wrap-around", "other")),
    rebound = as.integer(shots$rebound),
    rush = as.integer(shots$rush),
    adv = pmax(pmin(shots$own_sk - shots$opp_sk + !shots$own_g_in, 2), -2),
    stringsAsFactors = FALSE
  )
}

fit_xg_model <- function(hist, before = NULL) {
  sh <- hist$shots
  if (!is.null(before)) {
    keep <- hist$meta$game_id[hist$meta$date < before]
    sh <- sh[sh$game_id %in% keep, ]
  }
  sh <- sh[sh$opp_g_in & sh$period <= 4, ]
  d <- xg_features(sh)
  fit <- suppressWarnings(stats::glm(
    goal ~ ldist + dist + angle + I(angle^2) + behind + stype + rebound + rush + factor(adv) + ldist:rebound,
    family = stats::binomial(), data = d))
  # drop the heavy parts we don't need for prediction
  fit$data <- NULL; fit$model <- NULL; fit$y <- NULL; fit$residuals <- NULL
  fit$fitted.values <- NULL; fit$effects <- NULL; fit$linear.predictors <- NULL
  fit$weights <- NULL; fit$prior.weights <- NULL; fit$qr$qr <- NULL
  fit
}

add_xg <- function(hist, xg_fit) {
  sh <- hist$shots
  d <- xg_features(sh)
  d$adv <- factor(d$adv, levels = -2:2)
  p <- stats::plogis(stats::predict(xg_fit, newdata = d, type = "link"))
  p[!sh$opp_g_in] <- NA  # empty-net attempts aren't rated
  hist$shots$xg <- p
  hist
}

# ---------------------------------------------------------------------
# Back-to-backs
# ---------------------------------------------------------------------

team_rest_table <- function(meta) {
  long <- rbind(data.frame(game_id = meta$game_id, date = meta$date, team = meta$home),
                data.frame(game_id = meta$game_id, date = meta$date, team = meta$away))
  long <- long[order(long$team, long$date), ]
  prev <- stats::ave(as.numeric(long$date), long$team, FUN = function(v) c(NA, utils::head(v, -1)))
  long$b2b <- as.integer(!is.na(prev) & (as.numeric(long$date) - prev) == 1)
  long
}

is_back_to_back <- function(meta, team, date) {
  any((meta$home == team | meta$away == team) & meta$date == as.Date(date) - 1)
}

# ---------------------------------------------------------------------
# Goalie ratings: goals saved above expected
# ---------------------------------------------------------------------

estimate_goalie_gsax <- function(hist, as_of, p = V3) {
  sh <- hist$shots[!is.na(hist$shots$xg) & !is.na(hist$shots$goalie_id), ]
  dates <- hist$meta$date[match(sh$game_id, hist$meta$game_id)]
  k <- dates < as_of
  sh <- sh[k, ]; dates <- dates[k]
  w <- 0.5^(as.numeric(as_of - dates) / p$goalie_halflife_days)
  league_ratio <- sum(sh$goal * w) / sum(sh$xg * w)
  agg <- data.frame(goalie_id = sh$goalie_id, ga = sh$goal * w, xga = sh$xg * w, n = 1)
  r <- stats::aggregate(cbind(ga, xga, n) ~ goalie_id, data = agg, FUN = sum)
  prior <- p$goalie_prior_ratio * league_ratio
  r$ratio <- (r$ga + p$goalie_prior_xga * prior) / (r$xga + p$goalie_prior_xga)
  r$factor <- pmin(pmax(r$ratio / league_ratio, p$goalie_factor_clamp[1]), p$goalie_factor_clamp[2])
  r$gsax <- r$xga - r$ga
  if (!is.null(hist$goalie_names)) r$name <- hist$goalie_names$name[match(r$goalie_id, hist$goalie_names$goalie_id)]
  # same interface as v2's goalie ratings so goalie_factor_for() works
  list(ratings = r, league_ratio = league_ratio, prior_factor = p$goalie_prior_ratio)
}

# ---------------------------------------------------------------------
# Team model: xG-based and goals-based Poisson GLMs, blended
# ---------------------------------------------------------------------

team_games_v3 <- function(hist, as_of, goalie_ratings, p = V3) {
  tg <- build_team_games(hist)
  sh <- hist$shots[hist$shots$opp_g_in & hist$shots$own_g_in & hist$shots$period <= 3 & !is.na(hist$shots$xg), ]
  xgf <- stats::aggregate(xg ~ game_id + side, data = sh, FUN = sum)
  names(xgf)[names(xgf) == "side"] <- "scorer"
  tg <- dplyr::left_join(tg, xgf, by = c("game_id", "scorer"))
  tg$xg[is.na(tg$xg)] <- 0
  rest <- team_rest_table(hist$meta)
  tg$b2b_team <- rest$b2b[match(paste(tg$game_id, tg$team), paste(rest$game_id, rest$team))]
  tg$b2b_opp <- rest$b2b[match(paste(tg$game_id, tg$opp), paste(rest$game_id, rest$team))]
  tg <- dplyr::left_join(tg, opp_goalie_factor_by_game(hist, goalie_ratings), by = c("game_id", "scorer"))
  tg$opp_gf[is.na(tg$opp_gf)] <- 1
  tg <- tg[tg$date < as_of & tg$date >= as_of - p$team_window_days, ]
  tg$w <- 0.5^(as.numeric(as_of - tg$date) / p$team_halflife_days)
  tg
}

fit_team_model_v3 <- function(hist, as_of, goalie_ratings, p = V3) {
  tg <- team_games_v3(hist, as_of, goalie_ratings, p)
  teams <- sort(unique(c(tg$team, tg$opp)))
  tg$team <- factor(tg$team, levels = teams); tg$opp <- factor(tg$opp, levels = teams)
  ctr <- list(team = "contr.sum", opp = "contr.sum")
  fg <- suppressWarnings(stats::glm(base_goals ~ team + opp + is_home + b2b_team + b2b_opp + offset(log(opp_gf)),
                                    family = stats::poisson(), data = tg, weights = w, contrasts = ctr))
  fx <- suppressWarnings(stats::glm(xg ~ team + opp + is_home + b2b_team + b2b_opp,
                                    family = stats::quasipoisson(), data = tg, weights = w, contrasts = ctr))
  n_eff <- tapply(tg$w, tg$team, sum)[teams]
  shrink <- n_eff / (n_eff + p$team_prior_games)
  unpack <- function(fit) {
    cf <- stats::coef(fit)
    eff <- function(prefix) {
      v <- cf[paste0(prefix, seq_len(length(teams) - 1))]; v[is.na(v)] <- 0
      stats::setNames(c(v, -sum(v)), teams) * shrink
    }
    list(intercept = unname(cf["(Intercept)"]), home = unname(cf["is_home"]),
         b2b_team = unname(cf["b2b_team"]), b2b_opp = unname(cf["b2b_opp"]),
         att = eff("team"), def = eff("opp"))
  }
  # goals per xG for "both goalies in" play, used to turn xG rates into goals
  finish <- sum(tg$base_goals * tg$w) / sum(tg$xg * tg$w)
  list(goals = unpack(fg), xg = unpack(fx), finish = finish, xg_weight = p$xg_weight,
       teams = teams, n_eff = n_eff, kappa = 1,
       league_rate = exp(unname(stats::coef(fg)["(Intercept)"])))
}

team_lambdas_v3 <- function(tm, home, away, home_goalie_factor = 1, away_goalie_factor = 1,
                            home_b2b = 0, away_b2b = 0) {
  a <- function(x, v) if (x %in% names(v)) v[[x]] else 0
  rate <- function(m, team, opp, is_home, b2b_t, b2b_o) {
    exp(m$intercept + m$home * is_home + a(team, m$att) + a(opp, m$def) +
          dplyr::coalesce(m$b2b_team, 0) * b2b_t + dplyr::coalesce(m$b2b_opp, 0) * b2b_o)
  }
  w <- tm$xg_weight
  lh <- w * tm$finish * rate(tm$xg, home, away, 1, home_b2b, away_b2b) + (1 - w) * rate(tm$goals, home, away, 1, home_b2b, away_b2b)
  la <- w * tm$finish * rate(tm$xg, away, home, 0, away_b2b, home_b2b) + (1 - w) * rate(tm$goals, away, home, 0, away_b2b, home_b2b)
  tm$kappa * c(home = lh * away_goalie_factor, away = la * home_goalie_factor)
}

# ---------------------------------------------------------------------
# Live fit: xG model + GSAx goalies + v3 team model + v2 dynamics,
# calibrated (late-game rates and overall level) like v2.
# ---------------------------------------------------------------------

fit_v3 <- function(hist, as_of = Sys.Date(), p = V3, n_cal_games = 150, n_cal_sims = 1500) {
  xf <- fit_xg_model(hist, before = as_of)
  hist <- add_xg(hist, xf)
  gr <- estimate_goalie_gsax(hist, as_of, p)
  tm <- fit_team_model_v3(hist, as_of, gr, p)
  dyn <- estimate_dynamics(hist, as_of, c(tm$goals, list(league_rate = tm$league_rate)))
  # (a) late-game rates: reuse v2's calibration step (only its dyn output)
  dyn <- calibrate_v2(hist, as_of, gr, list(intercept = tm$goals$intercept, home = tm$goals$home,
                                            att = tm$goals$att, def = tm$goals$def),
                      dyn, n_games = 1, n_sims = 10)$dyn
  # (b) overall level on recent games with real starters and rest
  recent <- hist$meta[hist$meta$date < as_of & hist$meta$game_type == 2L, ]
  recent <- utils::tail(recent[order(recent$date), ], n_cal_games)
  starters <- hist$goalies[hist$goalies$started, ]
  sid <- function(gid, side) starters$goalie_id[match(paste(gid, side), paste(starters$game_id, starters$side))]
  rest <- team_rest_table(hist$meta)
  b2b <- function(gid, team) dplyr::coalesce(rest$b2b[match(paste(gid, team), paste(rest$game_id, rest$team))], 0L)
  sim_mean <- base_sum <- numeric(nrow(recent))
  for (i in seq_len(nrow(recent))) {
    g <- recent[i, ]
    lam <- team_lambdas_v3(tm, g$home, g$away, goalie_factor_for(gr, sid(g$game_id, "home")),
                           goalie_factor_for(gr, sid(g$game_id, "away")), b2b(g$game_id, g$home), b2b(g$game_id, g$away))
    sim_mean[i] <- mean(simulate_game(lam[["home"]], lam[["away"]], dyn, n = n_cal_sims, seed = i)$total)
    base_sum[i] <- sum(lam)
  }
  tm$kappa <- min(max(1 + (mean(recent$home_score + recent$away_score) - mean(sim_mean)) / mean(base_sum), 0.9), 1.15)
  dyn$calibration$kappa <- tm$kappa
  list(version = "v3", goalies = gr, teams = tm, dynamics = dyn, as_of = as_of,
       goalie_names = hist$goalie_names, meta = hist$meta, params = p)
}
