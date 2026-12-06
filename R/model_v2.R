# ======================================================================
# Model v2: goalie-adjusted team scoring rates + late-game simulator.
#
#   1. Goalie ratings: recency-weighted save% (non-empty-net shots),
#      shrunk toward a slightly-below-average prior.
#   2. Team rates: Poisson GLM of "both goalies in net" regulation goals on
#      team attack, opponent defense and home ice, with the opposing
#      goalie's rating as an offset, so team defense is measured net of
#      whoever was in net and tonight's starter can be swapped in.
#   3. Game dynamics estimated from play-by-play: score effects, how often
#      the trailing team has its goalie pulled by deficit and time left,
#      6-on-5 and empty-net scoring rates, and a shared game-pace term.
#   4. Monte Carlo simulation of regulation in 10-second steps; a tie after
#      regulation adds exactly one goal (OT winner or shootout winner both
#      count once in sportsbook totals).
# ======================================================================

V2 <- list(
  team_halflife_days = 45,     # recency half-life for team strength
  team_window_days = 365,      # how far back team data is used
  team_prior_games = 10,       # shrinkage of team effects toward average
  goalie_halflife_days = 365,
  goalie_prior_shots = 1500,   # save% shrinkage strength
  goalie_prior_sv_offset = -0.004,  # unknown/low-sample goalies start a bit below average
  goalie_factor_clamp = c(0.80, 1.25),
  pulled_strength_exponent = 0.5,
  pace_var = 0.0,              # game-level gamma frailty variance (fit by backtest)
  n_sims = 20000,
  dt = 10
)

# ---------------------------------------------------------------------
# Derived per-game tables
# ---------------------------------------------------------------------

# Classify each goal: normal (both goalies in, or outside late pulled
# context), en (into empty net while opponent trails late), six_v_five
# (scored by the trailing team with its own goalie pulled late).
classify_goals <- function(goals) {
  late <- goals$period == 3 & !is.na(goals$rem) & goals$rem <= LATE_WINDOW_SECS
  scorer_home <- goals$scorer == "home"
  scorer_g_in <- ifelse(scorer_home, goals$hg, goals$ag)
  opp_g_in <- ifelse(scorer_home, goals$ag, goals$hg)
  scorer_diff <- ifelse(scorer_home, goals$home_diff_before, -goals$home_diff_before)
  kind <- rep("normal", nrow(goals))
  kind[late & !opp_g_in & scorer_diff > 0] <- "en"
  kind[late & !scorer_g_in & scorer_diff < 0] <- "six_v_five"
  kind[goals$period == 4] <- "ot"
  goals$kind <- kind
  goals$scorer_diff <- scorer_diff
  goals
}

build_team_games <- function(hist) {
  g <- classify_goals(hist$goals)
  base <- g %>%
    dplyr::filter(kind == "normal", period <= 3) %>%
    dplyr::count(game_id, scorer, name = "base_goals")
  m <- hist$meta
  home <- data.frame(game_id = m$game_id, date = m$date, team = m$home, opp = m$away, is_home = 1L, scorer = "home")
  away <- data.frame(game_id = m$game_id, date = m$date, team = m$away, opp = m$home, is_home = 0L, scorer = "away")
  dplyr::bind_rows(home, away) %>%
    dplyr::left_join(base, by = c("game_id", "scorer")) %>%
    dplyr::mutate(base_goals = dplyr::coalesce(base_goals, 0L))
}

# ---------------------------------------------------------------------
# 1. Goalie ratings
# ---------------------------------------------------------------------

estimate_goalie_ratings <- function(hist, as_of, p = V2) {
  gl <- hist$goalies %>%
    dplyr::inner_join(hist$meta[, c("game_id", "date")], by = "game_id") %>%
    dplyr::filter(date < as_of)
  w <- 0.5^(as.numeric(as_of - gl$date) / p$goalie_halflife_days)
  league_sv <- 1 - sum(gl$ga * w) / sum(gl$shots * w)
  prior_sv <- league_sv + p$goalie_prior_sv_offset
  ratings <- gl %>%
    dplyr::mutate(w = w) %>%
    dplyr::group_by(goalie_id) %>%
    dplyr::summarise(shots_w = sum(shots * w), ga_w = sum(ga * w), shots = sum(shots),
                     starts = sum(started), last_date = max(date), .groups = "drop") %>%
    dplyr::mutate(
      sv_raw = 1 - ga_w / pmax(shots_w, 1),
      sv = ((shots_w - ga_w) + p$goalie_prior_shots * prior_sv) / (shots_w + p$goalie_prior_shots),
      factor = pmin(pmax((1 - sv) / (1 - league_sv), p$goalie_factor_clamp[1]), p$goalie_factor_clamp[2])
    )
  if (!is.null(hist$goalie_names) && nrow(hist$goalie_names)) {
    ratings <- dplyr::left_join(ratings, hist$goalie_names[, c("goalie_id", "name")], by = "goalie_id")
  }
  list(ratings = ratings, league_sv = league_sv,
       prior_factor = (1 - prior_sv) / (1 - league_sv))
}

goalie_factor_for <- function(goalie_ratings, goalie_id) {
  if (is.null(goalie_id) || is.na(goalie_id)) return(1)  # unknown starter: team-average goaltending
  r <- goalie_ratings$ratings
  i <- match(goalie_id, r$goalie_id)
  if (is.na(i)) return(goalie_ratings$prior_factor)
  r$factor[i]
}

# Shot-weighted goalie factor each team faced in each game.
opp_goalie_factor_by_game <- function(hist, goalie_ratings) {
  hist$goalies %>%
    dplyr::mutate(f = dplyr::coalesce(goalie_ratings$ratings$factor[match(goalie_id, goalie_ratings$ratings$goalie_id)],
                                      goalie_ratings$prior_factor)) %>%
    dplyr::group_by(game_id, side) %>%
    dplyr::summarise(gf = sum(f * pmax(shots, 1)) / sum(pmax(shots, 1)), .groups = "drop") %>%
    # the goalie on `side` is faced by the *other* side's shooters
    dplyr::mutate(scorer = ifelse(side == "home", "away", "home")) %>%
    dplyr::select(game_id, scorer, opp_gf = gf)
}

# ---------------------------------------------------------------------
# 2. Team rates (goalie-adjusted)
# ---------------------------------------------------------------------

fit_team_model <- function(hist, as_of, goalie_ratings, p = V2) {
  tg <- build_team_games(hist) %>%
    dplyr::filter(date < as_of, date >= as_of - p$team_window_days) %>%
    dplyr::left_join(opp_goalie_factor_by_game(hist, goalie_ratings), by = c("game_id", "scorer")) %>%
    dplyr::mutate(opp_gf = dplyr::coalesce(opp_gf, 1),
                  w = 0.5^(as.numeric(as_of - date) / p$team_halflife_days))
  teams <- sort(unique(c(tg$team, tg$opp)))
  tg$team <- factor(tg$team, levels = teams)
  tg$opp <- factor(tg$opp, levels = teams)
  fit <- suppressWarnings(stats::glm(
    base_goals ~ team + opp + is_home + offset(log(opp_gf)),
    family = stats::poisson(), data = tg, weights = w,
    contrasts = list(team = "contr.sum", opp = "contr.sum")
  ))
  cf <- stats::coef(fit)
  # recover sum-to-zero effects for every team
  eff <- function(prefix) {
    v <- cf[paste0(prefix, seq_len(length(teams) - 1))]
    v[is.na(v)] <- 0
    setNames(c(v, -sum(v)), teams)
  }
  att <- eff("team"); def <- eff("opp")
  n_eff <- tapply(tg$w, tg$team, sum)[teams]
  shrink <- n_eff / (n_eff + p$team_prior_games)
  list(
    intercept = unname(cf["(Intercept)"]),
    home = unname(cf["is_home"]),
    att = att * shrink, def = def * shrink,
    league_rate = exp(unname(cf["(Intercept)"])),
    teams = teams,
    n_eff = n_eff
  )
}

team_base_lambdas <- function(tm, home, away, home_goalie_factor = 1, away_goalie_factor = 1) {
  a <- function(x, v) if (x %in% names(v)) v[[x]] else 0
  k <- tm$kappa %||% 1
  lh <- k * exp(tm$intercept + tm$home + a(home, tm$att) + a(away, tm$def)) * away_goalie_factor
  la <- k * exp(tm$intercept + a(away, tm$att) + a(home, tm$def)) * home_goalie_factor
  c(home = lh, away = la)
}

# ---------------------------------------------------------------------
# 3. Game dynamics
# ---------------------------------------------------------------------

estimate_dynamics <- function(hist, as_of, team_model = NULL, p = V2) {
  keep <- hist$meta$game_id[hist$meta$date < as_of & hist$meta$game_type == 2L]
  st <- hist$state_time[hist$state_time$game_id %in% keep, ]
  g <- classify_goals(hist$goals[hist$goals$game_id %in% keep, ])

  # --- score effects: team-perspective cells, both goalies in, regulation
  both_in <- st[st$hg & st$ag & st$period <= 3, ]
  cells <- dplyr::bind_rows(
    data.frame(game_id = both_in$game_id, side = "home", pg = as.integer(both_in$period),
               d = pmax(pmin(both_in$home_diff, 3), -3), secs = both_in$secs),
    data.frame(game_id = both_in$game_id, side = "away", pg = as.integer(both_in$period),
               d = pmax(pmin(-both_in$home_diff, 3), -3), secs = both_in$secs)
  ) %>% dplyr::group_by(game_id, side, pg, d) %>% dplyr::summarise(secs = sum(secs), .groups = "drop")
  gn <- g[g$kind == "normal" & g$period <= 3 & g$hg & g$ag, ]
  gcells <- data.frame(game_id = gn$game_id, side = gn$scorer, pg = as.integer(gn$period),
                       d = pmax(pmin(gn$scorer_diff, 3), -3)) %>%
    dplyr::count(game_id, side, pg, d, name = "goals")
  cells <- cells %>% dplyr::left_join(gcells, by = c("game_id", "side", "pg", "d")) %>%
    dplyr::mutate(goals = dplyr::coalesce(goals, 0L), gs = paste(game_id, side))
  cells <- cells[cells$secs > 0, ]
  cells$state <- paste0(cells$pg, ":", cells$d)
  # goals ~ expected_rate(team, opp, pre-game) * mult(state) * secs.
  # A per-game fixed effect would be badly biased (a team's goals are what
  # put it in leading states), so control for strength with the pre-game
  # team model instead.
  if (!is.null(team_model)) {
    mm <- hist$meta[match(sub(" .*", "", cells$gs), hist$meta$game_id), ]
    is_h <- cells$side == "home"
    tmn <- team_model
    a <- function(x, v) { r <- v[x]; r[is.na(r)] <- 0; r }
    team <- ifelse(is_h, mm$home, mm$away); opp <- ifelse(is_h, mm$away, mm$home)
    cells$r_exp <- exp(tmn$intercept + tmn$home * is_h + a(team, tmn$att) + a(opp, tmn$def)) / 3600
  } else {
    cells$r_exp <- sum(cells$goals) / sum(cells$secs)
  }
  st_f <- factor(cells$state)
  m_s <- (tapply(cells$goals, st_f, sum) + 5) / (tapply(cells$secs * cells$r_exp, st_f, sum) + 5)
  tw <- data.frame(state = levels(st_f), secs = as.numeric(tapply(cells$secs, st_f, sum)))
  mult <- as.numeric(m_s[tw$state])
  # normalise so the time-weighted multiplier averages 1
  mult <- mult / sum(mult * tw$secs / sum(tw$secs))
  score_mult <- matrix(1, nrow = 3, ncol = 7, dimnames = list(c("1", "2", "3"), -3:3))
  for (k in seq_along(mult)) {
    parts <- strsplit(as.character(tw$state[k]), ":")[[1]]
    pg <- as.integer(parts[1]); d <- as.integer(parts[2])
    score_mult[pg, as.character(d)] <- mult[k]
  }

  # --- pulled goalie: P(trailing team's goalie out | deficit, 10s bin of time left)
  late <- st[st$period == 3 & st$rem_bin >= 0, ]
  trail <- dplyr::bind_rows(
    data.frame(def = -late$home_diff, pulled = !late$hg, opp_out = !late$ag, bin = late$rem_bin, secs = late$secs)[late$home_diff < 0, ],
    data.frame(def = late$home_diff, pulled = !late$ag, opp_out = !late$hg, bin = late$rem_bin, secs = late$secs)[late$home_diff > 0, ]
  ) %>% dplyr::filter(!opp_out) %>% dplyr::mutate(def = pmin(def, 3))
  n_bins <- LATE_WINDOW_SECS / 10
  pull_p <- matrix(0, nrow = 3, ncol = n_bins)
  for (d in 1:3) {
    tt <- trail[trail$def == d, ]
    tot <- tapply(tt$secs, factor(tt$bin, levels = 0:(n_bins - 1)), sum); tot[is.na(tot)] <- 0
    pl <- tapply(tt$secs * tt$pulled, factor(tt$bin, levels = 0:(n_bins - 1)), sum); pl[is.na(pl)] <- 0
    # light smoothing across neighbouring bins
    sm <- function(x) stats::filter(c(x[1], x, x[length(x)]), rep(1 / 3, 3))[2:(length(x) + 1)]
    pull_p[d, ] <- (sm(pl) + 0.5) / (sm(tot) + 20)
  }

  # --- scoring rates while pulled (per second), by deficit 1 vs 2+
  pulled_secs <- tapply(trail$secs[trail$pulled], pmin(trail$def[trail$pulled], 2), sum)
  gl <- g[g$period == 3 & !is.na(g$rem) & g$rem <= LATE_WINDOW_SECS, ]
  en <- table(factor(pmin(gl$scorer_diff[gl$kind == "en"], 2), levels = 1:2))
  sv <- table(factor(pmin(-gl$scorer_diff[gl$kind == "six_v_five"], 2), levels = 1:2))
  r_en <- as.numeric(en) / as.numeric(pulled_secs[c("1", "2")])
  r_6v5 <- as.numeric(sv) / as.numeric(pulled_secs[c("1", "2")])

  # --- empirical checks
  m <- hist$meta[hist$meta$game_id %in% keep, ]
  list(
    score_mult = score_mult,
    pull_p = pull_p,
    r_en = r_en, r_6v5 = r_6v5,
    pulled_secs = pulled_secs,
    league_base_per_team = sum(g$kind == "normal" & g$period <= 3) / (2 * length(keep)),
    emp_en_per_game = sum(g$kind == "en") / length(keep),
    emp_6v5_per_game = sum(g$kind == "six_v_five") / length(keep),
    emp_tie_rate = mean(m$last_period_type %in% c("OT", "SO")),
    emp_total = mean(m$home_score + m$away_score),
    n_games = length(keep)
  )
}

# ---------------------------------------------------------------------
# 4. Simulator
# ---------------------------------------------------------------------

simulate_game <- function(lam_home, lam_away, dyn, p = V2, n = p$n_sims, seed = NULL) {
  if (!is.null(seed)) set.seed(seed)
  dt <- p$dt
  steps <- 3600 / dt
  z <- if (p$pace_var > 0) stats::rgamma(n, shape = 1 / p$pace_var, scale = p$pace_var) else rep(1, n)
  rh <- lam_home / 3600 * z
  ra <- lam_away / 3600 * z
  league <- dyn$league_base_per_team
  sh <- (lam_home / league)^p$pulled_strength_exponent
  sa <- (lam_away / league)^p$pulled_strength_exponent
  hg <- integer(n); ag <- integer(n); pulled_goals <- 0
  late_start <- steps - LATE_WINDOW_SECS / dt
  for (s in seq_len(steps)) {
    period <- min(3L, (s - 1) %/% (1200 / dt) + 1L)
    d <- hg - ag
    dc <- pmax(pmin(d, 3L), -3L) + 4L
    mh <- dyn$score_mult[period, dc]
    ma <- dyn$score_mult[period, 8L - dc]
    ph <- rh * mh; pa <- ra * ma
    if (s > late_start) {
      bin <- steps - s  # 0 = final 10 seconds
      def <- abs(d)
      trailing <- def >= 1 & def <= 3
      if (any(trailing)) {
        pp <- numeric(n)
        pp[trailing] <- dyn$pull_p[cbind(def[trailing], bin + 1L)]
        pulled <- trailing & (stats::runif(n) < pp)
        if (any(pulled)) {
          k <- pmin(def[pulled], 2L)
          home_trails <- d[pulled] < 0
          six <- dyn$r_6v5[k]; enr <- dyn$r_en[k]
          zz <- z[pulled]
          ph[pulled] <- ifelse(home_trails, six * sh, enr * sh) * zz
          pa[pulled] <- ifelse(home_trails, enr * sa, six * sa) * zz
        }
      }
    }
    gh <- stats::runif(n) < (1 - exp(-ph * dt))
    ga <- stats::runif(n) < (1 - exp(-pa * dt))
    if (s > late_start && any(trailing)) pulled_goals <- pulled_goals + sum((gh + ga)[pulled])
    hg <- hg + gh; ag <- ag + ga
  }
  tie <- hg == ag
  total <- hg + ag + tie
  list(total = total, reg_total = hg + ag, tie = tie, home = hg, away = ag, pulled_goals_per_game = pulled_goals / n)
}

sim_line_probs <- function(sim, line) {
  t <- sim$total
  c(over = mean(t > line), under = mean(t < line), push = mean(t == line))
}

# ---------------------------------------------------------------------
# 5. Calibration
# ---------------------------------------------------------------------
# (a) Pulled-goalie time is inferred from gaps between logged events, which
#     overstates it a little and so understates per-second 6v5/EN rates.
#     Scale both rates so simulated pulled-state goals match the observed
#     empty-net + 6-on-5 goals per game.
# (b) Scale base rates (kappa) so the mean simulated total matches actual
#     totals over recent games, using each game's real starters.
calibrate_v2 <- function(hist, as_of, gr, tm, dyn, n_games = 150, n_sims = 1500, seed = 7) {
  L <- dyn$league_base_per_team
  target <- dyn$emp_en_per_game + dyn$emp_6v5_per_game
  for (it in 1:2) {
    s <- simulate_game(L, L, dyn, n = 20000, seed = seed + it)
    ratio <- target / max(s$pulled_goals_per_game, 1e-6)
    ratio <- min(max(ratio, 0.7), 1.6)
    dyn$r_en <- dyn$r_en * ratio; dyn$r_6v5 <- dyn$r_6v5 * ratio
  }
  recent <- hist$meta[hist$meta$date < as_of & hist$meta$game_type == 2L, ]
  recent <- utils::tail(recent[order(recent$date), ], n_games)
  starters <- hist$goalies[hist$goalies$started, ]
  sid <- function(gid, side) starters$goalie_id[match(paste(gid, side), paste(starters$game_id, starters$side))]
  sim_mean <- base_sum <- numeric(nrow(recent))
  for (i in seq_len(nrow(recent))) {
    g <- recent[i, ]
    lam <- team_base_lambdas(tm, g$home, g$away, goalie_factor_for(gr, sid(g$game_id, "home")),
                             goalie_factor_for(gr, sid(g$game_id, "away")))
    sim_mean[i] <- mean(simulate_game(lam[["home"]], lam[["away"]], dyn, n = n_sims, seed = seed + i)$total)
    base_sum[i] <- sum(lam)
  }
  actual <- mean(recent$home_score + recent$away_score)
  # d(total)/d(base) is ~1 (late extras and ties barely move with base rate)
  kappa <- 1 + (actual - mean(sim_mean)) / mean(base_sum)
  tm$kappa <- min(max(kappa, 0.9), 1.15)
  dyn$calibration <- list(late_ratio_final = ratio, kappa = tm$kappa, recent_actual = actual,
                          recent_sim = mean(sim_mean), n_games = nrow(recent))
  list(tm = tm, dyn = dyn)
}
