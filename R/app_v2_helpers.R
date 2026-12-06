# ======================================================================
# Glue between the Shiny app (ESPN team names) and model v2 (NHL abbrevs).
# ======================================================================

TEAM_ABBREV <- c(
  anaheimducks = "ANA", bostonbruins = "BOS", buffalosabres = "BUF", calgaryflames = "CGY",
  carolinahurricanes = "CAR", chicagoblackhawks = "CHI", coloradoavalanche = "COL",
  columbusbluejackets = "CBJ", dallasstars = "DAL", detroitredwings = "DET",
  edmontonoilers = "EDM", floridapanthers = "FLA", losangeleskings = "LAK",
  minnesotawild = "MIN", montrealcanadiens = "MTL", nashvillepredators = "NSH",
  newjerseydevils = "NJD", newyorkislanders = "NYI", newyorkrangers = "NYR",
  ottawasenators = "OTT", philadelphiaflyers = "PHI", pittsburghpenguins = "PIT",
  sanjosesharks = "SJS", seattlekraken = "SEA", stlouisblues = "STL",
  tampabaylightning = "TBL", torontomapleleafs = "TOR", utah = "UTA",
  vancouvercanucks = "VAN", vegasgoldenknights = "VGK", washingtoncapitals = "WSH",
  winnipegjets = "WPG"
)

team_to_abbrev <- function(team_name) {
  key <- tolower(gsub("[^a-zA-Z0-9]", "", iconv(team_name, to = "ASCII//TRANSLIT")))
  if (key %in% c("utahhockeyclub", "utahmammoth")) key <- "utah"
  unname(TEAM_ABBREV[key])
}

# Goalies who have played for a team recently, most starts first.
team_goalie_choices <- function(hist, team, as_of = Sys.Date(), days = 120) {
  m <- hist$meta[hist$meta$date >= as_of - days, c("game_id", "date", "home", "away")]
  g <- hist$goalies[hist$goalies$game_id %in% m$game_id, ]
  mm <- m[match(g$game_id, m$game_id), ]
  g$team <- ifelse(g$side == "home", mm$home, mm$away)
  g <- g[g$team == team, ]
  if (!nrow(g)) return(data.frame(goalie_id = numeric(), name = character(), starts = integer()))
  s <- stats::aggregate(started ~ goalie_id, data = g, FUN = sum)
  s$name <- hist$goalie_names$name[match(s$goalie_id, hist$goalie_names$goalie_id)]
  s <- s[order(-s$started), ]
  data.frame(goalie_id = s$goalie_id, name = s$name, starts = s$started)
}

# Minimum EV (per 1u, after blending with the market) to call a pick.
V2_MIN_EV <- 0.04  # backtest: EV >= 4% at opening prices was the profitable band
DEFAULT_PRICE <- -110

# Resolve the starting goalie for one side: explicit choice > DailyFaceoff > none.
resolve_goalie <- function(fit, team, side, date, chosen_id = NULL) {
  if (!is.null(chosen_id) && !is.na(chosen_id) && nzchar(as.character(chosen_id))) {
    id <- as.numeric(chosen_id)
    nm <- fit$goalie_names$name[match(id, fit$goalie_names$goalie_id)]
    return(list(id = id, name = nm %||% "Selected goalie", status = "Manual"))
  }
  st <- starters_for_date(date)
  if (is.data.frame(st) && nrow(st)) {
    row <- st[st[[side]] == team, , drop = FALSE]
    if (nrow(row)) {
      nm <- row[[paste0(side, "_goalie")]][1]
      return(list(id = match_goalie_id(nm, team, fit$goalie_names), name = nm,
                  status = row[[paste0(side, "_status")]][1] %||% "Unconfirmed"))
    }
  }
  list(id = NA_real_, name = "Unknown (team average)", status = "None")
}

# Model v2 prediction in the shape the app expects (mirrors run_ou_prediction).
run_v2_prediction <- function(fit, home_team_raw, away_team_raw, game_date, vegas_total, line_source,
                              over_price = NA, under_price = NA,
                              home_goalie_choice = NULL, away_goalie_choice = NULL) {
  home <- team_to_abbrev(home_team_raw); away <- team_to_abbrev(away_team_raw)
  if (is.na(home) || is.na(away)) stop("Unknown team name: ", home_team_raw, " / ", away_team_raw)
  hg <- resolve_goalie(fit, home, "home", game_date, home_goalie_choice)
  ag <- resolve_goalie(fit, away, "away", game_date, away_goalie_choice)
  priced <- is.finite(over_price) && is.finite(under_price)
  op <- if (priced) over_price else DEFAULT_PRICE
  up <- if (priced) under_price else DEFAULT_PRICE
  pr <- predict_game_v2(fit, home, away, vegas_total, hg$id, ag$id, op, up, date = as.Date(game_date))
  best_over <- isTRUE(pr$ev_over >= pr$ev_under)
  best_ev <- max(pr$ev_over, pr$ev_under)
  lean <- if (best_ev > V2_MIN_EV) (if (best_over) "OVER" else "UNDER") else "NO EDGE"
  price <- if (best_over) op else up
  fmt_price <- function(p) ifelse(p > 0, paste0("+", p), as.character(p))
  matchup <- paste(away_team_raw, "at", home_team_raw)
  p_over <- pr$p_over * (1 - pr$p_push); p_under <- (1 - pr$p_over) * (1 - pr$p_push)
  gl <- function(g, f) sprintf("%s [%s] (goals-against factor %.3f)", g$name, g$status, f)
  details <- data.frame(
    Metric = c("Matchup", "Line", "Line Source", "Over / Under Price",
               "Away Goalie", "Home Goalie",
               "Base Scoring Rate Home (both goalies in)", "Base Scoring Rate Away (both goalies in)",
               "Model Expected Total (incl. EN, OT/SO)", "P(Tied After Regulation)",
               "P(OVER) Model", "P(OVER) Market (no-vig)", "P(OVER) Blended",
               "EV Over (per 1u)", "EV Under (per 1u)", "Raw-model EV Over / Under (not backtest-validated)", "Pick"),
    Value = c(matchup, vegas_total, line_source,
              if (priced) paste(fmt_price(op), "/", fmt_price(up)) else "not available (assuming -110)",
              gl(ag, pr$away_goalie_factor), gl(hg, pr$home_goalie_factor),
              round(pr$lam_home, 3), round(pr$lam_away, 3),
              round(pr$expected_total, 3), round(pr$p_tie_reg, 3),
              round(pr$p_over_model, 4), if (priced) round(pr$p_over_market, 4) else "n/a",
              round(pr$p_over, 4), round(pr$ev_over, 4), round(pr$ev_under, 4),
              paste(round(pr$ev_over_raw, 4), "/", round(pr$ev_under_raw, 4)),
              if (lean == "NO EDGE") "NO EDGE" else paste(lean, vegas_total, fmt_price(price))),
    stringsAsFactors = FALSE
  )
  list(
    matchup = matchup, vegas_total = vegas_total, line_source = line_source,
    prediction_label = if (lean == "NO EDGE") "NO EDGE" else paste(lean, vegas_total),
    lean = lean, expected_total = pr$expected_total,
    prob_over = p_over, prob_under = p_under, prob_push = pr$p_push,
    prob_over_model = pr$p_over_model, prob_over_market = pr$p_over_market,
    edge_strength = abs(p_over - p_under),
    ev = best_ev, price = price, priced = priced,
    home_goalie = hg$name, away_goalie = ag$name,
    home_goalie_status = hg$status, away_goalie_status = ag$status,
    total_dist = pr$total_dist,
    details = details
  )
}

# Memoised per-date fetches so the app doesn't hammer the sources.
.v2_cache <- new.env()
cached_fetch <- function(key, ttl_secs, fn) {
  hit <- .v2_cache[[key]]
  if (!is.null(hit) && difftime(Sys.time(), hit$at, units = "secs") < ttl_secs) return(hit$value)
  value <- tryCatch(fn(), error = function(e) data.frame())
  assign(key, list(at = Sys.time(), value = value), envir = .v2_cache)
  value
}
starters_for_date <- function(date) cached_fetch(paste0("starters_", date), 600, function() fetch_starting_goalies(date))
lines_for_date <- function(date) cached_fetch(paste0("lines_", date), 300, function() fetch_current_lines(date))
