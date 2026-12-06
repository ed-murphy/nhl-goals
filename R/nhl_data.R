# ======================================================================
# NHL API data layer: play-by-play summaries cached to disk.
#
# For every completed game we keep a compact summary (not the raw JSON):
#   meta        one row: ids, date, teams, final score, how it ended
#   goals       one row per goal: period, clock, score state, who was in net
#   state_time  seconds spent in each (period, P3 time bin, score diff,
#               home goalie in, away goalie in) state
#   goalies     shots/goals faced by each goalie, and who started
# ======================================================================

NHL_API_BASE <- "https://api-web.nhle.com/v1"
NHL_CACHE_DIR <- file.path("cache", "nhl")
NHL_SUMMARY_VERSION <- 2L
LATE_WINDOW_SECS <- 360  # final 6:00 of the third period is "late game"

`%||%` <- function(a, b) if (!is.null(a)) a else b

nhl_get_json <- function(path, simplify = TRUE) {
  url <- paste0(NHL_API_BASE, path)
  for (attempt in 1:3) {
    res <- tryCatch(httr::GET(url, httr::timeout(30)), error = function(e) NULL)
    if (!is.null(res) && httr::status_code(res) == 200) {
      return(jsonlite::fromJSON(httr::content(res, "text", encoding = "UTF-8"),
                                simplifyVector = simplify, flatten = simplify))
    }
    Sys.sleep(attempt)
  }
  NULL
}

# All game ids (regular season + playoffs) between two dates.
nhl_schedule_range <- function(start_date, end_date) {
  out <- list()
  d <- as.Date(start_date)
  while (d <= as.Date(end_date)) {
    js <- nhl_get_json(paste0("/schedule/", format(d, "%Y-%m-%d")), simplify = FALSE)
    if (is.null(js) || length(js$gameWeek) == 0) { d <- d + 7; next }
    for (day in js$gameWeek) {
      for (g in day$games) {
        out[[length(out) + 1]] <- data.frame(
          game_id = as.character(g$id),
          date = as.Date(day$date),
          game_type = as.integer(g$gameType),
          state = as.character(g$gameState),
          start_utc = as.character(g$startTimeUTC),
          home = as.character(g$homeTeam$abbrev),
          away = as.character(g$awayTeam$abbrev),
          home_name = paste(g$homeTeam$placeName$default %||% "", g$homeTeam$commonName$default %||% ""),
          away_name = paste(g$awayTeam$placeName$default %||% "", g$awayTeam$commonName$default %||% ""),
          stringsAsFactors = FALSE
        )
      }
    }
    d <- d + 7
  }
  if (length(out) == 0) return(data.frame())
  dplyr::bind_rows(out) %>%
    dplyr::distinct(game_id, .keep_all = TRUE) %>%
    dplyr::filter(date >= as.Date(start_date), date <= as.Date(end_date), game_type %in% c(2L, 3L))
}

mmss_to_sec <- function(x) {
  p <- strsplit(x, ":", fixed = TRUE)
  vapply(p, function(z) as.numeric(z[1]) * 60 + as.numeric(z[2]), numeric(1))
}

# Turn one raw play-by-play payload into the compact summary.
summarise_pbp <- function(js) {
  plays <- js$plays
  if (is.null(plays) || nrow(plays) == 0) return(NULL)
  plays <- plays[order(plays$sortOrder), , drop = FALSE]

  home_id <- js$homeTeam$id
  away_id <- js$awayTeam$id
  game_type <- as.integer(js$gameType)
  ptype <- plays$periodDescriptor.periodType
  period <- plays$periodDescriptor.number
  in_period <- mmss_to_sec(plays$timeInPeriod)
  sit <- plays$situationCode
  sit[is.na(sit) | nchar(sit) != 4] <- "1551"
  away_g_in <- substr(sit, 1, 1) == "1"
  home_g_in <- substr(sit, 4, 4) == "1"
  owner <- plays$details.eventOwnerTeamId %||% rep(NA, nrow(plays))
  goalie_id <- plays$details.goalieInNetId %||% rep(NA, nrow(plays))
  type <- plays$typeDescKey

  # Running score before each event (from home perspective).
  is_goal <- type == "goal" & ptype != "SO"
  home_goal <- is_goal & owner == home_id
  away_goal <- is_goal & owner == away_id
  home_before <- cumsum(home_goal) - home_goal
  away_before <- cumsum(away_goal) - away_goal
  diff_before <- home_before - away_before

  reg <- ptype == "REG"
  ot <- ptype == "OT"
  game_t <- ifelse(reg, (period - 1) * 1200 + in_period, NA_real_)

  # --- time spent in each state (state of an event persists until the next one)
  idx <- which(reg | ot)
  st <- NULL
  if (length(idx) > 1) {
    t_abs <- ifelse(reg, (period - 1) * 1200 + in_period, 3600 + (period - 4) * 1200 + in_period)
    t0 <- t_abs[idx]
    dur <- c(diff(t0), 0)
    same_period <- c(period[idx][-1] == period[idx][-length(idx)], FALSE)
    dur[!same_period | dur < 0] <- 0
    # state after an event: score after goal is applied
    diff_after <- (home_before + home_goal) - (away_before + away_goal)
    p_idx <- period[idx]
    rem <- ifelse(p_idx == 3 & reg[idx], 1200 - in_period[idx], NA_real_)
    st <- data.frame(
      period = ifelse(ot[idx], 4L, pmin(p_idx, 3L)),
      rem_bin = ifelse(!is.na(rem) & rem <= LATE_WINDOW_SECS, floor(pmax(rem - 1e-9, 0) / 10), -1L),
      home_diff = pmax(pmin(diff_after[idx], 4), -4),
      hg = home_g_in[idx], ag = away_g_in[idx],
      secs = dur
    )
    # the following event's situationCode can differ (e.g. goalie pulled at a
    # stoppage); use the *next* event's goalie state for the interval when the
    # current event is a stoppage/faceoff-type event.
    nxt <- c(idx[-1], idx[length(idx)])
    st$hg <- home_g_in[nxt]; st$ag <- away_g_in[nxt]
    st <- st[st$secs > 0, , drop = FALSE]
    st <- stats::aggregate(secs ~ period + rem_bin + home_diff + hg + ag, data = st, FUN = sum)
  }

  # --- goals
  gi <- which(is_goal)
  goals <- data.frame(
    period = ifelse(ot[gi], 4L, pmin(period[gi], 3L)),
    period_type = ptype[gi],
    game_t = game_t[gi],
    rem = ifelse(ptype[gi] == "REG" & period[gi] == 3, 1200 - in_period[gi], NA_real_),
    scorer = ifelse(owner[gi] == home_id, "home", "away"),
    home_diff_before = diff_before[gi],
    hg = home_g_in[gi], ag = away_g_in[gi],
    goalie_id = goalie_id[gi],
    stringsAsFactors = FALSE
  )

  # --- goalies: shots on goal + goals faced (non-empty-net, excludes shootout)
  shot_ev <- which((type %in% c("shot-on-goal", "goal")) & ptype != "SO" & !is.na(goalie_id))
  goalies <- NULL
  if (length(shot_ev) > 0) {
    g_df <- data.frame(
      goalie_id = goalie_id[shot_ev],
      side_faced = ifelse(owner[shot_ev] == home_id, "away", "home"),  # goalie's team
      goal = type[shot_ev] == "goal",
      ord = seq_along(shot_ev)
    )
    goalies <- g_df %>%
      dplyr::group_by(goalie_id, side = side_faced) %>%
      dplyr::summarise(shots = dplyr::n(), ga = sum(goal), first = min(ord), .groups = "drop") %>%
      dplyr::group_by(side) %>%
      dplyr::mutate(started = first == min(first)) %>%
      dplyr::ungroup() %>%
      dplyr::select(-first) %>%
      as.data.frame()
  }

  # --- unblocked shot attempts (Fenwick) for the expected-goals model
  xcol <- function(nm) if (nm %in% names(plays)) plays[[nm]] else rep(NA, nrow(plays))
  x <- xcol("details.xCoord"); y <- xcol("details.yCoord")
  stype <- xcol("details.shotType")
  def_side <- xcol("homeTeamDefendingSide")
  abs_t <- ifelse(reg, (period - 1) * 1200 + in_period, 3600 + (period - 4) * 300 + in_period)
  fen <- which(type %in% c("shot-on-goal", "missed-shot", "goal") & ptype != "SO" & !is.na(x) & !is.na(y))
  shots <- NULL
  if (length(fen)) {
    shooter_home <- owner[fen] == home_id
    # home attacks the net opposite the side it defends
    home_target <- ifelse(def_side[fen] == "right", -89, 89)
    target <- ifelse(shooter_home, home_target, -home_target)
    dx <- abs(target - x[fen]); dy <- abs(y[fen])
    sit_f <- sit[fen]
    own_sk <- ifelse(shooter_home, as.integer(substr(sit_f, 3, 3)), as.integer(substr(sit_f, 2, 2)))
    opp_sk <- ifelse(shooter_home, as.integer(substr(sit_f, 2, 2)), as.integer(substr(sit_f, 3, 3)))
    opp_g_in <- ifelse(shooter_home, away_g_in[fen], home_g_in[fen])
    own_g_in <- ifelse(shooter_home, home_g_in[fen], away_g_in[fen])
    # previous event (any type) for rebound / rush flags
    prev <- fen - 1L; prev[prev < 1] <- 1L
    gap <- abs_t[fen] - abs_t[prev]
    prev_shot_same <- type[prev] %in% c("shot-on-goal", "missed-shot", "blocked-shot") & owner[prev] == owner[fen]
    prev_x <- x[prev]
    prev_far <- !is.na(prev_x) & (abs(prev_x) < 25 | sign(prev_x) != sign(target))
    shots <- data.frame(
      side = ifelse(shooter_home, "home", "away"),
      period = ifelse(ot[fen], 4L, pmin(period[fen], 3L)),
      game_t = abs_t[fen],
      dist = sqrt(dx^2 + dy^2),
      angle = atan2(dy, pmax(dx, 0.5)) * 180 / pi,
      behind_net = abs(x[fen]) > 89,
      shot_type = ifelse(is.na(stype[fen]), "unknown", stype[fen]),
      rebound = prev_shot_same & gap <= 3,
      rush = !prev_shot_same & prev_far & gap <= 4,
      own_sk = own_sk, opp_sk = opp_sk,
      opp_g_in = opp_g_in, own_g_in = own_g_in,
      home_diff = diff_before[fen],
      goal = type[fen] == "goal",
      goalie_id = goalie_id[fen],
      stringsAsFactors = FALSE
    )
  }

  roster <- js$rosterSpots
  gnames <- NULL
  if (!is.null(roster) && nrow(roster) > 0) {
    gk <- roster[roster$positionCode == "G", , drop = FALSE]
    gnames <- data.frame(
      goalie_id = gk$playerId,
      name = paste(gk$firstName.default, gk$lastName.default),
      team = ifelse(gk$teamId == home_id, js$homeTeam$abbrev, js$awayTeam$abbrev),
      stringsAsFactors = FALSE
    )
  }

  meta <- data.frame(
    game_id = as.character(js$id),
    date = as.Date(js$gameDate),
    season = as.integer(js$season),
    game_type = game_type,
    home = js$homeTeam$abbrev, away = js$awayTeam$abbrev,
    home_score = as.integer(js$homeTeam$score), away_score = as.integer(js$awayTeam$score),
    last_period_type = js$gameOutcome$lastPeriodType %||% NA_character_,
    stringsAsFactors = FALSE
  )

  list(version = NHL_SUMMARY_VERSION, meta = meta, goals = goals, state_time = st,
       goalies = goalies, goalie_names = gnames, shots = shots)
}

cache_path_for <- function(game_id) file.path(NHL_CACHE_DIR, "games", paste0(game_id, ".rds"))

# Download + summarise any completed games not yet cached. Concurrent downloads.
update_game_cache <- function(game_ids, batch_size = 40, verbose = TRUE) {
  dir.create(file.path(NHL_CACHE_DIR, "games"), recursive = TRUE, showWarnings = FALSE)
  tmp_dir <- file.path(NHL_CACHE_DIR, "tmp")
  dir.create(tmp_dir, recursive = TRUE, showWarnings = FALSE)
  stale <- vapply(cache_path_for(game_ids), function(p) {
    !file.exists(p) || !identical(tryCatch(readRDS(p)$version, error = function(e) NULL), NHL_SUMMARY_VERSION)
  }, logical(1))
  todo <- game_ids[stale]
  if (verbose) cat("NHL cache:", length(game_ids) - length(todo), "cached,", length(todo), "to fetch\n")
  batches <- split(todo, ceiling(seq_along(todo) / batch_size))
  for (b in batches) {
    urls <- paste0(NHL_API_BASE, "/gamecenter/", b, "/play-by-play")
    dest <- file.path(tmp_dir, paste0(b, ".json"))
    res <- tryCatch(curl::multi_download(urls, dest, progress = FALSE), error = function(e) NULL)
    for (i in seq_along(b)) {
      if (!file.exists(dest[i])) next
      js <- tryCatch(jsonlite::fromJSON(dest[i], flatten = TRUE), error = function(e) NULL)
      unlink(dest[i])
      if (is.null(js) || !identical(js$gameState, "OFF") && !identical(js$gameState, "FINAL")) next
      s <- tryCatch(summarise_pbp(js), error = function(e) { if (verbose) cat("parse fail", b[i], conditionMessage(e), "\n"); NULL })
      if (!is.null(s)) saveRDS(s, cache_path_for(b[i]))
    }
    if (verbose) cat(".")
  }
  if (verbose) cat("\n")
  invisible(TRUE)
}

load_game_cache <- function(game_ids = NULL) {
  files <- if (is.null(game_ids)) {
    list.files(file.path(NHL_CACHE_DIR, "games"), pattern = "\\.rds$", full.names = TRUE)
  } else {
    p <- cache_path_for(game_ids); p[file.exists(p)]
  }
  items <- lapply(files, readRDS)
  items <- Filter(function(x) identical(x$version, NHL_SUMMARY_VERSION), items)
  tag <- function(name) dplyr::bind_rows(lapply(items, function(x) {
    df <- x[[name]]
    if (is.null(df) || nrow(df) == 0) return(NULL)
    df$game_id <- x$meta$game_id
    df
  }))
  list(
    meta = dplyr::bind_rows(lapply(items, `[[`, "meta")),
    goals = tag("goals"),
    state_time = tag("state_time"),
    goalies = tag("goalies"),
    shots = tag("shots"),
    goalie_names = dplyr::distinct(tag("goalie_names"), goalie_id, .keep_all = TRUE)
  )
}

# Convenience: make sure every completed game since start_date is cached, then load.
refresh_nhl_history <- function(start_date, end_date = Sys.Date() - 1, verbose = TRUE) {
  sched <- nhl_schedule_range(start_date, end_date)
  ids <- sched$game_id[sched$state %in% c("OFF", "FINAL")]
  update_game_cache(ids, verbose = verbose)
  load_game_cache(ids)
}
