library(httr)
library(jsonlite)
library(dplyr)
library(purrr)
library(shiny)
library(MASS)
library(lubridate)

# Helper for safe default
`%||%` <- function(a, b) if (!is.null(a)) a else b

# ======================================================================
# MODEL SETTINGS
# ======================================================================

RECENCY_HALFLIFE_DAYS <- 21
PRIOR_GAMES <- 8
MAX_GOALS_PROB <- 15
MIN_TEAM_GAMES_FOR_MODEL <- 20
CACHING_DAYS <- 90
MAX_NB_BLEND_WEIGHT <- 0.70

# --- Edge finding -------------------------------------------------------
# A pick is only made when the bet has positive expected value at the
# actual price offered (vig included), not merely when P(over) != P(under).
MIN_EV_FOR_PICK <- 0.02          # require >= 2% expected return per unit staked
DEFAULT_AMERICAN_PRICE <- -110   # assumed price when a feed gives a line but no odds
# How much to trust the model vs. the de-vigged market when forming the final
# probability. Sportsbook totals are sharp; a raw team model disagrees with them
# mostly through noise. This prior is updated from the prediction log once
# enough graded games exist (see estimate_model_market_weight()).
DEFAULT_MODEL_MARKET_WEIGHT <- 0.35
MODEL_WEIGHT_PRIOR_SD <- 0.15    # uncertainty of that prior (normal prior on the weight)
MIN_MODEL_MARKET_WEIGHT <- 0.10
MAX_MODEL_MARKET_WEIGHT <- 0.60
# Restrict line shopping to books you can actually bet (Odds API keys, e.g.
# c("fanduel", "draftkings")). Empty = consider every book returned.
BETTABLE_BOOKS <- character(0)

# --- Overtime handling --------------------------------------------------
# Games tied after regulation always add exactly one goal (OT winner or
# shootout winner), which stacks probability on odd totals. Independent
# Poisson/NB under-predicts regulation ties, so the tie rate is inflated by a
# factor estimated from data, shrunk toward this prior.
PRIOR_TIE_INFLATION <- 1.12
TIE_INFLATION_PRIOR_GAMES <- 300
MIN_TIE_INFLATION <- 0.85
MAX_TIE_INFLATION <- 1.40
HISTORY_DAYS <- 90
SCHEDULE_INITIAL_LOOKAHEAD_DAYS <- 7
SCHEDULE_MAX_LOOKAHEAD_DAYS <- 45
SCHEDULE_LOOKAHEAD_STEP_DAYS <- 7
PREDICTION_LOG_PATH <- "prediction_log.csv"
HISTORY_DISPLAY_COUNT <- 10

# ======================================================================
# PART 1: DATA SCRAPING & HELPERS
# ======================================================================

get_espn_scoreboard <- function(date) {
  url <- paste0("https://site.api.espn.com/apis/site/v2/sports/hockey/nhl/scoreboard?dates=", date)
  res <- httr::GET(url)
  stop_for_status(res)
  jsonlite::fromJSON(content(res, "text", encoding = "UTF-8"), flatten = FALSE)
}

parse_espn_datetime <- function(x) {
  if (is.null(x) || length(x) == 0 || is.na(x[[1]]) || x[[1]] == "") {
    return(as.POSIXct(NA))
  }

  raw <- as.character(x[[1]])

  # ESPN may send varying ISO-like time formats depending on endpoint context.
  parsed <- suppressWarnings(ymd_hms(raw, tz = "UTC", quiet = TRUE))
  if (is.na(parsed)) parsed <- suppressWarnings(ymd_hm(raw, tz = "UTC", quiet = TRUE))
  if (is.na(parsed)) parsed <- suppressWarnings(as.POSIXct(raw, format = "%Y-%m-%dT%H:%MZ", tz = "UTC"))
  if (is.na(parsed)) parsed <- suppressWarnings(as.POSIXct(raw, format = "%Y-%m-%dT%H:%M:%SZ", tz = "UTC"))

  parsed
}

parse_total_from_text <- function(x) {
  if (is.null(x) || length(x) == 0 || is.na(x[[1]]) || x[[1]] == "") {
    return(NA_real_)
  }

  txt <- as.character(x[[1]])

  # Prefer explicit Over/Under markers when present.
  ou_match <- regexec("(?i)(?:o\\s*/\\s*u|over\\s*/\\s*under|total)\\s*([0-9]+(?:\\.[0-9]+)?)", txt, perl = TRUE)
  pieces <- regmatches(txt, ou_match)[[1]]
  if (length(pieces) >= 2) {
    value <- suppressWarnings(as.numeric(pieces[2]))
    if (is.finite(value) && value >= 2 && value <= 15) return(value)
  }

  # Fallback: first plausible total-like number in expected NHL range.
  all_nums <- gregexpr("[0-9]+(?:\\.[0-9]+)?", txt, perl = TRUE)
  raw_vals <- regmatches(txt, all_nums)[[1]]
  if (length(raw_vals) == 0) return(NA_real_)
  vals <- suppressWarnings(as.numeric(raw_vals))
  vals <- vals[is.finite(vals) & vals >= 2 & vals <= 15]
  if (length(vals) == 0) return(NA_real_)
  vals[1]
}

unwrap_singleton <- function(x) {
  while (is.list(x) && !is.data.frame(x) && length(x) == 1 && is.null(names(x))) {
    x <- x[[1]]
  }
  x
}

# Safely read a (possibly nested) field from a list / 1-row data.frame.
pluck_first <- function(x, ...) {
  path <- c(...)
  for (nm in path) {
    x <- unwrap_singleton(x)
    if (is.null(x)) return(NULL)
    if (is.data.frame(x)) {
      if (!nm %in% names(x) || nrow(x) == 0) return(NULL)
      x <- x[[nm]]
      if (!is.data.frame(x) && length(x) > 0) x <- x[[1]]
    } else if (is.list(x)) {
      x <- x[[nm]]
    } else {
      return(NULL)
    }
  }
  x <- unwrap_singleton(x)
  if (is.null(x) || length(x) == 0) return(NULL)
  x
}

# ESPN event status. With fromJSON(flatten = FALSE), `events$status` is a nested
# data.frame column (clock, period, type{completed, state, detail, ...}); with
# other parse paths it can be a list. Handle both.
get_event_status <- function(game) {
  st <- game$status
  if (is.list(st) && !is.data.frame(st)) st <- unwrap_singleton(st)

  as_scalar <- function(v, cast) {
    if (is.null(v) || length(v) == 0) return(cast(NA))
    suppressWarnings(cast(v[[1]]))
  }

  completed <- as_scalar(
    pluck_first(st, "type", "completed") %||% (if (is.data.frame(st)) st[["type.completed"]]),
    as.logical
  )
  state <- as_scalar(
    pluck_first(st, "type", "state") %||% (if (is.data.frame(st)) st[["type.state"]]),
    as.character
  )
  description <- as_scalar(
    pluck_first(st, "type", "description") %||% (if (is.data.frame(st)) st[["type.description"]]),
    as.character
  )
  detail <- as_scalar(
    pluck_first(st, "type", "detail") %||% pluck_first(st, "type", "shortDetail") %||%
      (if (is.data.frame(st)) st[["type.detail"]] %||% st[["type.shortDetail"]]),
    as.character
  )
  period <- as_scalar(pluck_first(st, "period"), as.numeric)

  list(
    completed = completed,
    state = state,
    description = description,
    detail = detail,
    period = period
  )
}

# A game went past regulation if ESPN reports a 4th+ period, an OT/SO final,
# or any team has more than three period line scores.
detect_overtime <- function(status_info, competitors) {
  if (is.finite(status_info$period) && status_info$period > 3) return(TRUE)
  detail <- status_info$detail
  if (!is.na(detail) && grepl("\\b(OT|SO|[0-9]OT)\\b", detail, ignore.case = FALSE)) return(TRUE)

  if (is.data.frame(competitors) && "linescores" %in% names(competitors)) {
    n_periods <- vapply(competitors$linescores, function(ls) {
      ls <- unwrap_singleton(ls)
      if (is.data.frame(ls)) nrow(ls) else if (is.list(ls)) length(ls) else 0L
    }, numeric(1))
    if (length(n_periods) > 0 && any(n_periods > 3)) return(TRUE)
  }
  FALSE
}

# Over/under prices posted alongside the ESPN total (if present).
extract_espn_total_prices <- function(comp) {
  odds_obj <- unwrap_singleton(comp$odds)
  out <- list(over_price = NA_real_, under_price = NA_real_, provider = NA_character_)
  if (is.null(odds_obj)) return(out)

  num <- function(v) {
    if (is.null(v) || length(v) == 0) return(NA_real_)
    v <- suppressWarnings(as.numeric(gsub("[^0-9.+-]", "", as.character(v[[1]]))))
    if (is.finite(v) && abs(v) >= 100) v else NA_real_
  }
  out$over_price <- num(pluck_first(odds_obj, "overOdds") %||%
    pluck_first(odds_obj, "total", "over", "close", "odds"))
  out$under_price <- num(pluck_first(odds_obj, "underOdds") %||%
    pluck_first(odds_obj, "total", "under", "close", "odds"))
  provider <- pluck_first(odds_obj, "provider", "name")
  if (!is.null(provider)) out$provider <- as.character(provider[[1]])
  out
}

extract_vegas_total_from_comp <- function(comp) {
  parse_total_candidate <- function(candidate) {
    if (is.null(candidate) || length(candidate) == 0) return(NA_real_)

    numeric_direct <- suppressWarnings(as.numeric(candidate[[1]]))
    if (is.finite(numeric_direct) && numeric_direct >= 2 && numeric_direct <= 15) {
      return(numeric_direct)
    }

    parse_total_from_text(candidate[[1]])
  }

  # Try flattened columns first.
  flat_candidates <- c("odds.overUnder", "odds.total", "overUnder", "total")
  for (nm in flat_candidates) {
    if (!is.null(comp[[nm]])) {
      value <- parse_total_candidate(comp[[nm]])
      if (is.finite(value)) return(value)
    }
  }

  # With fromJSON(flatten = FALSE) `comp$odds` is a list column: an unnamed
  # list wrapping the provider data.frame. Unwrap it before looking up fields.
  odds_obj <- unwrap_singleton(comp$odds)
  if (is.null(odds_obj)) return(NA_real_)

  if (is.data.frame(odds_obj) && nrow(odds_obj) > 0) {
    for (nm in c("overUnder", "total", "details")) {
      if (!is.null(odds_obj[[nm]])) {
        value <- parse_total_candidate(odds_obj[[nm]])
        if (is.finite(value)) return(value)
      }
    }
  }

  if (is.list(odds_obj)) {
    for (nm in c("overUnder", "total", "details")) {
      if (!is.null(odds_obj[[nm]])) {
        value <- parse_total_candidate(odds_obj[[nm]])
        if (is.finite(value)) return(value)
      }
    }
  }

  NA_real_
}

resolve_events_frame <- function(obj) {
  if (is.data.frame(obj) && "id" %in% names(obj)) {
    return(obj)
  }
  if (is.list(obj) && !is.data.frame(obj) && !is.null(obj$events)) {
    return(resolve_events_frame(obj$events))
  }
  if (is.list(obj) && !is.data.frame(obj)) {
    # Assume it's a list of event objects, transpose to get data.frame
    transposed <- purrr::transpose(obj)
    df <- as.data.frame(transposed, stringsAsFactors = FALSE)
    return(df)
  }
  NULL
}

extract_games_from_json <- function(js) {
  events <- resolve_events_frame(js$events) %||% resolve_events_frame(js)
  if (is.null(events) || !is.data.frame(events) || nrow(events) == 0) {
    return(NULL)
  }

  map_dfr(seq_len(nrow(events)), function(i) {
    game <- events[i, , drop = FALSE]
    status_info <- get_event_status(game)
    completed <- isTRUE(status_info$completed)

    if (is.null(game$competitions) || length(game$competitions) == 0) return(NULL)
    comp <- game$competitions[[1]]
    if (is.null(comp$competitors) || length(comp$competitors) == 0) return(NULL)
    competitors <- comp$competitors[[1]]
    if (!is.data.frame(competitors)) return(NULL)
    home <- dplyr::filter(competitors, homeAway == "home")
    away <- dplyr::filter(competitors, homeAway == "away")
    if (nrow(home) != 1 || nrow(away) != 1) return(NULL)

    home_team_name <- home$team$displayName %||% NA
    away_team_name <- away$team$displayName %||% NA
    home_score <- suppressWarnings(as.numeric(home$score %||% NA))
    away_score <- suppressWarnings(as.numeric(away$score %||% NA))
    game_date <- as.Date(substr(game$date[[1]] %||% NA, 1, 10))

    # Historical model should only train on completed games.
    # If completion status is unavailable, keep only clearly finished past games with real scores.
    if (!isTRUE(completed)) {
      has_scores <- is.finite(home_score) && is.finite(away_score)
      is_past_date <- !is.na(game_date) && game_date < Sys.Date()
      plausible_final <- has_scores && (home_score + away_score) > 0
      if (!(is_past_date && plausible_final)) return(NULL)
    }

    # Regulation score: an OT/SO game was tied after 60 minutes and the winner
    # was credited exactly one extra goal.
    went_ot <- detect_overtime(status_info, competitors)
    home_reg <- home_score
    away_reg <- away_score
    if (went_ot && is.finite(home_score) && is.finite(away_score) && home_score != away_score) {
      if (home_score > away_score) home_reg <- home_score - 1 else away_reg <- away_score - 1
    }

    data.frame(
      game_id = as.character(game$id[[1]] %||% NA),
      date = game_date,
      home_team = home_team_name[[1]],
      away_team = away_team_name[[1]],
      home_goals = home_score[[1]],
      away_goals = away_score[[1]],
      went_ot = went_ot,
      home_reg_goals = home_reg[[1]],
      away_reg_goals = away_reg[[1]],
      stringsAsFactors = FALSE
    )
  })
}

extract_schedule_from_json <- function(js) {
  events <- resolve_events_frame(js$events) %||% resolve_events_frame(js)
  if (is.null(events) || !is.data.frame(events) || nrow(events) == 0) {
    return(NULL)
  }

  map_dfr(seq_len(nrow(events)), function(i) {
    game <- events[i, , drop = FALSE]

    if (is.null(game$competitions) || length(game$competitions) == 0) return(NULL)
    comp <- game$competitions[[1]]
    if (is.null(comp$competitors) || length(comp$competitors) == 0) return(NULL)
    competitors <- comp$competitors[[1]]
    if (!is.data.frame(competitors)) return(NULL)

    home <- dplyr::filter(competitors, homeAway == "home")
    away <- dplyr::filter(competitors, homeAway == "away")
    if (nrow(home) != 1 || nrow(away) != 1) return(NULL)

    start_utc <- parse_espn_datetime(game$date[[1]] %||% NA)
    if (is.na(start_utc)) {
      start_local <- as.POSIXct(NA)
      game_date <- as.Date(NA)
    } else {
      start_local <- with_tz(start_utc, tzone = "America/New_York")
      game_date <- as.Date(start_local, tz = "America/New_York")
    }

    status_info <- get_event_status(game)
    completed <- isTRUE(status_info$completed)
    state <- status_info$state
    status_text <- status_info$description

    vegas_total <- extract_vegas_total_from_comp(comp)
    espn_prices <- extract_espn_total_prices(comp)

    data.frame(
      game_id = as.character(game$id[[1]] %||% NA),
      game_date = game_date,
      start_time_utc = start_utc,
      start_time_local = start_local,
      home_team = home$team$displayName[[1]] %||% NA,
      away_team = away$team$displayName[[1]] %||% NA,
      completed = completed,
      state = state,
      status_text = status_text,
      vegas_total = vegas_total,
      vegas_over_price = espn_prices$over_price,
      vegas_under_price = espn_prices$under_price,
      vegas_provider = espn_prices$provider,
      stringsAsFactors = FALSE
    )
  })
}

get_nhl_data_for_dates <- function(dates) {
  if (!is.vector(dates) || !is.character(dates)) {
    stop("Input 'dates' must be a vector of dates in 'YYYYMMDD' character format.")
  }

  all_games_list <- purrr::map(dates, function(date) {
    message(paste("Fetching data for:", date))
    js <- tryCatch(
      get_espn_scoreboard(date),
      error = function(e) {
        suppressWarnings(message(paste("Error fetching data for", date, ":", conditionMessage(e))))
        NULL
      }
    )
    if (is.null(js)) return(NULL)

    games_df <- tryCatch(
      extract_games_from_json(js),
      error = function(e) {
        suppressWarnings(message(paste("Error extracting games for", date, ":", conditionMessage(e))))
        NULL
      }
    )
    games_df
  })

  bind_rows(all_games_list)
}

get_nhl_schedule_for_dates <- function(dates) {
  if (!is.vector(dates) || !is.character(dates)) {
    stop("Input 'dates' must be a vector of dates in 'YYYYMMDD' character format.")
  }

  all_schedule_list <- purrr::map(dates, function(date) {
    message(paste("Fetching schedule for:", date))
    js <- tryCatch(
      get_espn_scoreboard(date),
      error = function(e) {
        suppressWarnings(message(paste("Error fetching schedule for", date, ":", conditionMessage(e))))
        NULL
      }
    )
    if (is.null(js)) return(NULL)

    schedule_df <- tryCatch(
      extract_schedule_from_json(js),
      error = function(e) {
        suppressWarnings(message(paste("Error extracting schedule for", date, ":", conditionMessage(e))))
        NULL
      }
    )
    schedule_df
  })

  schedule_df <- bind_rows(all_schedule_list)
  if (is.null(schedule_df) || nrow(schedule_df) == 0) {
    return(empty_schedule_df())
  }

  schedule_df %>%
    dplyr::filter(!is.na(game_id), !is.na(home_team), !is.na(away_team)) %>%
    dplyr::distinct(game_id, .keep_all = TRUE) %>%
    dplyr::arrange(start_time_utc)
}

fetch_game_vegas_total <- function(game_id, game_date) {
  if (is.null(game_id) || length(game_id) == 0 || is.na(game_id[[1]])) return(NA_real_)
  if (is.null(game_date) || length(game_date) == 0 || is.na(game_date[[1]])) return(NA_real_)

  date_str <- format(as.Date(game_date[[1]]), "%Y%m%d")
  js <- tryCatch(
    get_espn_scoreboard(date_str),
    error = function(e) NULL
  )
  if (is.null(js)) return(NA_real_)

  fresh <- tryCatch(
    extract_schedule_from_json(js),
    error = function(e) NULL
  )
  if (is.null(fresh) || nrow(fresh) == 0) return(NA_real_)

  value <- fresh %>%
    dplyr::filter(game_id == as.character(game_id[[1]])) %>%
    dplyr::slice(1) %>%
    dplyr::pull(vegas_total)

  if (length(value) == 0) return(NA_real_)
  as.numeric(value[[1]])
}

american_to_prob <- function(price) {
  price <- suppressWarnings(as.numeric(price))
  ifelse(!is.finite(price) | abs(price) < 100, NA_real_,
    ifelse(price < 0, (-price) / ((-price) + 100), 100 / (price + 100)))
}

american_to_decimal <- function(price) {
  price <- suppressWarnings(as.numeric(price))
  ifelse(!is.finite(price) | abs(price) < 100, NA_real_,
    ifelse(price < 0, 1 + 100 / (-price), 1 + price / 100))
}

format_american <- function(price) {
  price <- suppressWarnings(as.numeric(price))
  ifelse(!is.finite(price), "n/a", ifelse(price > 0, paste0("+", round(price)), as.character(round(price))))
}

normalize_team_name <- function(team_name) {
  if (is.null(team_name) || length(team_name) == 0 || is.na(team_name[[1]])) return(NA_character_)
  value <- as.character(team_name[[1]])
  value <- tolower(gsub("[^a-zA-Z0-9]", "", value))

  # Unify known naming variants across feeds.
  if (value %in% c("utahhockeyclub", "utahmammoth")) value <- "utah"

  value
}

fetch_total_from_odds_api <- function(home_team, away_team, game_date, return_meta = FALSE) {
  result <- list(total = NA_real_, reason = "unknown", book = NA_character_, quotes = data.frame())

  api_key <- Sys.getenv("ODDS_API_KEY", "")
  if (api_key == "") {
    result$reason <- "ODDS_API_KEY is not set."
    return(if (return_meta) result else result$total)
  }
  if (is.null(game_date) || length(game_date) == 0 || is.na(game_date[[1]])) {
    result$reason <- "Selected game has no valid date."
    return(if (return_meta) result else result$total)
  }

  api_get_json <- function(url, query) {
    res <- tryCatch(httr::GET(url, query = query), error = function(e) NULL)
    if (is.null(res)) {
      return(list(ok = FALSE, status = NA_integer_, body = NULL, reason = "request failed before receiving a response"))
    }
    status <- httr::status_code(res)
    if (status != 200) {
      return(list(ok = FALSE, status = status, body = NULL, reason = paste("HTTP", status)))
    }
    body <- tryCatch(
      jsonlite::fromJSON(httr::content(res, "text", encoding = "UTF-8"), simplifyVector = FALSE),
      error = function(e) NULL
    )
    if (is.null(body)) {
      return(list(ok = FALSE, status = status, body = NULL, reason = "invalid JSON response"))
    }
    list(ok = TRUE, status = status, body = body, reason = "ok")
  }

  extract_total_quotes_from_bookmakers <- function(bookmakers) {
    if (!is.list(bookmakers) || length(bookmakers) == 0) return(data.frame())
    quotes <- list()
    for (book in bookmakers) {
      book_key_raw <- book$key %||% ""
      if (length(book_key_raw) == 0) book_key_raw <- ""
      book_key <- as.character(book_key_raw[[1]])
      book_title_raw <- book$title %||% book_key
      if (length(book_title_raw) == 0) book_title_raw <- book_key
      book_title <- as.character(book_title_raw[[1]])
      markets <- book$markets
      if (!is.list(markets) || length(markets) == 0) next
      for (market in markets) {
        market_key_raw <- market$key %||% ""
        if (length(market_key_raw) == 0) market_key_raw <- ""
        market_key <- as.character(market_key_raw[[1]])
        # Use main totals market only to avoid alternate-line contamination.
        if (!isTRUE(market_key %in% c("totals"))) next
        outcomes <- market$outcomes
        if (!is.list(outcomes) || length(outcomes) == 0) next
        for (outcome in outcomes) {
          pt_raw <- outcome$point %||% NA_real_
          if (length(pt_raw) == 0) pt_raw <- NA_real_
          pt <- suppressWarnings(as.numeric(pt_raw[[1]]))

          side_raw <- outcome$name %||% NA_character_
          if (length(side_raw) == 0) side_raw <- NA_character_
          side <- tolower(as.character(side_raw[[1]]))

          price_raw <- outcome$price %||% NA_real_
          if (length(price_raw) == 0) price_raw <- NA_real_
          price <- suppressWarnings(as.numeric(price_raw[[1]]))

          if (!is.finite(pt) || pt < 2 || pt > 15) next
          if (!isTRUE(side %in% c("over", "under"))) next

          quotes[[length(quotes) + 1]] <- data.frame(
            book_key = book_key,
            book_title = book_title,
            market_key = market_key,
            point = pt,
            side = side,
            price = price,
            stringsAsFactors = FALSE
          )
        }
      }
    }
    if (length(quotes) == 0) return(data.frame())
    dplyr::bind_rows(quotes)
  }

  choose_half_goal_total <- function(quotes_df) {
    if (is.null(quotes_df) || nrow(quotes_df) == 0) return(NA_real_)

    frac <- abs(quotes_df$point - floor(quotes_df$point))
    half_quotes <- quotes_df[abs(frac - 0.5) < 1e-8, , drop = FALSE]
    if (nrow(half_quotes) > 0) {
      return(stats::median(half_quotes$point))
    }

    # If only integer points exist, keep the integer total closest to fair pricing.
    point_summary <- quotes_df %>%
      dplyr::mutate(implied_prob = vapply(price, american_to_prob, numeric(1))) %>%
      dplyr::filter(is.finite(implied_prob)) %>%
      dplyr::group_by(point) %>%
      dplyr::summarise(
        over_prob_raw = mean(implied_prob[side == "over"], na.rm = TRUE),
        under_prob_raw = mean(implied_prob[side == "under"], na.rm = TRUE),
        n_over = sum(side == "over"),
        n_under = sum(side == "under"),
        n = n(),
        .groups = "drop"
      ) %>%
      dplyr::mutate(
        has_both = n_over > 0 & n_under > 0,
        over_prob_fair = dplyr::if_else(
          has_both & (over_prob_raw + under_prob_raw) > 0,
          over_prob_raw / (over_prob_raw + under_prob_raw),
          dplyr::if_else(n_over > 0, over_prob_raw, 1 - under_prob_raw)
        ),
        dist_to_even = abs(over_prob_fair - 0.5)
      ) %>%
      dplyr::arrange(dist_to_even, dplyr::desc(n))

    if (nrow(point_summary) == 0) return(NA_real_)

    best <- point_summary[1, ]
    base_point <- as.numeric(best$point)
    if (!is.finite(base_point)) return(NA_real_)
    pmin(pmax(base_point, 2), 15)
  }

  pick_book_total <- function(quotes_df) {
    if (is.null(quotes_df) || nrow(quotes_df) == 0) {
      return(list(total = NA_real_, book = NA_character_))
    }

    quotes_df$book_key <- tolower(as.character(quotes_df$book_key))
    quotes_df$book_title <- as.character(quotes_df$book_title)
    missing_title <- is.na(quotes_df$book_title) | quotes_df$book_title == ""
    quotes_df$book_title[missing_title] <- quotes_df$book_key[missing_title]

    fanduel_quotes <- quotes_df[quotes_df$book_key == "fanduel", , drop = FALSE]
    if (nrow(fanduel_quotes) > 0) {
      fanduel_total <- choose_half_goal_total(fanduel_quotes)
      if (is.finite(fanduel_total)) {
        return(list(total = fanduel_total, book = "FanDuel"))
      }
    }

    fallback_priority <- c(
      "draftkings",
      "betmgm",
      "caesars",
      "betrivers",
      "espnbet",
      "fanatics",
      "hardrockbet",
      "sportsbet",
      "tabtouch",
      "williamhill",
      "betfair_ex_uk",
      "betfair_ex_au",
      "onexbet",
      "marathonbet"
    )

    grouped <- split(quotes_df, quotes_df$book_key, drop = TRUE)
    fallback <- lapply(names(grouped), function(book_key) {
      q <- grouped[[book_key]]
      total <- choose_half_goal_total(q)
      title <- unique(q$book_title)
      title <- title[!is.na(title) & nzchar(title)]
      if (length(title) == 0) title <- book_key
      rank <- match(book_key, fallback_priority)
      if (is.na(rank)) rank <- length(fallback_priority) + 1
      data.frame(
        book_key = as.character(book_key),
        book_title = as.character(title[[1]]),
        total = as.numeric(total),
        n_quotes = nrow(q),
        rank = as.integer(rank),
        stringsAsFactors = FALSE
      )
    })

    fallback_df <- dplyr::bind_rows(fallback) %>%
      dplyr::filter(is.finite(total)) %>%
      dplyr::arrange(rank, dplyr::desc(n_quotes), book_title)

    if (nrow(fallback_df) == 0) {
      return(list(total = NA_real_, book = NA_character_))
    }

    list(
      total = as.numeric(fallback_df$total[[1]]),
      book = as.character(fallback_df$book_title[[1]])
    )
  }

  primary_regions <- "us"
  fallback_regions <- "us,uk,eu,au"
  target_date <- as.Date(game_date[[1]])
  target_home <- normalize_team_name(home_team)
  target_away <- normalize_team_name(away_team)

  # 1) Find event via events endpoint (more reliable matching payload).
  events_resp <- api_get_json(
    "https://api.the-odds-api.com/v4/sports/icehockey_nhl/events",
    query = list(apiKey = api_key, dateFormat = "iso")
  )
  if (!events_resp$ok || !is.list(events_resp$body) || length(events_resp$body) == 0) {
    result$reason <- paste("events endpoint failed:", events_resp$reason)
    return(if (return_meta) result else result$total)
  }

  events <- events_resp$body
  event <- purrr::detect(events, function(evt) {
    evt_home <- normalize_team_name(evt$home_team %||% NA_character_)
    evt_away <- normalize_team_name(evt$away_team %||% NA_character_)
    evt_time <- parse_espn_datetime(evt$commence_time %||% NA)
    evt_date <- as.Date(evt_time)
    teams_match <- (
      identical(evt_home, target_home) && identical(evt_away, target_away)
    ) || (
      identical(evt_home, target_away) && identical(evt_away, target_home)
    )
    date_match <- !is.na(evt_date) && !is.na(target_date) && abs(as.numeric(evt_date - target_date)) <= 1
    teams_match && date_match
  })

  fetch_sport_quotes_by_team <- function(regions_value) {
    sport_resp <- api_get_json(
      "https://api.the-odds-api.com/v4/sports/icehockey_nhl/odds",
      query = list(
        apiKey = api_key,
        regions = regions_value,
        markets = "h2h,totals",
        oddsFormat = "american",
        dateFormat = "iso"
      )
    )
    if (!sport_resp$ok || !is.list(sport_resp$body) || length(sport_resp$body) == 0) {
      return(data.frame())
    }
    sport_event <- purrr::detect(sport_resp$body, function(evt) {
      evt_home <- normalize_team_name(evt$home_team %||% NA_character_)
      evt_away <- normalize_team_name(evt$away_team %||% NA_character_)
      evt_time <- parse_espn_datetime(evt$commence_time %||% NA)
      evt_date <- as.Date(evt_time)
      teams_match <- (
        identical(evt_home, target_home) && identical(evt_away, target_away)
      ) || (
        identical(evt_home, target_away) && identical(evt_away, target_home)
      )
      date_match <- !is.na(evt_date) && !is.na(target_date) && abs(as.numeric(evt_date - target_date)) <= 1
      teams_match && date_match
    })
    if (is.null(sport_event)) return(data.frame())
    extract_total_quotes_from_bookmakers(sport_event$bookmakers)
  }

  if (is.null(event) || is.null(event$id) || length(event$id) == 0) {
    # Event not in /events endpoint — try sport-level odds endpoint with team matching.
    quotes <- data.frame()
    for (reg in unique(c(primary_regions, fallback_regions))) {
      sq <- fetch_sport_quotes_by_team(reg)
      if (is.data.frame(sq) && nrow(sq) > 0) {
        quotes <- sq
        break
      }
    }
    if (!is.data.frame(quotes) || nrow(quotes) == 0) {
      result$reason <- "No matching event found in Odds API events or sport-level odds endpoints."
      return(if (return_meta) result else result$total)
    }
    picked <- pick_book_total(quotes)
    result$total <- picked$total
    result$book  <- picked$book
    result$quotes <- quotes
    result$reason <- "ok (sport-level fallback)"
    return(if (return_meta) result else result$total)
  }

  event_id <- as.character(event$id[[1]])

  fetch_event_quotes <- function(regions_value) {
    odds_resp <- api_get_json(
      paste0("https://api.the-odds-api.com/v4/sports/icehockey_nhl/events/", event_id, "/odds"),
      query = list(
        apiKey = api_key,
        regions = regions_value,
        # Some plans return totals only when h2h is also requested.
        markets = "h2h,totals",
        oddsFormat = "american",
        dateFormat = "iso"
      )
    )
    if (!odds_resp$ok || is.null(odds_resp$body)) {
      return(list(quotes = data.frame(), reason = paste("event odds endpoint failed:", odds_resp$reason)))
    }
    quotes <- extract_total_quotes_from_bookmakers(odds_resp$body$bookmakers)
    list(quotes = quotes, reason = "ok")
  }

  fetch_sport_quotes <- function(regions_value) {
    sport_resp <- api_get_json(
      "https://api.the-odds-api.com/v4/sports/icehockey_nhl/odds",
      query = list(
        apiKey = api_key,
        regions = regions_value,
        markets = "h2h,totals",
        oddsFormat = "american",
        dateFormat = "iso"
      )
    )
    if (!sport_resp$ok || !is.list(sport_resp$body) || length(sport_resp$body) == 0) {
      return(data.frame())
    }
    sport_event <- purrr::detect(sport_resp$body, function(evt) {
      as.character(evt$id %||% "") == event_id
    })
    if (is.null(sport_event)) return(data.frame())
    extract_total_quotes_from_bookmakers(sport_event$bookmakers)
  }

  # 2) Pull odds for matched event. Try US first, then broaden regions.
  query_regions <- unique(c(primary_regions, fallback_regions))
  quotes <- data.frame()
  last_reason <- "no quotes"
  for (reg in query_regions) {
    eq <- fetch_event_quotes(reg)
    last_reason <- eq$reason
    if (is.data.frame(eq$quotes) && nrow(eq$quotes) > 0) {
      quotes <- eq$quotes
      break
    }
  }
  if (!is.data.frame(quotes) || nrow(quotes) == 0) {
    for (reg in query_regions) {
      sq <- fetch_sport_quotes(reg)
      if (is.data.frame(sq) && nrow(sq) > 0) {
        quotes <- sq
        break
      }
    }
  }

  if (!is.data.frame(quotes) || nrow(quotes) == 0) {
    result$reason <- paste0(
      "Matched event but no totals quotes from Odds API. Last response: ",
      last_reason,
      ". Checked regions: ",
      paste(query_regions, collapse = ", "),
      "."
    )
    return(if (return_meta) result else result$total)
  }

  selected_total <- pick_book_total(quotes)
  if (!is.finite(selected_total$total)) {
    result$reason <- "Unable to derive a sportsbook total from available odds quotes."
    return(if (return_meta) result else result$total)
  }

  result$total <- selected_total$total
  result$book <- selected_total$book
  result$quotes <- quotes
  result$reason <- "ok"
  if (return_meta) return(result)
  result$total
}

generate_date_range <- function(start_date, end_date) {
  dates <- seq(
    as.Date(start_date, format = "%Y%m%d"),
    as.Date(end_date, format = "%Y%m%d"),
    by = "day"
  )
  format(dates, "%Y%m%d")
}

build_schedule_card_choices <- function(schedule_df) {
  if (is.null(schedule_df) || nrow(schedule_df) == 0) {
    return(character(0))
  }

  labels <- purrr::map_chr(seq_len(nrow(schedule_df)), function(i) {
    row <- schedule_df[i, ]
    game_date <- if (!is.na(row$game_date)) {
      row$game_date
    } else if (!is.na(row$start_time_local)) {
      as.Date(row$start_time_local, tz = "America/New_York")
    } else {
      as.Date(NA)
    }
    date_label <- if (!is.na(game_date)) format(game_date, "%m/%d/%Y") else "TBD"
    paste0(date_label, " \u2014 ", row$away_team, " at ", row$home_team)
  })

  stats::setNames(schedule_df$game_id, labels)
}

empty_schedule_df <- function() {
  data.frame(
    game_id = character(),
    game_date = as.Date(character()),
    start_time_utc = as.POSIXct(character()),
    start_time_local = as.POSIXct(character()),
    home_team = character(),
    away_team = character(),
    completed = logical(),
    state = character(),
    status_text = character(),
    vegas_total = numeric(),
    vegas_over_price = numeric(),
    vegas_under_price = numeric(),
    vegas_provider = character(),
    stringsAsFactors = FALSE
  )
}

fetch_upcoming_schedule <- function(
  start_date = Sys.Date(),
  initial_days = SCHEDULE_INITIAL_LOOKAHEAD_DAYS,
  max_days = SCHEDULE_MAX_LOOKAHEAD_DAYS,
  step_days = SCHEDULE_LOOKAHEAD_STEP_DAYS
) {
  lookahead_days <- initial_days
  last_window <- empty_schedule_df()
  end_date <- start_date + initial_days

  while (lookahead_days <= max_days) {
    end_date <- start_date + lookahead_days
    dates <- generate_date_range(format(start_date, "%Y%m%d"), format(end_date, "%Y%m%d"))

    cat(paste("CACHING: Scraping NHL schedule from", start_date, "to", end_date, "\n"))
    schedule <- get_nhl_schedule_for_dates(dates) %>%
      dplyr::mutate(game_date = dplyr::coalesce(game_date, as.Date(start_time_local, tz = "America/New_York"))) %>%
      dplyr::filter(!completed, !is.na(game_date), game_date >= start_date) %>%
      dplyr::arrange(game_date, start_time_local)

    last_window <- schedule
    if (nrow(schedule) > 0) {
      return(list(schedule = schedule, lookahead_days = lookahead_days, end_date = end_date))
    }

    lookahead_days <- lookahead_days + step_days
  }

  list(schedule = last_window, lookahead_days = max_days, end_date = end_date)
}

# ======================================================================
# CACHING SECTION
# ======================================================================

END_DATE <- Sys.Date()
START_DATE <- END_DATE - CACHING_DAYS
CACHED_DATES <- generate_date_range(format(START_DATE, "%Y%m%d"), format(END_DATE, "%Y%m%d"))

cat(paste("CACHING: Scraping", CACHING_DAYS, "days of historical data from", START_DATE, "to", END_DATE, "\n"))
CACHED_HISTORICAL_DATA <- get_nhl_data_for_dates(CACHED_DATES)

if (is.null(CACHED_HISTORICAL_DATA) || nrow(CACHED_HISTORICAL_DATA) == 0) {
  cat("WARNING: Historical caching failed. CACHED_HISTORICAL_DATA is empty.\n")
  CACHED_HISTORICAL_DATA <- data.frame(
    game_id = character(),
    date = as.Date(character()),
    home_team = character(),
    away_team = character(),
    home_goals = numeric(),
    away_goals = numeric(),
    stringsAsFactors = FALSE
  )
} else {
  cat(paste("CACHING: Successfully cached", nrow(CACHED_HISTORICAL_DATA), "games.\n"))
}

SCHEDULE_START <- Sys.Date()
schedule_fetch <- fetch_upcoming_schedule(
  start_date = SCHEDULE_START,
  initial_days = SCHEDULE_INITIAL_LOOKAHEAD_DAYS,
  max_days = SCHEDULE_MAX_LOOKAHEAD_DAYS,
  step_days = SCHEDULE_LOOKAHEAD_STEP_DAYS
)
UPCOMING_SCHEDULE <- schedule_fetch$schedule
SCHEDULE_LOOKAHEAD_USED <- schedule_fetch$lookahead_days
SCHEDULE_WINDOW_END <- schedule_fetch$end_date

if (is.null(UPCOMING_SCHEDULE) || nrow(UPCOMING_SCHEDULE) == 0) {
  cat("WARNING: No upcoming games found in schedule cache.\n")
  UPCOMING_SCHEDULE <- empty_schedule_df()
} else {
  cat(paste("CACHING: Successfully cached", nrow(UPCOMING_SCHEDULE), "upcoming games.\n"))
}

CACHED_UNTIL <- format(END_DATE, "%B %d, %Y")
SCHEDULE_CARD_CHOICES <- build_schedule_card_choices(UPCOMING_SCHEDULE)
DEFAULT_GAME <- if (nrow(UPCOMING_SCHEDULE) > 0) UPCOMING_SCHEDULE$game_id[1] else ""

# ======================================================================
# PART 2: MODEL FUNCTIONS
# ======================================================================

# Regulation scores are only trusted when OT detection evidently worked
# (roughly a fifth of NHL games go past regulation; ~0% means detection failed).
has_regulation_data <- function(df) {
  if (is.null(df) || nrow(df) == 0) return(FALSE)
  if (!all(c("went_ot", "home_reg_goals", "away_reg_goals") %in% names(df))) return(FALSE)
  mean(df$went_ot %in% TRUE) >= 0.05
}

build_stacked_games <- function(df, use_regulation = FALSE) {
  if (use_regulation) {
    df <- df %>%
      dplyr::mutate(home_goals = home_reg_goals, away_goals = away_reg_goals)
  }
  home_data <- df %>%
    dplyr::mutate(is_home = TRUE) %>%
    dplyr::select(
      game_id, date,
      goals_scored = home_goals, goals_conceded = away_goals,
      team = home_team, opponent = away_team, is_home
    )
  away_data <- df %>%
    dplyr::mutate(is_home = FALSE) %>%
    dplyr::select(
      game_id, date,
      goals_scored = away_goals, goals_conceded = home_goals,
      team = away_team, opponent = home_team, is_home
    )

  bind_rows(home_data, away_data) %>%
    dplyr::mutate(
      team = purrr::map_chr(team, normalize_team_name),
      opponent = purrr::map_chr(opponent, normalize_team_name)
    ) %>%
    dplyr::filter(
      !is.na(goals_scored),
      !is.na(goals_conceded),
      !is.na(team),
      !is.na(opponent),
      team != "",
      opponent != ""
    )
}

compute_team_strengths <- function(stacked_df, weights = NULL, prior_games = PRIOR_GAMES) {
  if (nrow(stacked_df) == 0) {
    stop("No completed games found to compute team strengths.")
  }

  if (is.null(weights) || length(weights) != nrow(stacked_df)) {
    weights <- rep(1, nrow(stacked_df))
  }

  league_mu <- stats::weighted.mean(stacked_df$goals_scored, w = weights, na.rm = TRUE)
  if (!is.finite(league_mu) || league_mu <= 0) league_mu <- 3

  team_stats <- stacked_df %>%
    dplyr::mutate(.w = weights) %>%
    dplyr::group_by(team) %>%
    dplyr::summarise(
      games = n(),
      eff_games = sum(.w, na.rm = TRUE),
      goals_for = sum(goals_scored * .w, na.rm = TRUE),
      goals_against = sum(goals_conceded * .w, na.rm = TRUE),
      .groups = "drop"
    ) %>%
    dplyr::mutate(
      smoothed_for = (goals_for + prior_games * league_mu) / (eff_games + prior_games),
      smoothed_against = (goals_against + prior_games * league_mu) / (eff_games + prior_games),
      attack_ratio = smoothed_for / league_mu,
      defense_ratio = smoothed_against / league_mu
    )

  home_mask <- stacked_df$is_home
  home_mu <- stats::weighted.mean(stacked_df$goals_scored[home_mask], w = weights[home_mask], na.rm = TRUE)
  away_mu <- stats::weighted.mean(stacked_df$goals_scored[!home_mask], w = weights[!home_mask], na.rm = TRUE)
  home_adv <- ifelse(is.finite(away_mu) && away_mu > 0, home_mu / away_mu, 1)
  home_adv <- pmin(pmax(home_adv, 0.8), 1.25)

  list(
    league_mu = league_mu,
    home_adv = home_adv,
    team_stats = team_stats
  )
}

lookup_team_stat <- function(team_stats, team_name, column_name, default_value) {
  row_idx <- which(team_stats$team == team_name)
  if (length(row_idx) == 0) return(default_value)

  value <- team_stats[[column_name]][row_idx[1]]
  if (is.na(value) || !is.finite(value)) return(default_value)
  value
}

build_count_model <- function(df) {
  if (is.null(df) || nrow(df) == 0) {
    stop("Input data frame is empty or NULL. Cannot train model.")
  }

  use_regulation <- has_regulation_data(df)
  stacked_df <- build_stacked_games(df, use_regulation = use_regulation)
  if (nrow(stacked_df) < MIN_TEAM_GAMES_FOR_MODEL) {
    stop(
      paste(
        "Insufficient completed games to train model. Need at least",
        MIN_TEAM_GAMES_FOR_MODEL,
        "team-games."
      )
    )
  }

  latest_date <- max(stacked_df$date, na.rm = TRUE)
  days_ago <- as.numeric(latest_date - stacked_df$date)
  recency_weight <- 0.5^(days_ago / RECENCY_HALFLIFE_DAYS)
  recency_weight[!is.finite(recency_weight)] <- 1

  strengths <- compute_team_strengths(stacked_df, weights = recency_weight)

  nb_model <- tryCatch(
    suppressWarnings(MASS::glm.nb(
      goals_scored ~ team + opponent + is_home,
      data = stacked_df,
      weights = recency_weight,
      control = glm.control(maxit = 100)
    )),
    error = function(e) NULL
  )

  # NHL goals are close to Poisson (often slightly under-dispersed), where
  # glm.nb either fails or sends theta to infinity. Keep the team/opponent GLM
  # either way: fall back to a Poisson GLM rather than dropping it.
  theta <- if (!is.null(nb_model) && is.finite(nb_model$theta) && nb_model$theta < 1000) nb_model$theta else NA_real_
  if (is.null(nb_model)) {
    nb_model <- tryCatch(
      suppressWarnings(stats::glm(
        goals_scored ~ team + opponent + is_home,
        data = stacked_df,
        weights = recency_weight,
        family = stats::poisson(),
        control = glm.control(maxit = 100)
      )),
      error = function(e) NULL
    )
  }

  model_obj <- list(
    nb_model = nb_model,
    theta = theta,
    strengths = strengths,
    use_regulation = use_regulation,
    tie_inflation = 1,
    ot_rate = if (use_regulation) mean(df$went_ot %in% TRUE) else NA_real_,
    n_games = nrow(df)
  )

  if (use_regulation) {
    model_obj$tie_inflation <- estimate_tie_inflation(model_obj, df)
  }

  model_obj
}

team_goal_pmf <- function(lambda, theta = NA_real_, goals = 0:MAX_GOALS_PROB) {
  if (is.finite(theta) && theta > 0) {
    dnbinom(goals, mu = lambda, size = theta)
  } else {
    dpois(goals, lambda)
  }
}

# Regulation ties are more common than independent scoring implies (teams
# protect a tie late; trailing teams pull the goalie, which also feeds the
# empty-net tail). Measure observed / predicted regulation tie rate in the
# training window, then shrink toward the prior.
estimate_tie_inflation <- function(model_obj, df) {
  games <- df %>%
    dplyr::filter(is.finite(home_reg_goals), is.finite(away_reg_goals))
  if (nrow(games) == 0) return(PRIOR_TIE_INFLATION)

  home_norm <- purrr::map_chr(games$home_team, normalize_team_name)
  away_norm <- purrr::map_chr(games$away_team, normalize_team_name)

  predicted_tie <- purrr::map2_dbl(home_norm, away_norm, function(h, a) {
    lam <- predict_strength_based(model_obj, h, a)
    sum(team_goal_pmf(lam$home_lambda, model_obj$theta) * team_goal_pmf(lam$away_lambda, model_obj$theta))
  })
  observed_tie <- games$home_reg_goals == games$away_reg_goals

  expected_ties <- sum(predicted_tie)
  if (!is.finite(expected_ties) || expected_ties <= 0) return(PRIOR_TIE_INFLATION)
  raw_ratio <- sum(observed_tie) / expected_ties

  n <- nrow(games)
  shrunk <- (n * raw_ratio + TIE_INFLATION_PRIOR_GAMES * PRIOR_TIE_INFLATION) /
    (n + TIE_INFLATION_PRIOR_GAMES)
  pmin(pmax(shrunk, MIN_TIE_INFLATION), MAX_TIE_INFLATION)
}

# Full distribution of the final (book-graded) total. When the model is trained
# on regulation goals, ties after 60 minutes get exactly one extra goal.
total_goals_pmf <- function(home_lambda, away_lambda, theta = NA_real_, ot_adjust = FALSE, tie_inflation = 1) {
  goals <- 0:MAX_GOALS_PROB
  m <- outer(team_goal_pmf(home_lambda, theta, goals), team_goal_pmf(away_lambda, theta, goals))
  m <- m / max(sum(m), 1e-12)
  totals <- outer(goals, goals, FUN = `+`)

  if (ot_adjust) {
    is_tie <- row(m) == col(m)
    p_tie <- sum(m[is_tie])
    if (p_tie > 0 && p_tie < 1) {
      new_tie <- pmin(p_tie * tie_inflation, 0.6)
      m[is_tie] <- m[is_tie] * new_tie / p_tie
      m[!is_tie] <- m[!is_tie] * (1 - new_tie) / (1 - p_tie)
    }
    totals[is_tie] <- totals[is_tie] + 1
  }

  pmf <- numeric(2 * MAX_GOALS_PROB + 2)
  agg <- tapply(as.vector(m), as.vector(totals), sum)
  pmf[as.integer(names(agg)) + 1] <- as.numeric(agg)
  pmf
}

line_outcome_probs <- function(pmf, line) {
  k <- seq_along(pmf) - 1
  list(
    over = sum(pmf[k > line + 1e-9]),
    under = sum(pmf[k < line - 1e-9]),
    push = sum(pmf[abs(k - line) < 1e-9])
  )
}

pmf_mean <- function(pmf) sum((seq_along(pmf) - 1) * pmf)

predict_strength_based <- function(model_obj, home_team, away_team) {
  strengths <- model_obj$strengths
  team_stats <- strengths$team_stats

  home_attack <- lookup_team_stat(team_stats, home_team, "attack_ratio", 1)
  away_attack <- lookup_team_stat(team_stats, away_team, "attack_ratio", 1)
  home_defense <- lookup_team_stat(team_stats, home_team, "defense_ratio", 1)
  away_defense <- lookup_team_stat(team_stats, away_team, "defense_ratio", 1)
  home_games <- lookup_team_stat(team_stats, home_team, "games", 0)
  away_games <- lookup_team_stat(team_stats, away_team, "games", 0)

  home_lambda <- strengths$league_mu * strengths$home_adv * home_attack * away_defense
  away_lambda <- strengths$league_mu * (1 / strengths$home_adv) * away_attack * home_defense

  # Keep sparse-sample predictions in a realistic range.
  home_lambda <- pmin(pmax(home_lambda, 0.4), 8.5)
  away_lambda <- pmin(pmax(away_lambda, 0.4), 8.5)

  reliability <- pmin(1, min(home_games, away_games) / 12)

  list(
    home_lambda = home_lambda,
    away_lambda = away_lambda,
    reliability = reliability,
    home_games = home_games,
    away_games = away_games
  )
}

predict_expected_goals <- function(model_obj, home_team, away_team) {
  baseline <- predict_strength_based(model_obj, home_team, away_team)

  use_nb <- FALSE
  nb_home <- NA_real_
  nb_away <- NA_real_

  if (!is.null(model_obj$nb_model)) {
    if (home_team %in% model_obj$nb_model$xlevels$team && away_team %in% model_obj$nb_model$xlevels$opponent) {
      predict_df <- data.frame(
        team = factor(c(home_team, away_team), levels = model_obj$nb_model$xlevels$team),
        opponent = factor(c(away_team, home_team), levels = model_obj$nb_model$xlevels$opponent),
        is_home = c(TRUE, FALSE)
      )

      nb_lambda <- tryCatch(
        predict(model_obj$nb_model, predict_df, type = "response"),
        error = function(e) c(NA_real_, NA_real_)
      )

      if (length(nb_lambda) == 2 && all(is.finite(nb_lambda)) && all(nb_lambda > 0)) {
        use_nb <- TRUE
        nb_home <- nb_lambda[1]
        nb_away <- nb_lambda[2]
      }
    }
  }

  blend_weight <- ifelse(use_nb, pmin(baseline$reliability, MAX_NB_BLEND_WEIGHT), 0)
  home_lambda <- if (use_nb) blend_weight * nb_home + (1 - blend_weight) * baseline$home_lambda else baseline$home_lambda
  away_lambda <- if (use_nb) blend_weight * nb_away + (1 - blend_weight) * baseline$away_lambda else baseline$away_lambda

  list(
    home_lambda = home_lambda,
    away_lambda = away_lambda,
    theta = model_obj$theta,
    blend_weight = blend_weight,
    home_games = baseline$home_games,
    away_games = baseline$away_games
  )
}

calculate_over_under_prob <- function(home_lambda, away_lambda, vegas_total, theta = NA_real_,
                                      ot_adjust = FALSE, tie_inflation = 1) {
  pmf <- total_goals_pmf(home_lambda, away_lambda, theta, ot_adjust, tie_inflation)
  pr <- line_outcome_probs(pmf, vegas_total)
  total_prob <- max(pr$under + pr$over + pr$push, 1e-12)

  use_nb <- is.finite(theta) && theta > 0
  list(
    prob_under = pr$under / total_prob,
    prob_over = pr$over / total_prob,
    prob_push = pr$push / total_prob,
    expected_total_goals = pmf_mean(pmf),
    scoring_dist = paste0(
      ifelse(use_nb, "Negative Binomial", "Poisson"),
      ifelse(ot_adjust, " (regulation) + OT/SO goal", "")
    )
  )
}

# ======================================================================
# PART 3: MARKET, EDGE & MASTER WRAPPER
# ======================================================================

prob_to_american <- function(p) {
  ifelse(!is.finite(p) | p <= 0 | p >= 1, NA_real_,
    ifelse(p >= 0.5, -100 * p / (1 - p), 100 * (1 - p) / p))
}

# Two-sided quote at a single line (used when a feed gives a line without the
# full book-by-book odds, e.g. the ESPN total).
make_line_quotes <- function(total, over_price = NA_real_, under_price = NA_real_, book = "Consensus") {
  if (!is.finite(total)) return(data.frame())
  over_price <- suppressWarnings(as.numeric(over_price))
  under_price <- suppressWarnings(as.numeric(under_price))
  if (!is.finite(over_price) || abs(over_price) < 100) over_price <- DEFAULT_AMERICAN_PRICE
  if (!is.finite(under_price) || abs(under_price) < 100) under_price <- DEFAULT_AMERICAN_PRICE
  book <- if (is.null(book) || length(book) == 0 || is.na(book[[1]]) || !nzchar(book[[1]])) "Consensus" else as.character(book[[1]])
  data.frame(
    book_key = tolower(gsub("[^A-Za-z0-9]", "", book)),
    book_title = book,
    market_key = "totals",
    point = c(total, total),
    side = c("over", "under"),
    price = c(over_price, under_price),
    stringsAsFactors = FALSE
  )
}

clean_quotes <- function(quotes) {
  if (is.null(quotes) || !is.data.frame(quotes) || nrow(quotes) == 0) return(data.frame())
  needed <- c("book_key", "book_title", "point", "side", "price")
  if (!all(needed %in% names(quotes))) return(data.frame())
  quotes %>%
    dplyr::mutate(
      book_key = tolower(as.character(book_key)),
      book_title = dplyr::if_else(is.na(book_title) | book_title == "", book_key, as.character(book_title)),
      point = suppressWarnings(as.numeric(point)),
      side = tolower(as.character(side)),
      price = suppressWarnings(as.numeric(price))
    ) %>%
    dplyr::filter(
      is.finite(point), point >= 2, point <= 15,
      side %in% c("over", "under"),
      is.finite(price), abs(price) >= 100
    ) %>%
    dplyr::distinct(book_key, point, side, .keep_all = TRUE)
}

# De-vig each book that quotes both sides of `line` and take the median
# no-vig P(over | no push). This is the market's opinion of the game.
market_consensus_at_line <- function(quotes, line) {
  out <- list(fair_over = 0.5, n_books = 0L, assumed = TRUE)
  quotes <- clean_quotes(quotes)
  if (nrow(quotes) == 0 || !is.finite(line)) return(out)

  paired <- quotes %>%
    dplyr::filter(abs(point - line) < 1e-9) %>%
    dplyr::mutate(implied = american_to_prob(price)) %>%
    dplyr::group_by(book_key) %>%
    dplyr::summarise(
      p_over = implied[side == "over"][1],
      p_under = implied[side == "under"][1],
      .groups = "drop"
    ) %>%
    dplyr::filter(is.finite(p_over), is.finite(p_under), (p_over + p_under) > 0) %>%
    dplyr::mutate(fair_over = p_over / (p_over + p_under))

  if (nrow(paired) == 0) return(out)
  list(fair_over = stats::median(paired$fair_over), n_books = nrow(paired), assumed = FALSE)
}

# Scale both teams' scoring rates until the model's distribution reproduces the
# market's no-vig P(over) at the line. The scaled distribution is the market's
# implied scoring environment expressed in the model's shape.
solve_market_scale <- function(home_lambda, away_lambda, line, fair_over, theta, ot_adjust, tie_inflation) {
  f <- function(s) {
    pr <- line_outcome_probs(total_goals_pmf(home_lambda * s, away_lambda * s, theta, ot_adjust, tie_inflation), line)
    pr$over / max(pr$over + pr$under, 1e-12) - fair_over
  }
  lo <- 0.4
  hi <- 2.5
  f_lo <- f(lo)
  f_hi <- f(hi)
  if (!is.finite(f_lo) || !is.finite(f_hi)) return(1)
  if (f_lo >= 0) return(lo)
  if (f_hi <= 0) return(hi)
  stats::uniroot(f, c(lo, hi), tol = 1e-7)$root
}

# Expected value of every available quote under the final probability
# distribution. EV is per unit staked; pushes refund the stake.
evaluate_quotes <- function(quotes, pmf) {
  quotes <- clean_quotes(quotes)
  if (length(BETTABLE_BOOKS) > 0) {
    quotes <- quotes[quotes$book_key %in% tolower(BETTABLE_BOOKS), , drop = FALSE]
  }
  if (nrow(quotes) == 0) return(data.frame())

  probs <- lapply(quotes$point, function(pt) line_outcome_probs(pmf, pt))
  p_over <- vapply(probs, function(p) p$over, numeric(1))
  p_under <- vapply(probs, function(p) p$under, numeric(1))
  p_push <- vapply(probs, function(p) p$push, numeric(1))

  quotes %>%
    dplyr::mutate(
      p_win = ifelse(side == "over", p_over, p_under),
      p_lose = ifelse(side == "over", p_under, p_over),
      p_push = p_push,
      decimal = american_to_decimal(price),
      ev = p_win * (decimal - 1) - p_lose,
      fair_price = prob_to_american(p_win / pmax(p_win + p_lose, 1e-12))
    ) %>%
    dplyr::filter(is.finite(ev)) %>%
    dplyr::arrange(dplyr::desc(ev))
}

run_ou_prediction <- function(home_team, away_team, vegas_total, filtered_data, line_source = "Unknown",
                              home_team_display = home_team, away_team_display = away_team,
                              quotes = NULL, model_obj = NULL,
                              model_weight = DEFAULT_MODEL_MARKET_WEIGHT) {
  if (is.null(model_obj)) {
    if (is.null(filtered_data) || nrow(filtered_data) < 10) {
      stop(
        paste(
          "Insufficient data (scraped:",
          nrow(filtered_data),
          "games) to train a reliable model. Select a different historical window."
        )
      )
    }
    message(paste("Training model for", away_team, "at", home_team))
    model_obj <- build_count_model(filtered_data)
  }

  lambdas <- predict_expected_goals(model_obj, home_team, away_team)
  theta <- lambdas$theta
  ot_adjust <- isTRUE(model_obj$use_regulation)
  tie_inflation <- model_obj$tie_inflation %||% 1

  quotes <- clean_quotes(quotes)
  if (nrow(quotes) == 0) quotes <- make_line_quotes(vegas_total, book = line_source)

  # 1) Pure model view.
  model_probs <- calculate_over_under_prob(lambdas$home_lambda, lambdas$away_lambda, vegas_total, theta, ot_adjust, tie_inflation)

  # 2) Market view (no-vig) expressed in the same distributional shape.
  consensus <- market_consensus_at_line(quotes, vegas_total)
  market_scale <- solve_market_scale(
    lambdas$home_lambda, lambdas$away_lambda, vegas_total, consensus$fair_over,
    theta, ot_adjust, tie_inflation
  )
  market_total <- pmf_mean(total_goals_pmf(
    lambdas$home_lambda * market_scale, lambdas$away_lambda * market_scale, theta, ot_adjust, tie_inflation
  ))

  # 3) Final view: shrink the model toward the market.
  model_weight <- pmin(pmax(model_weight, 0), 1)
  final_scale <- model_weight * 1 + (1 - model_weight) * market_scale
  final_home <- lambdas$home_lambda * final_scale
  final_away <- lambdas$away_lambda * final_scale
  final_pmf <- total_goals_pmf(final_home, final_away, theta, ot_adjust, tie_inflation)
  probabilities <- calculate_over_under_prob(final_home, final_away, vegas_total, theta, ot_adjust, tie_inflation)

  # 4) Price every quote (line shopping) and keep the best.
  bets <- evaluate_quotes(quotes, final_pmf)
  best <- if (nrow(bets) > 0) bets[1, ] else NULL
  best_ev <- if (!is.null(best)) best$ev else NA_real_

  lean <- if (!is.null(best) && is.finite(best_ev) && best_ev >= MIN_EV_FOR_PICK) toupper(best$side) else "NO EDGE"
  matchup <- paste(away_team_display, "at", home_team_display)
  prediction_label <- if (lean == "NO EDGE") {
    "NO EDGE"
  } else {
    paste0(lean, " ", best$point, " (", format_american(best$price), " ", best$book_title, ")")
  }

  bet_side <- if (!is.null(best)) toupper(best$side) else NA_character_
  bet_line <- if (!is.null(best)) best$point else NA_real_
  bet_price <- if (!is.null(best)) best$price else NA_real_
  bet_book <- if (!is.null(best)) best$book_title else NA_character_
  bet_win_prob <- if (!is.null(best)) best$p_win else NA_real_
  bet_fair_price <- if (!is.null(best)) best$fair_price else NA_real_

  quote_table <- if (nrow(bets) > 0) {
    bets %>%
      dplyr::transmute(
        Book = book_title,
        Bet = paste(toupper(side), point),
        Price = format_american(price),
        `Model Win %` = sprintf("%.1f%%", 100 * p_win),
        `Fair Price` = format_american(fair_price),
        EV = sprintf("%+.1f%%", 100 * ev)
      )
  } else {
    NULL
  }

  details_df <- data.frame(
    Metric = c(
      "Matchup",
      "Consensus Line",
      "Line Source",
      "Books De-vigged for Market View",
      "Market No-Vig P(OVER)",
      "Market Implied Total",
      "Model Expected Total (raw)",
      "Model P(OVER) (raw)",
      "Model Weight vs Market",
      "Final Expected Total",
      "Final P(OVER)",
      "Final P(UNDER)",
      "Final P(PUSH)",
      "Best Bet",
      "Best Bet Win Prob",
      "Best Bet Fair Price",
      "Best Bet EV",
      "Model Lean",
      if (ot_adjust) "Predicted Home Goals (regulation)" else "Predicted Home Goals",
      if (ot_adjust) "Predicted Away Goals (regulation)" else "Predicted Away Goals",
      "Model Blend Weight (NB)",
      "Regulation Tie Inflation",
      "Sample Size (Home Team Games)",
      "Sample Size (Away Team Games)",
      "Scoring Distribution"
    ),
    Value = c(
      matchup,
      vegas_total,
      line_source,
      if (consensus$assumed) paste0("0 (assumed fair at ", format_american(DEFAULT_AMERICAN_PRICE), ")") else consensus$n_books,
      round(consensus$fair_over, 4),
      round(market_total, 3),
      round(model_probs$expected_total_goals, 3),
      round(model_probs$prob_over, 4),
      round(model_weight, 3),
      round(probabilities$expected_total_goals, 3),
      round(probabilities$prob_over, 4),
      round(probabilities$prob_under, 4),
      round(probabilities$prob_push, 4),
      if (!is.null(best)) paste0(bet_side, " ", bet_line, " ", format_american(bet_price), " (", bet_book, ")") else "n/a",
      round(bet_win_prob, 4),
      format_american(bet_fair_price),
      if (is.finite(best_ev)) sprintf("%+.2f%%", 100 * best_ev) else "n/a",
      lean,
      round(final_home, 3),
      round(final_away, 3),
      round(lambdas$blend_weight, 3),
      if (ot_adjust) round(tie_inflation, 3) else "n/a (OT not detected in data)",
      lambdas$home_games,
      lambdas$away_games,
      probabilities$scoring_dist
    ),
    stringsAsFactors = FALSE
  )

  list(
    matchup = matchup,
    vegas_total = vegas_total,
    line_source = line_source,
    prediction_label = prediction_label,
    lean = lean,
    expected_total = probabilities$expected_total_goals,
    model_total = model_probs$expected_total_goals,
    market_total = market_total,
    market_fair_over = consensus$fair_over,
    model_prob_over = model_probs$prob_over,
    model_weight = model_weight,
    prob_over = probabilities$prob_over,
    prob_under = probabilities$prob_under,
    prob_push = probabilities$prob_push,
    edge_strength = best_ev,
    ev = best_ev,
    bet_side = bet_side,
    bet_line = bet_line,
    bet_price = bet_price,
    bet_book = bet_book,
    bet_win_prob = bet_win_prob,
    bet_fair_price = bet_fair_price,
    quote_table = quote_table,
    details = details_df
  )
}

# ======================================================================
# PREDICTION LOG
# ======================================================================

empty_prediction_log <- function() {
  data.frame(
    game_id = character(),
    game_date = as.Date(character()),
    home_team = character(),
    away_team = character(),
    vegas_total = numeric(),
    line_source = character(),
    expected_total = numeric(),
    prob_over = numeric(),
    prob_under = numeric(),
    lean = character(),
    prediction_label = character(),
    predicted_at = character(),
    model_total = numeric(),
    market_total = numeric(),
    market_fair_over = numeric(),
    bet_side = character(),
    bet_line = numeric(),
    bet_price = numeric(),
    bet_book = character(),
    ev = numeric(),
    stringsAsFactors = FALSE
  )
}

# Bring any log (including ones written before the EV columns existed) to the
# current schema so rbind/joins never fail.
conform_prediction_log <- function(df) {
  template <- empty_prediction_log()
  if (is.null(df) || nrow(df) == 0) return(template)
  for (nm in names(template)) {
    if (!nm %in% names(df)) {
      df[[nm]] <- if (inherits(template[[nm]], "Date")) as.Date(NA) else methods::as(NA, class(template[[nm]]))
    }
  }
  df$game_id <- as.character(df$game_id)
  df$game_date <- as.Date(df$game_date)
  for (nm in names(template)) {
    if (is.numeric(template[[nm]])) df[[nm]] <- suppressWarnings(as.numeric(df[[nm]]))
    if (is.character(template[[nm]])) df[[nm]] <- as.character(df[[nm]])
  }
  df[, names(template), drop = FALSE]
}

read_prediction_log <- function(path = PREDICTION_LOG_PATH) {
  if (!file.exists(path)) return(empty_prediction_log())
  tryCatch({
    df <- read.csv(path, stringsAsFactors = FALSE, colClasses = c(game_id = "character"))
    conform_prediction_log(df)
  }, error = function(e) {
    cat(paste("WARNING: Could not read prediction log:", conditionMessage(e), "\n"))
    empty_prediction_log()
  })
}

save_prediction_log <- function(log_df, path = PREDICTION_LOG_PATH) {
  tryCatch(
    write.csv(conform_prediction_log(log_df), path, row.names = FALSE),
    error = function(e) {
      cat(paste("WARNING: Could not save prediction log:", conditionMessage(e), "\n"))
    }
  )
}

prediction_log_row <- function(game_id, game_date, home_team, away_team, result) {
  conform_prediction_log(data.frame(
    game_id = as.character(game_id),
    game_date = as.Date(game_date),
    home_team = home_team,
    away_team = away_team,
    vegas_total = result$vegas_total,
    line_source = result$line_source,
    expected_total = result$expected_total,
    prob_over = result$prob_over,
    prob_under = result$prob_under,
    lean = result$lean,
    prediction_label = result$prediction_label,
    predicted_at = as.character(Sys.time()),
    model_total = result$model_total,
    market_total = result$market_total,
    market_fair_over = result$market_fair_over,
    bet_side = result$bet_side,
    bet_line = result$bet_line,
    bet_price = result$bet_price,
    bet_book = result$bet_book,
    ev = result$ev,
    stringsAsFactors = FALSE
  ))
}

get_training_data <- function(historical_data) {
  if (is.null(historical_data) || nrow(historical_data) == 0) return(historical_data)
  filter_date <- Sys.Date() - HISTORY_DAYS + 1
  filtered <- historical_data %>%
    dplyr::filter(date >= filter_date, !is.na(home_goals), !is.na(away_goals))
  if (nrow(filtered) < MIN_TEAM_GAMES_FOR_MODEL) {
    filtered <- historical_data %>%
      dplyr::filter(!is.na(home_goals), !is.na(away_goals))
  }
  filtered
}

# Join logged predictions to final scores and grade the logged bet (at the
# line/price actually recommended; older rows fall back to the consensus line
# at the default price). Units are per 1 unit staked.
grade_predictions <- function(log_df, historical_data) {
  log_df <- conform_prediction_log(log_df)
  if (nrow(log_df) == 0 || is.null(historical_data) || nrow(historical_data) == 0) return(NULL)

  results <- historical_data %>%
    dplyr::mutate(game_id = as.character(game_id)) %>%
    dplyr::filter(is.finite(home_goals), is.finite(away_goals)) %>%
    dplyr::distinct(game_id, .keep_all = TRUE) %>%
    dplyr::select(game_id, home_goals, away_goals)

  graded <- log_df %>%
    dplyr::inner_join(results, by = "game_id")
  if (nrow(graded) == 0) return(NULL)

  graded %>%
    dplyr::mutate(
      actual_total = home_goals + away_goals,
      graded_line = dplyr::coalesce(bet_line, vegas_total),
      graded_price = dplyr::coalesce(bet_price, DEFAULT_AMERICAN_PRICE),
      actual_result = dplyr::case_when(
        actual_total > graded_line ~ "OVER",
        actual_total < graded_line ~ "UNDER",
        TRUE ~ "PUSH"
      ),
      hit = dplyr::case_when(
        lean == "NO EDGE" ~ "—",
        actual_result == "PUSH" ~ "Push",
        lean == actual_result ~ "✓",
        TRUE ~ "✗"
      ),
      units = dplyr::case_when(
        hit == "✓" ~ american_to_decimal(graded_price) - 1,
        hit == "✗" ~ -1,
        TRUE ~ 0
      )
    )
}

# How much should the model move us off the market? Regress (actual - market)
# on (model - market) through the origin; the slope is the optimal weight.
# Combine with a normal prior so a handful of games can't swing it.
estimate_model_market_weight <- function(log_df, historical_data) {
  out <- list(weight = DEFAULT_MODEL_MARKET_WEIGHT, n = 0L, raw = NA_real_)
  graded <- grade_predictions(log_df, historical_data)
  if (is.null(graded)) return(out)

  d <- graded %>%
    dplyr::filter(is.finite(model_total), is.finite(market_total), is.finite(actual_total))
  if (nrow(d) < 10) return(out)

  x <- d$model_total - d$market_total
  y <- d$actual_total - d$market_total
  sxx <- sum(x^2)
  if (!is.finite(sxx) || sxx <= 1e-8) return(out)

  w_hat <- sum(x * y) / sxx
  resid_var <- max(stats::var(y - w_hat * x), 2)
  prior_var <- MODEL_WEIGHT_PRIOR_SD^2
  data_prec <- sxx / resid_var
  w_post <- (DEFAULT_MODEL_MARKET_WEIGHT / prior_var + w_hat * data_prec) / (1 / prior_var + data_prec)

  list(
    weight = pmin(pmax(w_post, MIN_MODEL_MARKET_WEIGHT), MAX_MODEL_MARKET_WEIGHT),
    n = nrow(d),
    raw = w_hat
  )
}

log_upcoming_predictions <- function(schedule_df, model_obj, model_weight, path = PREDICTION_LOG_PATH) {
  if (is.null(schedule_df) || nrow(schedule_df) == 0) return(invisible(NULL))
  if (is.null(model_obj)) return(invisible(NULL))

  current_log <- read_prediction_log(path)

  new_rows <- list()
  for (i in seq_len(nrow(schedule_df))) {
    game <- schedule_df[i, ]
    game_id <- as.character(game$game_id[[1]])
    if (game_id %in% current_log$game_id) next

    home_team_raw <- game$home_team[[1]]
    away_team_raw <- game$away_team[[1]]
    home_team <- normalize_team_name(home_team_raw)
    away_team <- normalize_team_name(away_team_raw)
    if (is.na(home_team) || is.na(away_team) || home_team == "" || away_team == "") next

    vegas_total <- suppressWarnings(as.numeric(game$vegas_total[[1]]))
    line_source <- "ESPN (cached)"
    quotes <- NULL

    if (is.finite(vegas_total) && vegas_total >= 2 && vegas_total <= 15) {
      quotes <- make_line_quotes(
        vegas_total,
        game$vegas_over_price[[1]] %||% NA_real_,
        game$vegas_under_price[[1]] %||% NA_real_,
        book = game$vegas_provider[[1]] %||% line_source
      )
    } else {
      cat(paste("LOGGING: No ESPN total for", away_team_raw, "at", home_team_raw, "- trying Odds API...\n"))
      odds_meta <- tryCatch(
        fetch_total_from_odds_api(home_team_raw, away_team_raw, game$game_date[[1]], return_meta = TRUE),
        error = function(e) list(total = NA_real_, reason = conditionMessage(e), book = NA_character_, quotes = data.frame())
      )
      vegas_total <- odds_meta$total
      if (is.finite(vegas_total) && vegas_total >= 2 && vegas_total <= 15) {
        line_source <- if (!is.null(odds_meta$book) && !is.na(odds_meta$book) && nzchar(odds_meta$book)) {
          as.character(odds_meta$book)
        } else {
          "The Odds API"
        }
        quotes <- odds_meta$quotes
      }
    }

    if (!is.finite(vegas_total) || vegas_total < 2 || vegas_total > 15) {
      cat(paste("LOGGING: Skipping", away_team_raw, "at", home_team_raw, "- no valid total available.\n"))
      next
    }

    result <- tryCatch(
      run_ou_prediction(
        home_team = home_team,
        away_team = away_team,
        vegas_total = vegas_total,
        filtered_data = NULL,
        line_source = line_source,
        home_team_display = home_team_raw,
        away_team_display = away_team_raw,
        quotes = quotes,
        model_obj = model_obj,
        model_weight = model_weight
      ),
      error = function(e) {
        cat(paste("LOGGING: Prediction failed for", away_team_raw, "at", home_team_raw, ":", conditionMessage(e), "\n"))
        NULL
      }
    )
    if (is.null(result)) next

    new_rows[[length(new_rows) + 1]] <- prediction_log_row(
      game_id, game$game_date[[1]], home_team_raw, away_team_raw, result
    )
  }

  if (length(new_rows) > 0) {
    updated <- rbind(current_log, dplyr::bind_rows(new_rows))
    save_prediction_log(updated, path)
    cat(paste("LOGGING: Logged", length(new_rows), "new prediction(s) at startup.\n"))
  } else {
    cat("LOGGING: No new predictions to log at startup (all games already logged or no line available).\n")
  }

  invisible(NULL)
}

# Fit once at startup; every prediction in this session reuses it.
TRAINING_DATA <- get_training_data(CACHED_HISTORICAL_DATA)
FITTED_MODEL <- tryCatch(
  build_count_model(TRAINING_DATA),
  error = function(e) {
    cat(paste("WARNING: Model training failed:", conditionMessage(e), "\n"))
    NULL
  }
)
if (!is.null(FITTED_MODEL)) {
  cat(paste0(
    "MODEL: Trained on ", FITTED_MODEL$n_games, " games. Regulation/OT modelling: ",
    if (FITTED_MODEL$use_regulation) {
      paste0("on (OT rate ", round(100 * FITTED_MODEL$ot_rate, 1), "%, tie inflation ", round(FITTED_MODEL$tie_inflation, 3), ")")
    } else {
      "off (no OT info in feed)"
    },
    "\n"
  ))
}

MODEL_WEIGHT_FIT <- estimate_model_market_weight(read_prediction_log(), CACHED_HISTORICAL_DATA)
MODEL_MARKET_WEIGHT_USED <- MODEL_WEIGHT_FIT$weight
cat(paste0(
  "MODEL: Model-vs-market weight ", round(MODEL_MARKET_WEIGHT_USED, 3),
  if (MODEL_WEIGHT_FIT$n > 0) paste0(" (calibrated on ", MODEL_WEIGHT_FIT$n, " graded games)") else " (prior; not enough graded games yet)",
  "\n"
))

cat("LOGGING: Logging predictions for all upcoming games at startup...\n")
log_upcoming_predictions(UPCOMING_SCHEDULE, FITTED_MODEL, MODEL_MARKET_WEIGHT_USED)


# ======================================================================
# PART 4: SHINY APPLICATION UI AND SERVER
# ======================================================================

ui <- fluidPage(
  tags$head(
    tags$style(HTML("
      #game_id { font-size: 14px; }
    "))
  ),
  titlePanel("NHL Over/Under Prediction Model"),
  sidebarLayout(
    sidebarPanel(
      p(
        tags$b("Technical Note:"),
        "Predictions blend a recency-weighted negative binomial model with smoothed team attack/defense rates,",
        "fit to regulation goals with tied games getting the OT/shootout goal.",
        paste0("The model trains on the last ", HISTORY_DAYS, " days of game results.")
      ),
      p(
        tags$b("Finding an edge:"),
        "the model is shrunk toward the no-vig market (weight on the model: ",
        paste0(round(MODEL_MARKET_WEIGHT_USED, 2), ")."),
        "Every available book line and price is then priced for expected value, and a pick is only made when the best bet clears",
        paste0(round(100 * MIN_EV_FOR_PICK, 1), "% EV at the actual odds (vig included).")
      ),
      hr(),
      p(
        paste(
          "Historical game results are scraped once at app startup (up to",
          CACHING_DAYS,
          "days) and are current as of",
          CACHED_UNTIL,
          "."
        )
      ),
      p(
        paste(
          "Upcoming schedule search looked ahead",
          SCHEDULE_LOOKAHEAD_USED,
          "days (through",
          format(SCHEDULE_WINDOW_END, "%m/%d/%Y"),
          ")."
        )
      ),
      hr(),
      tags$i(
        HTML("<b>Disclaimer:</b> This model is for informational and entertainment purposes only. It is not financial advice or a guarantee of outcome. Do not use this information to bet.")
      )
    ),
    mainPanel(
      tabsetPanel(
        tabPanel("Predictions",
          h3("Over/Under Prediction"),
          verbatimTextOutput("prediction_summary"),
          actionButton("toggle_details", "See underlying statistics", class = "btn-default"),
          br(),
          br(),
          tableOutput("prediction_table"),
          uiOutput("line_shop_header"),
          tableOutput("line_shop_table"),
          hr(),
          h3("Select Upcoming Game"),
          uiOutput("game_selector_ui")
        ),
        tabPanel("History",
          h3("Recent Prediction History"),
          p("Predictions are stored as you use the app and compared against actual results once games complete."),
          uiOutput("history_record"),
          tableOutput("history_table")
        )
      )
    )
  )
)

server <- function(input, output, session) {
  details_visible <- reactiveVal(FALSE)
  prediction_log <- reactiveVal(read_prediction_log())

  available_games <- reactive({
    invalidateLater(60000, session)
    UPCOMING_SCHEDULE %>%
      dplyr::filter(start_time_utc > Sys.time())
  })

  output$game_selector_ui <- renderUI({
    games <- available_games()
    choices <- build_schedule_card_choices(games)
    if (length(choices) > 0) {
      selectInput(
        "game_id",
        label = NULL,
        choices = choices,
        selected = choices[[1]],
        width = "100%"
      )
    } else {
      p("No upcoming games available in the current window.")
    }
  })

  observeEvent(input$toggle_details, {
    details_visible(!details_visible())
  })

  observe({
    updateActionButton(
      session,
      "toggle_details",
      label = ifelse(details_visible(), "Hide underlying statistics", "See underlying statistics")
    )
  })

  observeEvent(input$game_id, {
    details_visible(FALSE)
  }, ignoreInit = TRUE)

  selected_game <- reactive({
    if (is.null(input$game_id) || input$game_id == "") {
      return(NULL)
    }
    UPCOMING_SCHEDULE %>%
      dplyr::filter(game_id == input$game_id) %>%
      dplyr::slice(1)
  })

  model_results <- reactive({
    req(input$game_id)

    selected <- selected_game()
    if (is.null(selected) || nrow(selected) == 0) {
      return("ERROR: No scheduled game selected. The schedule feed may be empty for this window.")
    }

    home_team_raw <- selected$home_team[[1]]
    away_team_raw <- selected$away_team[[1]]
    home_team <- normalize_team_name(home_team_raw)
    away_team <- normalize_team_name(away_team_raw)
    if (is.na(home_team) || is.na(away_team) || home_team == "" || away_team == "") {
      return("ERROR: Selected game is missing team data.")
    }

    if (is.null(FITTED_MODEL)) {
      return("ERROR: The model could not be trained from the cached game results.")
    }

    game_date <- if (!is.na(selected$game_date[[1]])) {
      selected$game_date[[1]]
    } else {
      as.Date(selected$start_time_local[[1]], tz = "America/New_York")
    }
    valid_total <- function(x) length(x) > 0 && is.finite(x) && x >= 2 && x <= 15

    # Prefer the Odds API: it gives every book's line and price, which is what
    # line shopping needs. Fall back to single-line feeds.
    line_source <- "Unavailable"
    quotes <- NULL
    odds_meta <- isolate(fetch_total_from_odds_api(
      home_team = home_team,
      away_team = away_team,
      game_date = game_date,
      return_meta = TRUE
    ))
    vegas_total <- odds_meta$total
    if (valid_total(vegas_total)) {
      odds_book <- ""
      if (!is.null(odds_meta$book) && length(odds_meta$book) > 0 && !is.na(odds_meta$book[[1]])) {
        odds_book <- as.character(odds_meta$book[[1]])
      }
      line_source <- if (nzchar(odds_book)) odds_book else "The Odds API"
      quotes <- odds_meta$quotes
    }

    if (!valid_total(vegas_total)) {
      line_source <- "ESPN (cached)"
      vegas_total <- suppressWarnings(as.numeric(selected$vegas_total[[1]]))
      if (valid_total(vegas_total)) {
        quotes <- make_line_quotes(
          vegas_total,
          selected$vegas_over_price[[1]],
          selected$vegas_under_price[[1]],
          book = selected$vegas_provider[[1]] %||% line_source
        )
      }
    }
    if (!valid_total(vegas_total)) {
      line_source <- "ESPN (live refresh)"
      vegas_total <- fetch_game_vegas_total(selected$game_id[[1]], selected$game_date[[1]])
      quotes <- NULL
    }
    if (!valid_total(vegas_total)) {
      log_row <- prediction_log() %>%
        dplyr::filter(as.character(game_id) == as.character(selected$game_id[[1]])) %>%
        dplyr::slice(1)
      if (nrow(log_row) > 0) {
        cached_total <- suppressWarnings(as.numeric(log_row$vegas_total[[1]]))
        if (valid_total(cached_total)) {
          vegas_total <- cached_total
          line_source <- paste0(log_row$line_source[[1]], " (cached)")
          quotes <- NULL
        }
      }
    }
    if (!valid_total(vegas_total)) {
      return(
        paste(
          "ERROR: No sportsbook total is currently available.",
          paste0("Odds API: ", odds_meta$reason)
        )
      )
    }

    withProgress(message = "Calculating...", detail = "Pricing every available line.", value = 0.5, {
      result <- tryCatch(
        run_ou_prediction(
          home_team = home_team,
          away_team = away_team,
          vegas_total = vegas_total,
          filtered_data = NULL,
          line_source = line_source,
          home_team_display = home_team_raw,
          away_team_display = away_team_raw,
          quotes = quotes,
          model_obj = FITTED_MODEL,
          model_weight = MODEL_MARKET_WEIGHT_USED
        ),
        error = function(e) paste("ERROR:", conditionMessage(e))
      )

      incProgress(1.0)
      result
    })
  })

  # Log each prediction to disk; overwrite ESPN-only entries when a better line is available
  observe({
    res <- model_results()
    if (!is.list(res) || is.null(res$lean)) return()

    game <- selected_game()
    if (is.null(game) || nrow(game) == 0) return()

    current_log <- prediction_log()
    game_id <- game$game_id[[1]]

    existing_idx <- which(current_log$game_id == game_id)
    already_logged <- length(existing_idx) > 0
    # Single-line sources (ESPN, cached) get replaced once full book-by-book
    # odds are available for the game.
    is_single_line_source <- function(src) is.na(src) | grepl("^ESPN|\\(cached\\)$", src)
    can_upgrade <- already_logged &&
      is_single_line_source(current_log$line_source[existing_idx[1]]) &&
      !is_single_line_source(res$line_source)
    if (already_logged && !can_upgrade) return()

    new_row <- prediction_log_row(
      game_id, game$game_date[[1]], game$home_team[[1]], game$away_team[[1]], res
    )

    updated <- if (can_upgrade) {
      current_log[existing_idx[1], ] <- new_row
      current_log
    } else {
      rbind(current_log, new_row)
    }
    save_prediction_log(updated)
    prediction_log(updated)
  })

  output$prediction_summary <- renderPrint({
    res <- model_results()

    if (is.character(res)) {
      cat(res)
      return(invisible(NULL))
    }

    best_line <- if (!is.na(res$bet_side)) {
      paste0(
        res$bet_side, " ", res$bet_line, " ", format_american(res$bet_price), " @ ", res$bet_book,
        " | win ", sprintf("%.1f%%", 100 * res$bet_win_prob),
        " | fair ", format_american(res$bet_fair_price),
        " | EV ", sprintf("%+.2f%%", 100 * res$ev)
      )
    } else {
      "n/a"
    }
    cat(
      paste0("Prediction: ", res$prediction_label), "\n",
      paste0("Matchup: ", res$matchup), "\n",
      paste0("Best available bet: ", best_line), "\n",
      paste0("Expected Total: ", round(res$expected_total, 2),
             " (model ", round(res$model_total, 2), ", market ", round(res$market_total, 2), ")"), "\n",
      paste0("At ", res$vegas_total, ": P(OVER) ", round(res$prob_over, 4),
             " | P(UNDER) ", round(res$prob_under, 4),
             " | P(PUSH) ", round(res$prob_push, 4)), "\n",
      paste0("Pick threshold: EV >= ", sprintf("%.1f%%", 100 * MIN_EV_FOR_PICK))
    )
  })

  output$prediction_table <- renderTable({
    if (!details_visible()) return(NULL)

    res <- model_results()
    if (is.character(res)) return(NULL)
    res$details
  }, striped = TRUE, bordered = TRUE, hover = TRUE)

  output$line_shop_header <- renderUI({
    if (!details_visible()) return(NULL)
    res <- model_results()
    if (is.character(res) || is.null(res$quote_table)) return(NULL)
    h4("Line shopping: every available quote, best EV first")
  })

  output$line_shop_table <- renderTable({
    if (!details_visible()) return(NULL)
    res <- model_results()
    if (is.character(res)) return(NULL)
    res$quote_table
  }, striped = TRUE, bordered = TRUE, hover = TRUE)

  graded_history <- reactive({
    graded <- tryCatch(
      grade_predictions(prediction_log(), CACHED_HISTORICAL_DATA),
      error = function(e) {
        cat(paste("WARNING: grading history failed:", conditionMessage(e), "\n"))
        NULL
      }
    )
    if (is.null(graded) || nrow(graded) == 0) return(NULL)
    graded |> dplyr::arrange(dplyr::desc(game_date))
  })

  history_data <- reactive({
    graded <- graded_history()
    if (is.null(graded)) return(NULL)

    graded |>
      head(HISTORY_DISPLAY_COUNT) |>
      dplyr::transmute(
        Date = format(game_date, "%m/%d"),
        Matchup = paste(away_team, "at", home_team),
        Line = vegas_total,
        Pick = prediction_label,
        EV = ifelse(is.finite(ev), sprintf("%+.1f%%", 100 * ev), ""),
        Expected = round(expected_total, 1),
        Actual = as.integer(actual_total),
        Result = actual_result,
        Hit = hit,
        Units = ifelse(hit == "\u2014", "", sprintf("%+.2f", units))
      )
  })

  output$history_table <- renderTable({
    history_data()
  }, striped = TRUE, bordered = TRUE, hover = TRUE)

  output$history_record <- renderUI({
    hd <- graded_history()
    if (is.null(hd) || nrow(hd) == 0) {
      return(p("No completed games with stored predictions yet. Predictions are logged as you use the app."))
    }

    picks <- hd |> dplyr::filter(hit != "\u2014")
    if (nrow(picks) == 0) {
      return(p("Model had no picks with sufficient edge in completed games."))
    }

    wins <- sum(picks$hit == "\u2713")
    losses <- sum(picks$hit == "\u2717")
    pushes <- sum(picks$hit == "Push")
    units <- sum(picks$units, na.rm = TRUE)
    roi <- units / nrow(picks)
    avg_ev <- mean(picks$ev, na.rm = TRUE)

    record_text <- paste0(
      wins, "-", losses,
      if (pushes > 0) paste0("-", pushes) else "",
      " on ", nrow(picks), " pick", if (nrow(picks) != 1) "s" else "",
      " (all graded games) | ", sprintf("%+.2f", units), " units, ROI ", sprintf("%+.1f%%", 100 * roi),
      if (is.finite(avg_ev)) paste0(" | avg. predicted EV ", sprintf("%+.1f%%", 100 * avg_ev)) else ""
    )

    tags$p(tags$b("Record: "), record_text)
  })
}

shinyApp(ui = ui, server = server)
