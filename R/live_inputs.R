# ======================================================================
# Live inputs for a slate: schedule, projected/confirmed starting goalies
# (DailyFaceoff), and current sportsbook totals with prices (ESPN/DK).
# ======================================================================

DF_TO_NHL_ABBREV <- c(NJ = "NJD", TB = "TBL", LA = "LAK", SJ = "SJS", UTAH = "UTA")

fix_abbrev <- function(x) ifelse(x %in% names(DF_TO_NHL_ABBREV), DF_TO_NHL_ABBREV[x], x)

name_key <- function(x) {
  x <- iconv(x, to = "ASCII//TRANSLIT")
  tolower(gsub("[^a-zA-Z]", "", x))
}

nhl_slate <- function(date) {
  js <- nhl_get_json(paste0("/score/", format(as.Date(date), "%Y-%m-%d")), simplify = FALSE)
  if (is.null(js) || length(js$games) == 0) return(data.frame())
  dplyr::bind_rows(lapply(js$games, function(g) data.frame(
    game_id = as.character(g$id), game_type = as.integer(g$gameType),
    start_utc = as.POSIXct(g$startTimeUTC, format = "%Y-%m-%dT%H:%M:%SZ", tz = "UTC"),
    state = g$gameState, home = g$homeTeam$abbrev, away = g$awayTeam$abbrev,
    stringsAsFactors = FALSE)))
}

fetch_starting_goalies <- function(date) {
  url <- paste0("https://www.dailyfaceoff.com/starting-goalies/", format(as.Date(date), "%Y-%m-%d"))
  res <- tryCatch(httr::GET(url, httr::user_agent("Mozilla/5.0"), httr::timeout(30)), error = function(e) NULL)
  if (is.null(res) || httr::status_code(res) != 200) return(data.frame())
  html <- httr::content(res, "text", encoding = "UTF-8")
  m <- regmatches(html, regexec('<script id="__NEXT_DATA__"[^>]*>(.*?)</script>', html))[[1]]
  if (length(m) < 2) return(data.frame())
  js <- jsonlite::fromJSON(m[2], simplifyVector = FALSE)
  games <- js$props$pageProps$data
  dplyr::bind_rows(lapply(games, function(g) {
    s <- function(x) if (is.null(x)) NA_character_ else as.character(x)
    data.frame(
      home = fix_abbrev(s(g$homeTeamAbbreviation)), away = fix_abbrev(s(g$awayTeamAbbreviation)),
      home_goalie = s(g$homeGoalieName), away_goalie = s(g$awayGoalieName),
      home_status = dplyr::coalesce(s(g$homeNewsStrengthName), "Unconfirmed"),
      away_status = dplyr::coalesce(s(g$awayNewsStrengthName), "Unconfirmed"),
      stringsAsFactors = FALSE)
  }))
}

# Map a goalie name to an NHL player id using names seen in play-by-play.
match_goalie_id <- function(name, team, goalie_names) {
  if (is.na(name) || is.null(goalie_names) || !nrow(goalie_names)) return(NA_real_)
  k <- name_key(name)
  keys <- name_key(goalie_names$name)
  hit <- which(keys == k)
  if (length(hit) == 0) {
    last <- name_key(sub(".* ", "", name))
    hit <- which(endsWith(keys, last) & goalie_names$team == team)
  }
  if (length(hit) == 0) return(NA_real_)
  goalie_names$goalie_id[hit[1]]
}

fetch_current_lines <- function(date) {
  url <- paste0("https://site.api.espn.com/apis/site/v2/sports/hockey/nhl/scoreboard?dates=", format(as.Date(date), "%Y%m%d"))
  res <- tryCatch(httr::GET(url, httr::timeout(30)), error = function(e) NULL)
  if (is.null(res) || httr::status_code(res) != 200) return(data.frame())
  js <- jsonlite::fromJSON(httr::content(res, "text", encoding = "UTF-8"), simplifyVector = FALSE)
  dplyr::bind_rows(lapply(js$events, function(e) {
    comp <- e$competitions[[1]]
    h <- Filter(function(t) t$homeAway == "home", comp$competitors)[[1]]
    a <- Filter(function(t) t$homeAway == "away", comp$competitors)[[1]]
    o <- if (length(comp$odds)) comp$odds[[1]] else NULL
    num <- function(x) suppressWarnings(as.numeric(if (is.null(x)) NA else x))
    tot <- o$total
    pick_price <- function(side) {
      v <- tot[[side]]$close$odds %||% tot[[side]]$open$odds
      num(v)
    }
    open_num <- function(x) num(sub("^[ou]", "", x %||% NA))
    data.frame(
      home = fix_abbrev(h$team$abbreviation), away = fix_abbrev(a$team$abbreviation),
      book = if (is.null(o)) NA_character_ else (o$provider$name %||% NA_character_),
      line = num(o$overUnder), over_price = pick_price("over"), under_price = pick_price("under"),
      open_line = open_num(tot$over$open$line), open_over_price = open_num(tot$over$open$odds),
      open_under_price = open_num(tot$under$open$odds),
      stringsAsFactors = FALSE)
  }))
}
