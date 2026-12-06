# ======================================================================
# Historical sportsbook totals from ESPN (pickcenter, DraftKings priority),
# used for backtesting the model against the market. Cached per game.
# ======================================================================

ESPN_TO_NHL_ABBREV <- c(NJ = "NJD", TB = "TBL", LA = "LAK", SJ = "SJS", UTAH = "UTA", WSH = "WSH")

espn_lines_cache_dir <- function() file.path("cache", "espn_lines_v2")

espn_events_for_date <- function(date) {
  url <- paste0("https://site.api.espn.com/apis/site/v2/sports/hockey/nhl/scoreboard?dates=", format(as.Date(date), "%Y%m%d"))
  res <- tryCatch(httr::GET(url, httr::timeout(30)), error = function(e) NULL)
  if (is.null(res) || httr::status_code(res) != 200) return(data.frame())
  js <- jsonlite::fromJSON(httr::content(res, "text", encoding = "UTF-8"), simplifyVector = FALSE)
  out <- lapply(js$events, function(e) {
    comp <- e$competitions[[1]]
    teams <- comp$competitors
    h <- Filter(function(t) t$homeAway == "home", teams)[[1]]
    a <- Filter(function(t) t$homeAway == "away", teams)[[1]]
    fix <- function(x) ifelse(x %in% names(ESPN_TO_NHL_ABBREV), ESPN_TO_NHL_ABBREV[x], x)
    data.frame(espn_id = e$id, date = as.Date(date),
               home = fix(h$team$abbreviation), away = fix(a$team$abbreviation),
               completed = isTRUE(e$status$type$completed), stringsAsFactors = FALSE)
  })
  dplyr::bind_rows(out)
}

parse_pickcenter <- function(path) {
  js <- tryCatch(jsonlite::fromJSON(path, simplifyVector = FALSE), error = function(e) NULL)
  if (is.null(js) || length(js$pickcenter) == 0) return(NULL)
  pcs <- js$pickcenter
  pri <- vapply(pcs, function(p) as.numeric(p$provider$priority %||% 99), numeric(1))
  p <- pcs[[which.min(pri)]]
  ou <- suppressWarnings(as.numeric(p$overUnder %||% NA))
  if (!is.finite(ou)) return(NULL)
  num <- function(x) suppressWarnings(as.numeric(sub("^[ou]", "", x %||% NA)))
  tot <- p$total
  data.frame(book = p$provider$name %||% NA_character_, total = ou,
             over_price = suppressWarnings(as.numeric(p$overOdds %||% NA)),
             under_price = suppressWarnings(as.numeric(p$underOdds %||% NA)),
             open_total = num(tot$over$open$line), open_over_price = num(tot$over$open$odds),
             open_under_price = num(tot$under$open$odds),
             stringsAsFactors = FALSE)
}

fetch_espn_closing_lines <- function(start_date, end_date, verbose = TRUE) {
  dir <- espn_lines_cache_dir()
  dir.create(dir, recursive = TRUE, showWarnings = FALSE)
  idx_path <- file.path(dir, "events.rds")
  idx <- if (file.exists(idx_path)) readRDS(idx_path) else data.frame()
  dates <- seq(as.Date(start_date), as.Date(end_date), by = "day")
  have <- if (nrow(idx)) unique(idx$date[idx$completed]) else as.Date(character())
  for (d in as.list(dates[!dates %in% have])) {
    ev <- espn_events_for_date(d)
    if (nrow(ev)) idx <- dplyr::bind_rows(idx[!(idx$espn_id %in% ev$espn_id), , drop = FALSE], ev)
  }
  saveRDS(idx, idx_path)
  ev <- idx[idx$completed & idx$date >= as.Date(start_date) & idx$date <= as.Date(end_date), ]
  line_path <- file.path(dir, paste0(ev$espn_id, ".rds"))
  todo <- which(!file.exists(line_path))
  if (verbose) cat("ESPN lines:", nrow(ev) - length(todo), "cached,", length(todo), "to fetch\n")
  for (b in split(todo, ceiling(seq_along(todo) / 40))) {
    urls <- paste0("https://site.api.espn.com/apis/site/v2/sports/hockey/nhl/summary?event=", ev$espn_id[b])
    tmp <- file.path(dir, paste0(ev$espn_id[b], ".json"))
    tryCatch(curl::multi_download(urls, tmp, progress = FALSE), error = function(e) NULL)
    for (k in seq_along(b)) {
      if (!file.exists(tmp[k])) next
      ln <- parse_pickcenter(tmp[k])
      unlink(tmp[k])
      saveRDS(if (is.null(ln)) data.frame() else ln, line_path[b[k]])
    }
    if (verbose) cat(".")
  }
  if (verbose) cat("\n")
  rows <- lapply(seq_len(nrow(ev)), function(i) {
    p <- line_path[i]
    if (!file.exists(p)) return(NULL)
    ln <- readRDS(p)
    if (!nrow(ln)) return(NULL)
    cbind(ev[i, c("espn_id", "date", "home", "away")], ln)
  })
  dplyr::bind_rows(rows)
}
