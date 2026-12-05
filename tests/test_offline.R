# Offline end-to-end test: simulates a league (with OT/SO and inflated regulation
# ties), serves it as ESPN-shaped JSON, mocks The Odds API, then loads app.R and
# checks parsing, the OT model, EV/line-shopping logic, the log and the Shiny server.
#
# Usage (from the repo root; --vanilla skips renv activation):
#   mkdir -p /tmp/nhl-test && cp prediction_log.csv /tmp/nhl-test/
#   Rscript --vanilla tests/test_offline.R "$PWD/app.R" /tmp/nhl-test

suppressPackageStartupMessages({
  library(jsonlite); library(dplyr); library(shiny)
})
set.seed(42)
args <- commandArgs(trailingOnly = TRUE)
app_path <- args[[1]]
workdir <- args[[2]]
setwd(workdir)

check <- function(cond, msg) {
  if (!isTRUE(cond)) stop("CHECK FAILED: ", msg, call. = FALSE)
  cat("  ok -", msg, "\n")
}

# ---------------------------------------------------------------- league sim
teams <- c("Boston Bruins", "Toronto Maple Leafs", "Florida Panthers", "Tampa Bay Lightning",
  "Montreal Canadiens", "Ottawa Senators", "Detroit Red Wings", "Buffalo Sabres",
  "New York Rangers", "New Jersey Devils", "Carolina Hurricanes", "Washington Capitals",
  "Pittsburgh Penguins", "Philadelphia Flyers", "New York Islanders", "Columbus Blue Jackets",
  "Colorado Avalanche", "Dallas Stars", "Winnipeg Jets", "Minnesota Wild",
  "St. Louis Blues", "Nashville Predators", "Chicago Blackhawks", "Utah Mammoth",
  "Vegas Golden Knights", "Edmonton Oilers", "Los Angeles Kings", "Vancouver Canucks",
  "Calgary Flames", "Seattle Kraken", "Anaheim Ducks", "San Jose Sharks")
atk <- setNames(rnorm(32, 0, 0.12), teams)
dfn <- setNames(rnorm(32, 0, 0.10), teams)
BASE <- 2.75; HOME <- 1.04; TRUE_TIE_INFL <- 1.15

sim_reg <- function(lh, la) {
  g <- 0:15
  m <- outer(dpois(g, lh), dpois(g, la))
  d <- row(m) == col(m)
  pt <- sum(m[d]); m[d] <- m[d] * TRUE_TIE_INFL; m[!d] <- m[!d] * (1 - pt * TRUE_TIE_INFL) / (1 - pt)
  idx <- sample(length(m), 1, prob = as.vector(m))
  c(g[row(m)[idx]], g[col(m)[idx]])
}

today <- Sys.Date()
all_days <- seq(today - 95, today + 50, by = "day")
games <- list(); gid <- 401900000
for (d in as.list(all_days)) {
  if (as.numeric(format(d, "%u")) == 3 && d > today + 3) next  # off-days
  n <- sample(4:8, 1); pairs <- matrix(sample(teams, 2 * n), ncol = 2)
  for (k in seq_len(n)) {
    gid <- gid + 1
    h <- pairs[k, 1]; a <- pairs[k, 2]
    lh <- BASE * HOME * exp(atk[h] - dfn[a]); la <- BASE / HOME * exp(atk[a] - dfn[h])
    games[[length(games) + 1]] <- list(id = as.character(gid), date = d, home = h, away = a, lh = lh, la = la)
  }
}

event_json <- function(g) {
  past <- g$date < today
  start <- paste0(format(g$date, "%Y-%m-%d"), if (as.integer(g$id) %% 5 == 0) "T23:30Z" else "T00:00Z")
  if (past) {
    r <- sim_reg(g$lh, g$la); hs <- r[1]; as <- r[2]; period <- 3; detail <- "Final"
    nper <- 3
    if (hs == as) {
      if (runif(1) < 0.5) hs <- hs + 1 else as <- as + 1
      so <- runif(1) < 0.35
      period <- if (so) 5 else 4; detail <- if (so) "Final/SO" else "Final/OT"; nper <- period
    }
    ls <- function(x) lapply(seq_len(nper), function(i) list(value = if (i == 1) x else 0))
    status <- list(clock = 0, displayClock = "0:00", period = period,
      type = list(id = "3", name = "STATUS_FINAL", state = "post", completed = TRUE,
        description = "Final", detail = detail, shortDetail = detail))
    comps <- list(
      list(homeAway = "home", score = as.character(hs), team = list(displayName = g$home), linescores = ls(hs)),
      list(homeAway = "away", score = as.character(as), team = list(displayName = g$away), linescores = ls(as)))
    odds <- list()
  } else {
    status <- list(clock = 0, displayClock = "0:00", period = 0,
      type = list(id = "1", name = "STATUS_SCHEDULED", state = "pre", completed = FALSE,
        description = "Scheduled", detail = "7:00 PM", shortDetail = "7:00 PM"))
    comps <- list(
      list(homeAway = "home", score = "0", team = list(displayName = g$home)),
      list(homeAway = "away", score = "0", team = list(displayName = g$away)))
    odds <- list(list(provider = list(name = "ESPN BET"), details = paste(g$home, "-1.5"),
      overUnder = if (g$lh + g$la > 5.9) 6.5 else 5.5, overOdds = -112, underOdds = -108))
  }
  list(id = g$id, date = start, name = paste(g$away, "at", g$home), status = status,
    competitions = list(list(id = g$id, competitors = comps, odds = odds)))
}
all_events <- lapply(games, function(g) list(g = g, js = event_json(g)))
by_date <- split(all_events, vapply(all_events, function(e) format(e$g$date, "%Y%m%d"), ""))
FINAL_SCORES <- bind_rows(lapply(all_events, function(e) {
  if (e$g$date >= today) return(NULL)
  c1 <- e$js$competitions[[1]]$competitors
  data.frame(game_id = e$g$id, hs = as.numeric(c1[[1]]$score), as = as.numeric(c1[[2]]$score),
    detail = e$js$status$type$detail, stringsAsFactors = FALSE)
}))

mock_scoreboard <- function(date) {
  evs <- lapply(by_date[[date]] %||% list(), `[[`, "js")
  txt <- toJSON(list(events = evs), auto_unbox = TRUE, null = "null")
  fromJSON(txt, flatten = FALSE)
}
`%||%` <- function(a, b) if (!is.null(a)) a else b

# ---------------------------------------------------------- Odds API mock
mk_resp <- function(obj, status = 200) {
  structure(list(url = "mock", status_code = status,
    headers = structure(list(`content-type` = "application/json"), class = c("insensitive", "list")),
    content = charToRaw(enc2utf8(as.character(toJSON(obj, auto_unbox = TRUE)))),
    request = list()), class = "response")
}
odds_target <- NULL
mock_GET <- function(url, query = list(), ...) {
  g <- odds_target
  ct <- paste0(format(g$date, "%Y-%m-%d"), "T23:00:00Z")
  if (grepl("/events$", url)) {
    return(mk_resp(list(list(id = "evt1", home_team = g$home, away_team = g$away, commence_time = ct))))
  }
  if (grepl("/events/evt1/odds", url)) {
    bk <- function(key, title, pt, po, pu) list(key = key, title = title, markets = list(
      list(key = "h2h", outcomes = list(list(name = g$home, price = -150), list(name = g$away, price = 130))),
      list(key = "totals", outcomes = list(list(name = "Over", price = po, point = pt), list(name = "Under", price = pu, point = pt)))))
    return(mk_resp(list(id = "evt1", bookmakers = list(
      bk("fanduel", "FanDuel", 6.5, -110, -110),
      bk("draftkings", "DraftKings", 6.5, -105, -115),
      bk("betmgm", "BetMGM", 6.5, -115, -105),
      bk("caesars", "Caesars", 5.5, -165, +140),   # off-market line -> line shopping target
      bk("betrivers", "BetRivers", 6.5, +102, -122)))))
  }
  mk_resp(list(), 404)
}

# ------------------------------------------------------------- load app.R
cat("Loading app with mocked network...\n")
exprs <- parse(app_path)
env <- globalenv()
for (e in exprs) {
  if (is.call(e) && identical(e[[1]], as.name("shinyApp"))) next
  eval(e, env)
  if (is.call(e) && identical(e[[1]], as.name("<-")) && identical(e[[2]], as.name("get_espn_scoreboard"))) {
    assign("get_espn_scoreboard", mock_scoreboard, envir = env)
  }
}

cat("\n[1] ESPN parsing\n")
check(nrow(CACHED_HISTORICAL_DATA) > 400, paste("cached history rows:", nrow(CACHED_HISTORICAL_DATA)))
joined <- inner_join(CACHED_HISTORICAL_DATA, FINAL_SCORES, by = "game_id")
check(nrow(joined) == nrow(CACHED_HISTORICAL_DATA), "every cached game maps to a simulated game")
check(all(joined$home_goals == joined$hs & joined$away_goals == joined$as), "final scores parsed exactly")
check(all(joined$went_ot == (joined$detail != "Final")), "OT/SO detection matches simulated truth")
check(all(joined$home_reg_goals == joined$away_reg_goals | !joined$went_ot), "OT games are tied in regulation")
check(all(abs((joined$home_goals + joined$away_goals) - (joined$home_reg_goals + joined$away_reg_goals) - joined$went_ot) < 1e-9),
  "final total = regulation total + 1 for OT games")
check(nrow(UPCOMING_SCHEDULE) > 0, paste("upcoming schedule rows:", nrow(UPCOMING_SCHEDULE)))
check(all(UPCOMING_SCHEDULE$vegas_total %in% c(5.5, 6.5)), "ESPN totals parsed from nested odds list")
check(all(UPCOMING_SCHEDULE$vegas_over_price == -112 & UPCOMING_SCHEDULE$vegas_under_price == -108), "ESPN over/under prices parsed")
check(all(UPCOMING_SCHEDULE$vegas_provider == "ESPN BET"), "ESPN provider parsed")
check(all(UPCOMING_SCHEDULE$state == "pre"), "status state parsed (was the clock value before)")

cat("\n[2] Model\n")
check(isTRUE(FITTED_MODEL$use_regulation), "model trains on regulation goals")
cat("     NB theta:", FITTED_MODEL$theta, " GLM class:", class(FITTED_MODEL$nb_model)[1], "\n")
check(!is.null(FITTED_MODEL$nb_model), "team/opponent GLM retained (Poisson fallback)")
cat(sprintf("     OT rate %.3f, tie inflation %.3f (truth %.2f, prior %.2f)\n",
  FITTED_MODEL$ot_rate, FITTED_MODEL$tie_inflation, TRUE_TIE_INFL, PRIOR_TIE_INFLATION))
check(FITTED_MODEL$tie_inflation > 1 && FITTED_MODEL$tie_inflation < 1.35, "tie inflation estimated > 1")
pm <- total_goals_pmf(3, 3, NA, TRUE, 1.15)
check(abs(sum(pm) - 1) < 1e-9, "total pmf sums to 1")
pm0 <- total_goals_pmf(3, 3, NA, FALSE, 1)
check(abs(pmf_mean(pm0) - 6) < 1e-3, "no-OT mean = lambda sum")
check(pmf_mean(pm) > 6.15, "OT adds expected goals")
check(sum(pm[c(6, 8)]) > sum(pm0[c(6, 8)]), "OT moves mass onto odd totals (5,7)")

# calibration of the regulation model on the training window: predicted vs actual mean total
pred_tot <- purrr::pmap_dbl(list(TRAINING_DATA$home_team, TRAINING_DATA$away_team), function(h, a) {
  l <- predict_expected_goals(FITTED_MODEL, normalize_team_name(h), normalize_team_name(a))
  pmf_mean(total_goals_pmf(l$home_lambda, l$away_lambda, l$theta, TRUE, FITTED_MODEL$tie_inflation))
})
act_tot <- TRAINING_DATA$home_goals + TRAINING_DATA$away_goals
cat(sprintf("     mean predicted total %.3f vs actual %.3f\n", mean(pred_tot), mean(act_tot)))
check(abs(mean(pred_tot) - mean(act_tot)) < 0.15, "model total is calibrated in-sample")

cat("\n[3] Edge / EV logic\n")
check(abs(american_to_decimal(-110) - 1.909091) < 1e-5 && abs(american_to_decimal(150) - 2.5) < 1e-9, "american -> decimal")
check(abs(prob_to_american(0.5238095) + 110) < 0.01, "prob -> american")
g <- list(home = "Boston Bruins", away = "Toronto Maple Leafs")
hn <- normalize_team_name(g$home); an <- normalize_team_name(g$away)
q_even <- make_line_quotes(6.5, -110, -110, "Book")
r <- run_ou_prediction(hn, an, 6.5, NULL, "Book", g$home, g$away, quotes = q_even, model_obj = FITTED_MODEL, model_weight = 0)
check(abs(r$prob_over - 0.5) < 1e-4, "weight 0 => final P(over) equals no-vig market")
check(r$lean == "NO EDGE" && r$ev < 0, "weight 0 at -110/-110 => no edge (vig)")
r1 <- run_ou_prediction(hn, an, 6.5, NULL, "Book", g$home, g$away, quotes = q_even, model_obj = FITTED_MODEL, model_weight = 1)
check(abs(r1$prob_over - r1$model_prob_over) < 1e-9, "weight 1 => final equals raw model")
# Old rule would pick with |Pover-Punder| >= 0.03; check a 51.5% bet at -110 is NOT a pick now.
check((0.515 * (american_to_decimal(-110) - 1) - 0.485) < 0, "51.5% at -110 is -EV (old rule would have picked it)")
# A blatant mispricing must be found.
q_bad <- make_line_quotes(4.5, +150, -190, "SoftBook")
rb <- run_ou_prediction(hn, an, 4.5, NULL, "SoftBook", g$home, g$away, quotes = q_bad, model_obj = FITTED_MODEL, model_weight = 0.35)
cat("     soft line pick:", rb$prediction_label, sprintf("EV %+.3f", rb$ev), "\n")
check(rb$lean %in% c("OVER", "UNDER") && rb$ev >= MIN_EV_FOR_PICK, "clear mispricing produces a pick")

cat("\n[4] Odds API + line shopping\n")
Sys.setenv(ODDS_API_KEY = "test")
assignInNamespace("GET", mock_GET, "httr")
odds_target <- list(home = g$home, away = g$away, date = today + 1)
meta <- fetch_total_from_odds_api(g$home, g$away, today + 1, return_meta = TRUE)
check(meta$reason == "ok" && meta$total == 6.5 && meta$book == "FanDuel", "consensus line still FanDuel 6.5")
check(nrow(meta$quotes) == 10, "all 10 totals quotes returned for line shopping")
rq <- run_ou_prediction(hn, an, meta$total, NULL, meta$book, g$home, g$away, quotes = meta$quotes, model_obj = FITTED_MODEL, model_weight = 0.35)
cat("     consensus no-vig P(over):", round(rq$market_fair_over, 4), " market total:", round(rq$market_total, 3),
  " model total:", round(rq$model_total, 3), " final:", round(rq$expected_total, 3), "\n")
print(rq$quote_table)
cat("     pick:", rq$prediction_label, "\n")
best_side <- tolower(rq$bet_side)
same_side <- meta$quotes[meta$quotes$side == best_side & meta$quotes$point == 6.5, ]
check(rq$bet_book == same_side$book_title[which.max(same_side$price)], "best bet takes the best price across books (line shopping)")
check(nrow(rq$quote_table) == 10, "every quote is priced")
check(abs(rq$market_fair_over - median(c(0.5, 0.4881, 0.5119, 0.4612))) < 0.02, "market consensus uses only books at the consensus line")
Sys.unsetenv("ODDS_API_KEY")

cat("\n[5] Prediction log\n")
check(file.exists(PREDICTION_LOG_PATH), "startup logging wrote the log")
lg <- read_prediction_log()
check(all(names(empty_prediction_log()) %in% names(lg)), "log has new EV columns")
old_rows <- lg[lg$game_id %in% c("401871425", "401871413"), ]
check(nrow(old_rows) == 2 && all(is.na(old_rows$bet_price)), "legacy rows preserved, new fields NA")
new_rows <- lg[!lg$game_id %in% c("401871425", "401871413", "401871418", "401871426", "401871419"), ]
check(nrow(new_rows) == nrow(UPCOMING_SCHEDULE), "every upcoming game logged at startup")
check(all(new_rows$bet_price %in% c(-112, -108)), "startup log uses ESPN prices")
cat("     startup picks:", paste(names(table(new_rows$lean)), table(new_rows$lean), collapse = ", "), "\n")

# grading + weight estimation on a fake graded log built from past games
past <- TRAINING_DATA[seq_len(min(300, nrow(TRAINING_DATA))), ]
fake <- bind_rows(lapply(seq_len(nrow(past)), function(i) {
  h <- normalize_team_name(past$home_team[i]); a <- normalize_team_name(past$away_team[i])
  line <- 6.5
  res <- run_ou_prediction(h, a, line, NULL, "Sim", past$home_team[i], past$away_team[i],
    quotes = make_line_quotes(line, -110, -110, "Sim"), model_obj = FITTED_MODEL, model_weight = 0.35)
  prediction_log_row(past$game_id[i], past$date[i], past$home_team[i], past$away_team[i], res)
}))
gr <- grade_predictions(fake, CACHED_HISTORICAL_DATA)
check(nrow(gr) == nrow(fake), "grading joins all rows")
check(all(gr$units[gr$hit == "✓"] > 0.9) && all(gr$units[gr$hit == "✗"] == -1), "units graded at price")
wfit <- estimate_model_market_weight(fake, CACHED_HISTORICAL_DATA)
cat(sprintf("     weight fit: n=%d raw=%.3f posterior=%.3f\n", wfit$n, wfit$raw, wfit$weight))
check(wfit$n == nrow(fake) && wfit$weight >= MIN_MODEL_MARKET_WEIGHT && wfit$weight <= MAX_MODEL_MARKET_WEIGHT, "weight estimate bounded")

cat("\n[6] Shiny server\n")
testServer(server, {
  games <- available_games()
  session$setInputs(game_id = games$game_id[1])
  res <- model_results()
  check(is.list(res), "model_results returns a result for first upcoming game")
  check(res$line_source == "ESPN BET" || grepl("ESPN", res$line_source), paste("line source:", res$line_source))
  out <- output$prediction_summary
  cat(out, "\n")
  session$setInputs(toggle_details = 1)
  check(!is.null(output$prediction_table), "details table renders")
  check(grepl("Line shopping", output$line_shop_header$html), "line shop header renders")
  check(!is.null(output$history_record), "history record renders")
})

cat("\nALL CHECKS PASSED\n")
