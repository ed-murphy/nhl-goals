# nhl-goals
Uses a statistical model to predict the number of goals scored in NHL games and
looks for positive-expected-value over/under bets.

## How picks are made

1. **Scoring model.** A recency-weighted team/opponent GLM (negative binomial, or
   Poisson when goals aren't overdispersed), blended with smoothed attack/defense
   ratings, is fit to **regulation** goals.
2. **Overtime.** A game tied after regulation always adds exactly one goal
   (the OT or shootout winner), so tied regulation scores are shifted up by one.
   Regulation ties happen more often than independent scoring predicts. The
   app measures that inflation from the cached results and shrinks it toward
   a prior (`PRIOR_TIE_INFLATION`).
3. **Market view.** Every book quoting both sides of the consensus line is
   de-vigged. The model's scoring rates are then scaled until it reproduces
   the market's no-vig P(over). That gives the market's implied total.
4. **Final probability.** The model is shrunk toward the market by
   `DEFAULT_MODEL_MARKET_WEIGHT`. Once enough logged games are graded, the
   weight is re-estimated from results: (actual − market) is regressed on
   (model − market), with a normal prior.
5. **Line shopping.** Every available quote (book × line × side) is priced at
   its actual odds:
   `EV = P(win) × (decimal − 1) − P(lose)`, where pushes refund the stake. A
   pick is made only when the best quote clears `MIN_EV_FOR_PICK` (2% by
   default). The old rule picked at |P(over) − P(under)| ≥ 3%, which is a 51.5%
   win rate. That loses money at −110.

The History tab grades each logged bet at the line and price that was
recommended. It reports the record, units won and ROI, plus the average
predicted EV, so you can check whether the edge is real.

## Configuration

- `ODDS_API_KEY` (environment variable): enables The Odds API, which supplies
  every book's line and price for line shopping. Without it, the ESPN line and
  its posted prices are used, with −110 assumed if no prices are posted.
- `BETTABLE_BOOKS` in `app.R`: restricts line shopping to books you can use
  (Odds API keys such as `c("fanduel", "draftkings")`).
- `MIN_EV_FOR_PICK`, `DEFAULT_MODEL_MARKET_WEIGHT`, `MODEL_WEIGHT_PRIOR_SD`:
  how aggressive the picks are.
