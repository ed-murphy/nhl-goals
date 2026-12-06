# nhl-goals
Uses a statistical model to predict the number of goals scored in NHL games and compares it to sportsbook totals.

## Model v3 (live)

v3 keeps v2's game simulator and adds:
- **xG model**: logistic regression on every unblocked shot (distance, angle, shot type, rebound, rush, skater advantage). Out-of-sample AUC 0.74.
- **Team rates on xG**: Poisson GLM on expected goals for/against with home ice and back-to-back terms (team on the second night scores ~8% fewer goals).
- **Goalies on goals saved above expected** (GA vs xGA), so goalies aren't credited for their team's defense.
- Settings tuned on Dec 2025 to Mar 2026 (`tools/tune_v3.R`): xG weight 1.0, 120-day half-life, heavy shrinkage.

### What the backtest says (held-out Mar 31 to Dec 4 2026, 680 games, DraftKings)
| Benchmark | Result |
|---|---|
| Closing line | No edge: the model's disagreements with the close don't predict results |
| Opening line | Market moves toward the model between open and close (t = 10.6); EV >= 4% bets at opening prices: +7.1% ROI (standard error 6.7%) |
| Opening line, starters hidden | Signal halves (t = 5.7) and ROI goes to ~0: about half the edge is knowing the starting goalie before the line adjusts |

So picks (EV >= 4%) are only worth taking early, ideally soon after starters are projected or confirmed and before the total moves. The Slate tab shows the opening and current line for this.

## Model v2

| Piece | What it does | Source |
|---|---|---|
| Goalie ratings | Recency-weighted save % on non-empty-net shots, shrunk toward a slightly-below-average prior (1,500 shots) | NHL play-by-play (`goalieInNetId` on every shot) |
| Team rates | Poisson GLM of regulation goals scored with both goalies in net, on team attack, opponent defense and home ice, with the opposing goalie's rating as an offset, so team defense is measured net of goaltending | NHL play-by-play |
| Starting goalies | Projected/confirmed starters, overridable in the app | DailyFaceoff |
| Late-game chaos | 10-second Monte Carlo of regulation with period- and score-state multipliers, P(goalie pulled \| deficit, time left), 6-on-5 and empty-net scoring rates; a tie after regulation adds exactly one goal (OT winner or shootout winner) | Estimated from NHL play-by-play |
| Market blend | Model probability blended with the no-vig market on the logit scale, weights fit out-of-sample | ESPN / DraftKings closing totals |

Code lives in `R/`:
- `nhl_data.R`: NHL API play-by-play, summarised and cached per game under `cache/nhl/` (gitignored)
- `model_v2.R`: goalie ratings, team model, dynamics estimation, simulator
- `live_inputs.R`: today's schedule, DailyFaceoff starters, ESPN/DraftKings lines with prices
- `slate.R`: per-game and full-slate predictions with EV
- `app_v2_helpers.R`: glue used by `app.R`

## Deploying (Posit Connect)

Connect gives the app 60 seconds to start, but downloading a season of play-by-play and fitting
takes about 2 minutes. So the app starts from `snapshot/model_v3.rds` (pre-fitted model plus
history, ~2 MB, committed), then fetches only the games played since the snapshot and refits in a
background R process (`tools/refresh_model.R`), swapping the new model in after about 30-60
seconds. Rebuild the snapshot now and then so the background top-up stays small:

```
Rscript tools/build_snapshot.R
```

## Backtesting

```
Rscript tools/backtest.R 2025-12-15     # walk-forward, refits every date
Rscript tools/evaluate_backtest.R       # log loss vs market, calibration, ROI at closing prices
Rscript tools/tune_v3.R                 # v3: 12 configs x 5 xG weights, tune/test split
Rscript tools/evaluate_tune_v3.R        # pick on tuning half, report on test half (closing lines)
TUNE_ONLY=12 Rscript tools/tune_v3.R    # rerun one config with opening lines
Rscript tools/evaluate_open_v3.R        # vs opening lines: CLV and ROI at opening prices
```

The backtest needs `cache/nhl/hist_all.rds` and `cache/espn_lines/lines.rds`, which the
`R/nhl_data.R` and `R/espn_lines.R` fetchers build.
