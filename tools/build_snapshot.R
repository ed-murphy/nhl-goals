# Rebuild the model snapshot bundled with the app (snapshot/model_v3.rds).
# Run before deploying, then commit the file:  Rscript tools/build_snapshot.R
# The deployed app refits from it in the background on start, so an old
# snapshot only costs a slower refresh, never a wrong model.
suppressMessages({ library(dplyr); library(MASS) })
for (f in c("R/nhl_data.R", "R/model_v2.R", "R/model_v3.R", "R/live_inputs.R", "R/slate.R")) source(f)

hist <- load_history_v2()
fit <- fit_live(hist)
dir.create(dirname(MODEL_SNAPSHOT_PATH), showWarnings = FALSE)
saveRDS(list(fit = fit, hist = hist, built = Sys.time()), MODEL_SNAPSHOT_PATH)
cat("Snapshot:", nrow(hist$meta), "games, fit as of", format(fit$as_of), "->", MODEL_SNAPSHOT_PATH,
    sprintf("(%.1f MB)\n", file.size(MODEL_SNAPSHOT_PATH) / 1e6))
