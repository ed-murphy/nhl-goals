# Background model refresh, started by the app (start_model_refresh in R/slate.R).
# Tops up the bundled snapshot's history with games played since it was built,
# refits model v3, and writes cache/model_refresh.rds for the app to pick up.
suppressMessages({ library(dplyr); library(MASS) })
for (f in c("R/nhl_data.R", "R/model_v2.R", "R/model_v3.R", "R/live_inputs.R", "R/slate.R")) source(f)

t0 <- Sys.time()
snap <- readRDS(MODEL_SNAPSHOT_PATH)
hist <- top_up_history(snap$hist)
cat("History:", nrow(snap$hist$meta), "->", nrow(hist$meta), "games\n")
fit <- fit_live(hist)
tmp <- paste0(MODEL_REFRESH_PATH, ".tmp")
saveRDS(list(fit = fit, hist = hist, built = Sys.time()), tmp)
file.rename(tmp, MODEL_REFRESH_PATH)
cat("Refresh done in", round(as.numeric(difftime(Sys.time(), t0, units = "secs"))), "s\n")
