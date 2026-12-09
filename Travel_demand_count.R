# Setup -------------------------------------------------------------------
#rm(list=ls()) # Clears workspace

# # Install/call libraries
# install.packages("renv") # Run if you have cloned repository and don't already have renv installed
# renv::restore() # Run once after cloning repository
# renv::install("package") # Run to install new packages
# renv::snapshot() # Run after installing new packages
# renv::init() # Only run when the repository is first created, don't run on cloning an existing repository

# Data for this repository is at https://drive.google.com/drive/folders/1syX_y2lMbo-ETNBXAo24m2FWUK1q60Ux?usp=sharing

pkgs<-c("tidyverse","arrow","sf","fixest")

missing<-pkgs[!vapply(pkgs, requireNamespace, logical(1), quietly=TRUE)]
if (length(missing)>0) {
  stop("Missing packages: ", paste(missing, collapse=", "),
       "\nRun renv::restore()")
}

invisible(lapply(pkgs, library, character.only=TRUE))
rm(pkgs, missing)


# Load data --------------------------------------------------------------
source("Airport_calibration.R")
travel_cost_params <- list(
  auto_cost_per_mile = 0.2503,
  annual_work_hours = 2080,
  vot_fraction = 0.33
)

analysis_year <- 2024L
fit_origin_sample <- NULL  # NULL uses all eligible origins.
n_threads <- max(1L, parallel::detectCores(logical = FALSE) - 2L)
cache_dir <- "Data/intermediate"
counts_path <- file.path(cache_dir, paste0("cbg_site_visits_", analysis_year, ".parquet"))
device_sample_path <- file.path(cache_dir, paste0("dfst_model_source_", analysis_year, ".parquet"))
dir.create(cache_dir, recursive = TRUE, showWarnings = FALSE)


# Eligible destinations -------------------------------------------------
needed_site <- c(
  "id", "Name", "island", "mangrove_presence", "mangrove_m2",
  "beach_area_ha", "tree_canopy_pct", "impervious_pct", "sports_facilities",
  "marine_waterfront", "park_area_m2"
)
if (!exists("df") || !all(needed_site %in% names(df))) {
  stop("Missing site attributes in df: ",
       paste(setdiff(needed_site, if (exists("df")) names(df) else character()),
             collapse = ", "))
}

site_attributes <- df %>%
  sf::st_drop_geometry() %>%
  transmute(
    FEATUREID = as.character(id),
    site_name = as.character(Name),
    island = as.integer(island),
    mangrove_presence = as.integer(mangrove_presence),
    mangrove_ha = as.numeric(mangrove_m2) / 10000,
    log_mangrove_ha = log1p(mangrove_ha),
    beach_area_ha = as.numeric(beach_area_ha),
    log_beach_ha = log1p(beach_area_ha),
    tree_canopy_pct = as.numeric(tree_canopy_pct),
    impervious_pct = as.numeric(impervious_pct),
    sports_facilities = as.integer(sports_facilities),
    marine_waterfront = as.integer(marine_waterfront),
    park_ha = as.numeric(park_area_m2) / 10000,
    log_park_area = log(park_ha)
  ) |> 
  filter(island == 0L)

if (anyNA(site_attributes$FEATUREID) || anyDuplicated(site_attributes$FEATUREID)) {
  stop("Every site must have a unique, nonmissing id.")
}
if (anyNA(site_attributes$island) ||
    !all(site_attributes$island %in% c(0L, 1L))) {
  stop("island must be coded 0 or 1 for every site.")
}
site_checks <- tibble(
  all_sites = nrow(site_attributes),
  island_sites_excluded = sum(site_attributes$island == 1L),
  mainland_sites = sum(site_attributes$island == 0L)
)

site_controls <- c("log_beach_ha", "tree_canopy_pct", "impervious_pct", "log_park_area", "sports_facilities", "marine_waterfront")
site_terms <- c("mangrove_presence", "log_mangrove_ha", site_controls)
if (!all(site_attributes$mangrove_presence %in% c(0L, 1L)) ||
    !all(site_attributes$sports_facilities %in% c(0L, 1L)) ||
    !all(site_attributes$marine_waterfront %in% c(0L, 1L)) ||
    any(!is.finite(as.matrix(site_attributes[site_terms]))) ||
    any(!is.finite(site_attributes$park_ha) | site_attributes$park_ha <= 0) ||
    any(site_attributes$mangrove_ha < 0) ||
    any(site_attributes$beach_area_ha < 0) ||
    any(site_attributes$tree_canopy_pct < 0 | site_attributes$tree_canopy_pct > 100) ||
    any(site_attributes$impervious_pct < 0 | site_attributes$impervious_pct > 100)) {
  stop("Site covariates are missing or invalid; inspect df.")
}

# Device-day analysis sample --------------------------------------------
# Select the longest eligible park visit per device-day, retaining source records.
if (file.exists(device_sample_path)) {
  dfst_selected<-arrow::read_parquet(device_sample_path)
  if ("geom" %in% names(dfst_selected) && inherits(dfst$geom,"sfc")) {
    dfst_selected$geom<-sf::st_as_sfc(
      structure(lapply(dfst_selected$geom,as.raw),class="WKB"),
      crs=sf::st_crs(dfst$geom)
    )
  }
} else {
  dfst_selected<-local({
    if (!exists("dfst",inherits=TRUE)) stop("dfst is required to construct the analysis sample.")
    needed_visits<-c("DEVICEID","DAY_IN_FEATURE","FEATUREID",
                     "CENSUS_BLOCK_GROUP_ID","timespan_min","calibrated_visits")
    if (!all(needed_visits %in% names(dfst))) {
      stop("Missing dfst columns: ",
           paste(setdiff(needed_visits,names(dfst)),collapse=", "))
    }

    rows<-dfst |>
      sf::st_drop_geometry() |>
      dplyr::select(dplyr::all_of(needed_visits)) |>
      mutate(
        .source_row=row_number(),
        DAY_IN_FEATURE=as.Date(DAY_IN_FEATURE),
        FEATUREID=as.character(FEATUREID),
        CENSUS_BLOCK_GROUP_ID=as.character(CENSUS_BLOCK_GROUP_ID)
      ) |>
      filter(
        !is.na(DAY_IN_FEATURE),
        as.integer(format(DAY_IN_FEATURE,"%Y"))==analysis_year,
        !is.na(DEVICEID),!is.na(FEATUREID),!is.na(CENSUS_BLOCK_GROUP_ID),
        is.finite(timespan_min),is.finite(calibrated_visits),calibrated_visits>0
      ) |>
      semi_join(site_attributes |> dplyr::select(FEATUREID),by="FEATUREID") |>
      group_by(DEVICEID,DAY_IN_FEATURE) |>
      slice_max(timespan_min,n=1,with_ties=FALSE) |>
      ungroup() |>
      pull(.source_row)

    dfst[rows,] |>
      mutate(
        DAY_IN_FEATURE=as.Date(DAY_IN_FEATURE),
        FEATUREID=as.character(FEATUREID),
        CENSUS_BLOCK_GROUP_ID=as.character(CENSUS_BLOCK_GROUP_ID)
      )
  })
  if (nrow(dfst_selected)==0L) stop("No visitor-days in the analysis year.")
  local({
    cache<-as.data.frame(dfst_selected)
    if ("geom" %in% names(cache) && inherits(cache$geom,"sfc")) {
      cache$geom<-sf::st_as_binary(cache$geom)
      class(cache$geom)<-c("arrow_binary","vctrs_vctr",class(cache$geom),"list")
    }
    arrow::write_parquet(cache,device_sample_path,compression="zstd")
  })
}

# Aggregate selected visitor-days to origin-site counts.
if (!file.exists(counts_path)) {
  cbg_site_visits<-dfst_selected |>
    sf::st_drop_geometry() |>
    group_by(CENSUS_BLOCK_GROUP_ID,FEATUREID) |>
    summarise(
      device_visitor_days=n(),
      calibrated_visitor_days=sum(calibrated_visits),
      .groups="drop"
    )
  arrow::write_parquet(cbg_site_visits,counts_path,compression="zstd")
}
cbg_site_visits<-arrow::read_parquet(counts_path) |>
  mutate(
    CENSUS_BLOCK_GROUP_ID=as.character(CENSUS_BLOCK_GROUP_ID),
    FEATUREID=as.character(FEATUREID)
  )
if (nrow(cbg_site_visits)==0L) stop("No visitor-days in the analysis year.")
if (nrow(dfst_selected)!=sum(cbg_site_visits$device_visitor_days) ||
    !isTRUE(all.equal(sum(dfst_selected$calibrated_visits),
                      sum(cbg_site_visits$calibrated_visitor_days),
                      tolerance=1e-8))) {
  stop("Cached visit counts do not match selected device records; delete ",
       counts_path," and rerun.")
}


# Construct origin-site model data -------------------------------------------------
cbg_site_model <- local({

  if (!exists("distance_results", inherits=TRUE)) {
    distance_file <- file.path(cache_dir, "travel_distance_results.csv")
    if (!file.exists(distance_file)) stop("Missing distance_results and CSV cache.")
    distance_results <- readr::read_csv(
      distance_file,
      col_types=readr::cols(
        CENSUS_BLOCK_GROUP_ID=readr::col_character(),
        FEATUREID=readr::col_character(),
        .default=readr::col_guess()
      ),
      show_col_types=FALSE
    )
  }

  needed_distance <- c("CENSUS_BLOCK_GROUP_ID", "FEATUREID", "distance_m",
                       "duration_min", "med_hh_income", "osrm_success")
  if (!all(needed_distance %in% names(distance_results))) {
    stop("Missing distance_results columns: ",
         paste(setdiff(needed_distance, names(distance_results)), collapse=", "))
  }

  eligible_origins <- cbg_site_visits %>%
    distinct(CENSUS_BLOCK_GROUP_ID) %>%
    inner_join(
      cbg_population %>%
        filter(is.finite(cbg_population), cbg_population > 0),
      by="CENSUS_BLOCK_GROUP_ID"
    )

  dist_input <- distance_results %>%
    dplyr::select(dplyr::all_of(needed_distance))
  if (inherits(dist_input, c("Dataset", "arrow_dplyr_query"))) {
    dist_input <- dplyr::collect(dist_input)
  }

  model <- dist_input %>%
    mutate(
      CENSUS_BLOCK_GROUP_ID=as.character(CENSUS_BLOCK_GROUP_ID),
      FEATUREID=as.character(FEATUREID)
    ) %>%
    semi_join(eligible_origins, by="CENSUS_BLOCK_GROUP_ID") %>%
    inner_join(
      site_attributes %>%
        dplyr::select(FEATUREID, mangrove_ha, park_ha, dplyr::all_of(site_terms)),
      by="FEATUREID"
    ) %>%
    filter(
      osrm_success,
      is.finite(distance_m), is.finite(duration_min),
      is.finite(med_hh_income), med_hh_income > 0,
      distance_m >= 0, duration_min >= 0
    ) %>%
    mutate(
      # Generalized round-trip travel cost in dollars.
      travel_cost_dollars=
        (distance_m / 1000 / 1.609344) * travel_cost_params$auto_cost_per_mile +
        (duration_min / 60) * travel_cost_params$vot_fraction *
        med_hh_income / travel_cost_params$annual_work_hours
    ) %>%
    dplyr::select(
      CENSUS_BLOCK_GROUP_ID, FEATUREID, travel_cost_dollars,
      med_hh_income, mangrove_ha, park_ha, dplyr::all_of(site_terms)
    )

  if (anyDuplicated(model[c("CENSUS_BLOCK_GROUP_ID", "FEATUREID")])) {
    stop("Duplicate origin-site travel pairs.")
  }

  chosen_unmatched <- cbg_site_visits %>%
    semi_join(eligible_origins, by="CENSUS_BLOCK_GROUP_ID") %>%
    anti_join(model, by=c("CENSUS_BLOCK_GROUP_ID", "FEATUREID"))

  if (nrow(chosen_unmatched) > 0) {
    warning(
      nrow(chosen_unmatched),
      " observed CBG-site pairs excluded due to invalid travel routes (",
      sum(chosen_unmatched$device_visitor_days),
      " device visitor-days; ",
      round(
        100 * sum(chosen_unmatched$device_visitor_days) /
          sum(cbg_site_visits$device_visitor_days),
        4
      ),
      "% of observed device visitor-days)."
    )
  }

  model <- model %>%
    left_join(
      cbg_site_visits %>%
        dplyr::select(CENSUS_BLOCK_GROUP_ID, FEATUREID,
                      device_visitor_days, calibrated_visitor_days),
      by=c("CENSUS_BLOCK_GROUP_ID", "FEATUREID")
    ) %>%
    mutate(
      device_visitor_days=replace_na(device_visitor_days, 0L),
      calibrated_visitor_days=replace_na(calibrated_visitor_days, 0)
    ) %>%
    group_by(CENSUS_BLOCK_GROUP_ID) %>%
    filter(any(device_visitor_days > 0)) %>%
    ungroup()

  # Select origin choice sets for estimation.
  if (!is.null(fit_origin_sample)) {
    set.seed(20261020)
    sample_origins <- model %>%
      distinct(CENSUS_BLOCK_GROUP_ID) %>%
      pull(CENSUS_BLOCK_GROUP_ID)

    model <- model %>%
      filter(CENSUS_BLOCK_GROUP_ID %in% sample(
        sample_origins, min(fit_origin_sample, length(sample_origins))
      ))
  }

  model
})

# Retain the device records represented by the final origin-site choice sets.
dfst_model<-dfst_selected |>
  inner_join(
    cbg_site_model |>
      filter(device_visitor_days>0) |>
      dplyr::select(
        CENSUS_BLOCK_GROUP_ID,FEATUREID,
        rum_travel_cost_dollars=travel_cost_dollars
      ),
    by=c("CENSUS_BLOCK_GROUP_ID","FEATUREID")
  )

rm(dfst_selected)

# Verify device-level and model-level visitation totals.
stopifnot(
  nrow(dfst_model)==sum(cbg_site_model$device_visitor_days),
  isTRUE(all.equal(
    sum(dfst_model$calibrated_visits),
    sum(cbg_site_model$calibrated_visitor_days),
    tolerance=1e-8
  ))
)

# Check destination coverage
choice_set_coverage <- cbg_site_model %>%
  count(CENSUS_BLOCK_GROUP_ID, name = "available_sites") %>%
  summarise(
    origins = n(),
    eligible_sites = nrow(site_attributes),
    complete_origins = sum(available_sites == nrow(site_attributes)),
    minimum_sites = min(available_sites),
    median_sites = median(available_sites),
    .groups = "drop"
  )

if (choice_set_coverage$complete_origins < choice_set_coverage$origins) {
  warning("Some CBGs have incomplete OSRM choice sets; investigate before interpreting welfare.")
}

# Stage 1: conditional destination choice -------------------------------
# Nested specifications assess coefficient sensitivity to site controls.
fit_site_choice <- function(mangrove_term, controls = character(), data = cbg_site_model) {
  rhs <- c("travel_cost_dollars", mangrove_term, controls)

  formula <- stats::as.formula(paste(
    "device_visitor_days ~", paste(rhs, collapse = " + "),
    "| CENSUS_BLOCK_GROUP_ID"
  ))

  fit <- fixest::fepois(
    formula,
    data = data,
    vcov = ~ CENSUS_BLOCK_GROUP_ID + FEATUREID,
    nthreads = n_threads,
    lean = TRUE
  )

  b <- stats::coef(fit)

  if (!isTRUE(fit$convStatus) || stats::nobs(fit)!=nrow(data)) {
    stop("Incomplete or nonconverged destination-choice fit.")
  }
  if (!all(rhs %in% names(b))) {
    stop("Omitted site-choice coefficients: ",
         paste(setdiff(rhs, names(b)), collapse = ", "))
  }

  if (!is.finite(b[["travel_cost_dollars"]]) ||
      b[["travel_cost_dollars"]] >= 0) {
    stop("Travel-cost coefficient must be negative for money-metric welfare.")
  }

  fit
}

# Full destination-choice specification and staged controls
mangrove_joint<-c("mangrove_presence","log_mangrove_ha")
stopifnot(all(site_attributes$mangrove_presence==as.integer(site_attributes$mangrove_ha>0)))
m_site_joint<-fit_site_choice(mangrove_joint,site_controls)
m_site_progression<-list(
  "Travel cost"=fit_site_choice(mangrove_joint),
  "Park area"=fit_site_choice(mangrove_joint,"log_park_area"),
  "Full model"=m_site_joint
)

# Utility, accessibility and restoration changes
systematic_utility<-function(fit,data) {
  b<-coef(fit)
  stopifnot(all(names(b) %in% names(data)),all(is.finite(b)))
  V<-numeric(nrow(data))
  for(term in names(b)) V<-V+unname(b[[term]])*data[[term]]
  V
}

mangrove_basis<-function(area,park_area,terms) {
  cbind(
    mangrove_presence=as.numeric(area>0),
    log_mangrove_ha=log1p(area),
    mangrove_ha=area,
    mangrove_share=area/park_area
  )[,terms,drop=FALSE]
}

mangrove_change<-function(b,area,park_area,increment=1) {
  terms<-intersect(c(mangrove_joint,"mangrove_ha","mangrove_share"),names(b))
  as.numeric((mangrove_basis(area+increment,park_area,terms)-
                mangrove_basis(area,park_area,terms)) %*% b[terms])
}

linked_welfare<-function(visits,gamma,delta_iv) {
  if(abs(gamma)<1e-10) visits*delta_iv else visits*expm1(gamma*delta_iv)/gamma
}

joint_mangrove_p<-function(fit) {
  if(!all(mangrove_joint %in% names(coef(fit)))) return(NA_real_)
  tryCatch({
    test<-fixest::wald(fit,keep="^(mangrove_presence|log_mangrove_ha)$",print=FALSE)
    stopifnot(length(test[["p"]])==1L,is.finite(test[["p"]]),test[["df1"]]==2L)
    as.numeric(test[["p"]])
  },error=function(e) {
    warning("Joint mangrove Wald test unavailable: ",conditionMessage(e))
    NA_real_
  })
}

# Stage 1: inclusive values, excluding origin nuisance fixed effects ----
cbg_site_model$V_joint<-systematic_utility(m_site_joint,cbg_site_model)

make_annual<-function(data,fit) {
  data |>
    group_by(CENSUS_BLOCK_GROUP_ID) |>
    summarise(
      device_visitor_days=sum(device_visitor_days),
      calibrated_visitor_days=sum(calibrated_visitor_days),
      med_hh_income=first(med_hh_income),
      IV_joint=max(V_joint)+log(sum(exp(V_joint-max(V_joint)))),
      .groups="drop"
    ) |>
    inner_join(cbg_population,by="CENSUS_BLOCK_GROUP_ID") |>
    mutate(
      monetary_iv_joint=IV_joint/-unname(coef(fit)[["travel_cost_dollars"]]),
      log_income=log(med_hh_income),
      state_fips=substr(CENSUS_BLOCK_GROUP_ID,1,2)
    )
}

# Stage 2: annual trip frequency ---------------------------------------
cbg_annual<-make_annual(cbg_site_model,m_site_joint)
stopifnot(
  nrow(cbg_annual)==choice_set_coverage$origins,
  all(is.finite(cbg_annual$calibrated_visitor_days)),
  all(is.finite(cbg_annual$log_income)),
  all(is.finite(cbg_annual$monetary_iv_joint)),
  all(cbg_annual$cbg_population>0)
)

fit_frequency<-function(iv_term,data=cbg_annual) {
  terms<-c(iv_term,"log_income")
  fml<-reformulate(terms,response="calibrated_visitor_days")
  y<-data$calibrated_visitor_days
  offset<-log(data$cbg_population)
  X<-as.matrix(data[,terms,drop=FALSE])
  stopifnot(all(is.finite(X)),all(is.finite(y)),all(y>=0),
            sum(y)>0,all(is.finite(offset)))

  fit<-fixest::fepois(
    fml,offset=~log(cbg_population),data=data,vcov="hetero",
    nthreads=n_threads,glm.iter=100,lean=FALSE
  )
  valid_fit<-function(fit) {
    !is.null(fit) && isTRUE(fit$convStatus) &&
      nobs(fit)==nrow(data) &&
      all(c("(Intercept)",terms) %in% names(coef(fit))) &&
      all(is.finite(coef(fit)))
  }
  if(valid_fit(fit)) return(fit)

  message("Nonconverged frequency PPML; solving the same score equations independently.")
  Z<-scale(X)
  center<-attr(Z,"scaled:center")
  spread<-attr(Z,"scaled:scale")
  stopifnot(all(is.finite(Z)),all(is.finite(spread)),all(spread>0))
  D<-cbind(1,Z)
  total<-sum(y)

  # Profile out the intercept and solve the two-dimensional Poisson objective.
  # Normalization and log-sum-exp affect numerical conditioning, not the model.
  target<-drop(crossprod(Z,y))/total
  profile<-function(theta) {
    a<-offset+drop(Z%*%theta)
    m<-max(a)
    w<-exp(a-m)
    p<-w/sum(w)
    zbar<-drop(crossprod(Z,p))
    list(
      value=m+log(sum(w))-sum(target*theta),
      gradient=zbar-target,
      hessian=crossprod(Z,Z*p)-tcrossprod(zbar),
      intercept=log(total)-m-log(sum(w))
    )
  }
  opt<-stats::nlminb(
    start=rep(0,ncol(Z)),
    objective=function(theta) profile(theta)$value,
    gradient=function(theta) profile(theta)$gradient,
    hessian=function(theta) profile(theta)$hessian,
    control=list(iter.max=500,eval.max=1000,rel.tol=1e-13)
  )
  ref<-profile(opt$par)
  slopes<-opt$par/spread
  start<-setNames(
    c(ref$intercept-sum(center*slopes),unname(slopes)),
    c("(Intercept)",terms)
  )

  # Verify the original PPML score in standardized coordinates. The Newton
  # correction is a dimensionless measure of distance from the optimum.
  score_check<-function(b) {
    b<-b[c("(Intercept)",terms)]
    mu<-exp(offset+unname(b[1L])+drop(X%*%b[-1L]))
    if(any(!is.finite(mu))) return(c(score=Inf,newton=Inf))
    score<-drop(crossprod(D,y-mu))/total
    H<-crossprod(D,D*mu)/total
    step<-tryCatch(solve(H,score),error=function(e) rep(Inf,ncol(D)))
    c(score=max(abs(score)),newton=max(abs(step)))
  }
  close_to_optimum<-function(b) {
    checks<-score_check(b)
    all(is.finite(checks)) && checks[["score"]]<1e-7 && checks[["newton"]]<1e-5
  }
  reference_check<-score_check(start)
  if(!close_to_optimum(start)) {
    stop("Independent PPML solution failed score validation: ",iv_term,
         "; optimizer code=",opt$convergence,
         "; normalized score=",signif(reference_check[["score"]],5),
         "; Newton correction=",signif(reference_check[["newton"]],5))
  }

  validated_fixest<-function(fit) {
    if(!valid_fit(fit) || !close_to_optimum(coef(fit))) return(FALSE)
    b<-coef(fit)[c("(Intercept)",terms)]
    mu<-exp(offset+unname(b[1L])+drop(X%*%b[-1L]))
    predicted<-tryCatch(as.numeric(predict(fit,type="response")),
                        error=function(e) numeric())
    length(predicted)==length(y) && all(is.finite(predicted)) &&
      all(predicted>=0) && abs(sum(predicted)/total-1)<1e-7 &&
      sum(abs(predicted-mu))/total<1e-7
  }

  # The generic quasi-Poisson log-link uses the same PPML score equations,
  # but bypasses fixest's optimized Poisson deviance calculation.
  # Keep heteroskedasticity-robust inference and original predictor units.
  fit<-tryCatch(fixest::feglm(
    fml,offset=~log(cbg_population),data=data,vcov="hetero",
    family=stats::quasipoisson(link="log"),start=start,
    nthreads=1,glm.iter=100,glm.tol=1e-8,lean=FALSE
  ),error=function(e) {
    message("Generic PPML retry: ",conditionMessage(e))
    NULL
  })
  if(!validated_fixest(fit)) {
    message("Retrying the standard Poisson solver at a relative deviance tolerance of 1e-6.")
    fit<-tryCatch(fixest::fepois(
      fml,offset=~log(cbg_population),data=data,vcov="hetero",
      start=start,nthreads=1,glm.iter=100,glm.tol=1e-6,lean=FALSE
    ),error=function(e) {
      message("Standard PPML retry: ",conditionMessage(e))
      NULL
    })
  }

  if(!validated_fixest(fit)) {
    # Robustness frequency models are used only for coefficients/predictions;
    # they are not passed to fixest-specific regression table methods.
    if(iv_term!="monetary_iv") {
      stop("Frequency PPML could not be represented by a validated fixest fit: ",iv_term)
    }
    message("Using base R log-link PPML for this robustness frequency model.")
    fit<-stats::glm(
      update(fml,.~.+offset(log(cbg_population))),data=data,
      family=stats::quasipoisson(link="log"),start=start,
      control=stats::glm.control(epsilon=1e-10,maxit=100)
    )
    stopifnot(isTRUE(fit$converged),nobs(fit)==nrow(data),
              close_to_optimum(coef(fit)))

    # HC1 sandwich covariance in the original coefficient units.
    mu<-as.numeric(fitted(fit))
    bread<-solve(crossprod(D,D*mu))
    meat<-crossprod(D*(y-mu))
    transform<-rbind(c(1,-center/spread),cbind(0,diag(1/spread)))
    V<-transform%*%bread%*%meat%*%bread%*%t(transform)*
      nrow(D)/(nrow(D)-ncol(D))
    dimnames(V)<-list(names(start),names(start))
    attr(fit,"vcov_hetero")<-V
  }

  checks<-score_check(coef(fit))
  predicted<-as.numeric(predict(fit,type="response"))
  stopifnot(length(predicted)==length(y),all(is.finite(predicted)),
            all(predicted>=0),abs(sum(predicted)/total-1)<1e-7)
  attr(fit,"ppml_score_check")<-checks
  message("Validated frequency PPML: normalized score=",signif(checks[["score"]],4),
          "; Newton correction=",signif(checks[["newton"]],4))
  fit
}

m_freq_joint<-fit_frequency("monetary_iv_joint")
cbg_annual<-cbg_annual |>
  mutate(
    predicted_visits_joint=as.numeric(predict(m_freq_joint,type="response")),
    observed_visitor_days_per_resident=calibrated_visitor_days/cbg_population,
    predicted_rate_joint=predicted_visits_joint/cbg_population
  )
if(coef(m_freq_joint)[["monetary_iv_joint"]]<=0) {
  warning("Nonpositive accessibility response; review welfare interpretation.")
}

# One-hectare restoration welfare -----------------------------------------
# Convert one hectare of existing non-canopy land to mature mangrove canopy.
# Feasibility is a spatial screen, not an assessment of ecological suitability.
site_marginals<-local({
  b<-coef(m_site_joint)
  gamma<-unname(coef(m_freq_joint)[["monetary_iv_joint"]])
  cost_coef<--unname(b[["travel_cost_dollars"]])
  sites<-site_attributes |>
    mutate(
      restoration_capacity_ha=pmax(0,pmin(
        park_ha*(100-tree_canopy_pct)/100,park_ha-mangrove_ha)),
      one_ha_feasible=restoration_capacity_ha>=1 & marine_waterfront==1L,
      intervention=if_else(mangrove_presence==0L,"Establishment","Expansion"),
      delta_m=mangrove_change(b,mangrove_ha,park_ha),
      delta_c=unname(b[["tree_canopy_pct"]])*100/park_ha
    ) |>
    filter(one_ha_feasible)

  d<-cbg_site_model |>
    semi_join(sites,by="FEATUREID") |>
    dplyr::select(CENSUS_BLOCK_GROUP_ID,FEATUREID,V_joint,calibrated_visitor_days) |>
    inner_join(
      cbg_annual |>
        dplyr::select(CENSUS_BLOCK_GROUP_ID,IV_joint,predicted_visits_joint,
                      calibrated_annual_visits=calibrated_visitor_days),
      by="CENSUS_BLOCK_GROUP_ID"
    ) |>
    inner_join(sites |> dplyr::select(FEATUREID,delta_m,delta_c),by="FEATUREID") |>
    mutate(
      p0=exp(V_joint-IV_joint),
      iv_m=log1p(p0*expm1(delta_m))/cost_coef,
      iv_c=log1p(p0*expm1(delta_c))/cost_coef,
      iv_both=log1p(p0*expm1(delta_m+delta_c))/cost_coef,
      w_m=linked_welfare(predicted_visits_joint,gamma,iv_m),
      w_c=linked_welfare(predicted_visits_joint,gamma,iv_c),
      w_both=linked_welfare(predicted_visits_joint,gamma,iv_both),
      direct=predicted_visits_joint*p0*(delta_m+delta_c)/cost_coef,
      substitution=predicted_visits_joint*iv_both-direct,
      frequency=w_both-predicted_visits_joint*iv_both
    ) |>
    group_by(FEATUREID) |>
    summarise(
      calibrated_site_visitor_days=sum(calibrated_visitor_days),
      conditional_annual_dollars_1ha=sum(calibrated_annual_visits*iv_both),
      linked_annual_dollars_1ha=sum(w_both),
      predicted_annual_visit_change_1ha=sum(predicted_visits_joint*expm1(gamma*iv_both)),
      mangrove_only_welfare_1ha=sum(w_m),
      mangrove_welfare_1ha=sum((w_m+w_both-w_c)/2),
      canopy_welfare_1ha=sum((w_c+w_both-w_m)/2),
      direct_welfare=sum(direct),
      substitution_welfare=sum(substitution),
      frequency_adjustment=sum(frequency),
      .groups="drop"
    ) |>
    inner_join(sites |> dplyr::select(FEATUREID,site_name,mangrove_presence,
      mangrove_ha,park_ha,tree_canopy_pct,restoration_capacity_ha,
      one_ha_feasible,intervention),by="FEATUREID") |>
    arrange(desc(linked_annual_dollars_1ha))

  stopifnot(
    nrow(d)>0L,all(is.finite(d$linked_annual_dollars_1ha)),
    isTRUE(all.equal(d$mangrove_welfare_1ha+d$canopy_welfare_1ha,
                     d$linked_annual_dollars_1ha,tolerance=1e-7)),
    isTRUE(all.equal(d$direct_welfare+d$substitution_welfare+d$frequency_adjustment,
                     d$linked_annual_dollars_1ha,tolerance=1e-7))
  )
  d
})

# Predicted visitation across observed mangrove cover and an area gradient
# Change one focal destination at a time, holding other parks and origin demand fixed.
rum_visitation<-local({
  sites<-site_attributes
  observed_ids<-sites$FEATUREID[sites$mangrove_ha>0]
  max_area<-as.numeric(quantile(sites$mangrove_ha[sites$mangrove_ha>0],.90))
  reference_ids<-sites$FEATUREID[sites$park_ha>=max_area &
    sites$FEATUREID %in% unique(dfst_model$FEATUREID)]
  stopifnot(is.finite(max_area),max_area>0,length(observed_ids)>0,
            length(reference_ids)>0)

  b<-coef(m_site_joint)[mangrove_joint]
  S<-vcov(m_site_joint)[mangrove_joint,mangrove_joint,drop=FALSE]
  d<-cbg_site_model |>
    filter(FEATUREID %in% union(observed_ids,reference_ids)) |>
    dplyr::select(CENSUS_BLOCK_GROUP_ID,FEATUREID,V_joint,mangrove_ha)
  i<-match(d$CENSUS_BLOCK_GROUP_ID,cbg_annual$CENSUS_BLOCK_GROUP_ID)
  stopifnot(!anyNA(i),all(union(observed_ids,reference_ids) %in% d$FEATUREID))
  N<-cbg_annual$predicted_visits_joint[i]
  p<-exp(d$V_joint-cbg_annual$IV_joint[i])
  stopifnot(all(is.finite(p)),all(p>=0 & p<=1+1e-10),
            all(is.finite(N)),all(N>=0))
  delta<-b[["mangrove_presence"]]*as.numeric(d$mangrove_ha>0)+
    b[["log_mangrove_ha"]]*log1p(d$mangrove_ha)
  log_odds_zero<-qlogis(pmin(1,p))-delta
  stopifnot(isTRUE(all.equal(plogis(log_odds_zero+delta),pmin(1,p),tolerance=1e-10)))

  # A: each mangrove-containing park at its observed area versus zero mangroves.
  # The interval varies the mangrove coefficients, conditional on zero-cover
  # baseline choice probabilities and predicted origin totals.
  observed<-local({
    j<-which(d$FEATUREID %in% observed_ids)
    p0<-plogis(log_odds_zero[j])
    p1<-plogis(log_odds_zero[j]+delta[j])
    baseline<-sum(N[j]*p0)
    counterfactual<-sum(N[j]*p1)
    stopifnot(is.finite(baseline),baseline>0,is.finite(counterfactual),counterfactual>0)
    log_ratio<-log(counterfactual/baseline)
    w<-N[j]*p1*(1-p1)/counterfactual
    L<-c(mangrove_presence=sum(w),log_mangrove_ha=sum(w*log1p(d$mangrove_ha[j])))
    se<-sqrt(max(0,drop(t(L)%*%S%*%L)))
    tibble(model="rum",n_units=length(observed_ids),
      percent_change=100*expm1(log_ratio),
      ci_low=100*expm1(log_ratio-1.96*se),ci_high=100*expm1(log_ratio+1.96*se),
      baseline_predicted_visits=baseline,counterfactual_predicted_visits=counterfactual)
  })

  # B: reset a fixed set of visited parks large enough for the entire gradient.
  # All other park attributes are held fixed; this is not a restoration scenario.
  j<-which(d$FEATUREID %in% reference_ids)
  log_odds_zero<-log_odds_zero[j]
  N<-N[j]
  rm(d,i,p,delta,j)
  baseline<-sum(N*plogis(log_odds_zero))
  stopifnot(is.finite(baseline),baseline>0)
  change<-function(x) 100*(sum(N*plogis(log_odds_zero+x))/baseline-1)
  area<-c(0,seq(max_area/10000,max_area,length.out=80))
  curves<-purrr::map_dfr(area,function(a) {
    L<-c(mangrove_presence=as.numeric(a>0),log_mangrove_ha=log1p(a))
    eta<-sum(L*b)
    se<-sqrt(max(0,drop(t(L)%*%S%*%L)))
    tibble(model="rum",mangrove_ha=a,percent_change=change(eta),
      ci_low=change(eta-1.96*se),ci_high=change(eta+1.96*se))
  })
  stopifnot(all(is.finite(curves$percent_change)),
    all(curves$ci_low<=curves$percent_change+1e-10),
    all(curves$percent_change<=curves$ci_high+1e-10),
    abs(curves$percent_change[1])<1e-10)
  list(observed=observed,curves=curves,observed_ids=observed_ids,
       n_reference=length(reference_ids),max_area=max_area)
})

# Geographic sensitivity: Florida-origin visitors ----------------------
florida<-local({
  model<-cbg_site_model |>
    filter(substr(CENSUS_BLOCK_GROUP_ID,1,2)=="12")
  if(nrow(model)==0L) stop("No Florida-origin observations.")
  site_joint<-fit_site_choice(mangrove_joint,site_controls,data=model)
  model$V_joint<-systematic_utility(site_joint,model)
  annual<-make_annual(model,site_joint)
  frequency_joint<-fit_frequency("monetary_iv_joint",data=annual)
  list(
    models=list(site_joint=site_joint,frequency_joint=frequency_joint),
    coverage=tibble(
      origin_cbgs=nrow(annual),
      represented_parks=n_distinct(model$FEATUREID),
      represented_population=sum(annual$cbg_population),
      device_visitor_days=sum(annual$device_visitor_days),
      calibrated_visitor_days=sum(annual$calibrated_visitor_days),
      share_calibrated_visitor_days=sum(annual$calibrated_visitor_days)/
        sum(cbg_annual$calibrated_visitor_days)
    )
  )
})

# Destination sample sensitivity: marine waterfront parks ----------------
waterfront<-local({
  model<-cbg_site_model |>
    filter(marine_waterfront==1L) |>
    group_by(CENSUS_BLOCK_GROUP_ID) |>
    filter(any(device_visitor_days>0)) |>
    ungroup()
  stopifnot(nrow(model)>0L,n_distinct(model$mangrove_presence)==2L)

  site_joint<-fit_site_choice(
    mangrove_joint,setdiff(site_controls,"marine_waterfront"),data=model
  )

  model$V_joint<-systematic_utility(site_joint,model)
  annual<-make_annual(model,site_joint)
  stopifnot(nrow(annual)==n_distinct(model$CENSUS_BLOCK_GROUP_ID),
            all(annual$device_visitor_days>0))
  frequency_joint<-fit_frequency("monetary_iv_joint",data=annual)

  list(
    models=list(site_joint=site_joint,frequency_joint=frequency_joint),
    coverage=tibble(
      origin_cbgs=nrow(annual),
      eligible_parks=sum(site_attributes$marine_waterfront==1L),
      represented_parks=n_distinct(model$FEATUREID),
      represented_population=sum(annual$cbg_population),
      device_visitor_days=sum(annual$device_visitor_days),
      calibrated_visitor_days=sum(annual$calibrated_visitor_days),
      share_calibrated_visitor_days=sum(annual$calibrated_visitor_days)/
        sum(cbg_annual$calibrated_visitor_days)
    ),
    inventory=site_attributes |>
      count(marine_waterfront,mangrove_presence,name="parks") |>
      tidyr::complete(marine_waterfront=0:1,mangrove_presence=0:1,
                      fill=list(parks=0L))
  )
})

# Retained estimates and welfare summaries --------------------------------
rum_results<-local({
  coverage<-cbg_annual |>
    summarise(
      origin_cbgs=n(),mainland_sites=nrow(site_attributes),
      represented_parks=n_distinct(cbg_site_model$FEATUREID),
      represented_population=sum(cbg_population),
      observed_device_visitor_days=sum(device_visitor_days),
      calibrated_visitor_days=sum(calibrated_visitor_days),
      predicted_visitor_days_joint=sum(predicted_visits_joint),
      annual_visitor_days_per_resident=sum(calibrated_visitor_days)/sum(cbg_population)
    )
  fits<-list(
    "All origins: site choice"=m_site_joint,
    "All origins: annual frequency"=m_freq_joint,
    "Florida: site choice"=florida$models$site_joint,
    "Florida: annual frequency"=florida$models$frequency_joint,
    "Waterfront: site choice"=waterfront$models$site_joint,
    "Waterfront: annual frequency"=waterfront$models$frequency_joint
  )
  coefficients<-purrr::imap_dfr(fits,function(fit,model) {
    ct<-fixest::coeftable(fit)
    tibble(model=model,term=rownames(ct),estimate=as.numeric(ct[,1]),
           se=as.numeric(ct[,2]),p_value=as.numeric(ct[,4]))
  })
  model_fit<-purrr::imap_dfr(fits,~tibble(
    model=.y,observations=nobs(.x),aic=AIC(.x)))
  frequency_effects<-tibble(
    model=c("All origins","Florida origins","Waterfront parks only"),
    coefficient_per_dollar=c(coef(m_freq_joint)[["monetary_iv_joint"]],
      coef(florida$models$frequency_joint)[["monetary_iv_joint"]],
      coef(waterfront$models$frequency_joint)[["monetary_iv_joint"]])
  ) |>
    mutate(percent_change_visits_per_dollar=100*expm1(coefficient_per_dollar))
  responses<-site_marginals |>
    filter(calibrated_site_visitor_days>0) |>
    mutate(net_welfare=direct_welfare+substitution_welfare+frequency_adjustment)
  restoration_summary<-responses |>
    group_by(intervention) |>
    summarise(
      feasible_visited_parks=n(),
      median_annual_welfare=median(linked_annual_dollars_1ha),
      median_welfare_per_visit=median(linked_annual_dollars_1ha/calibrated_site_visitor_days),
      .groups="drop"
    )
  list(
    models=list(site_joint=m_site_joint,frequency_joint=m_freq_joint,
                site_progression=m_site_progression,florida=florida$models,
                waterfront=waterfront$models),
    tables=list(
      inventory=site_checks,choice_set_coverage=choice_set_coverage,
      population_coverage=coverage,florida_coverage=florida$coverage,
      waterfront_coverage=waterfront$coverage,waterfront_inventory=waterfront$inventory,
      coefficients=coefficients,model_fit=model_fit,frequency_effects=frequency_effects,
      site_marginals=site_marginals,site_responses=responses,
      restoration_summary=restoration_summary,
      visitation_predictions=rum_visitation,
      progression_joint_p=purrr::map_dbl(m_site_progression,joint_mangrove_p),
      florida_joint_p=joint_mangrove_p(florida$models$site_joint),
      waterfront_joint_p=joint_mangrove_p(waterfront$models$site_joint)
    ),
    data=list(cbg_annual=cbg_annual,site_attributes=site_attributes)
  )
})
rm(florida,waterfront,rum_visitation)

# Robustness checks -------------------------------------------------------
rum_results$robustness<-local({

  stopifnot(
    !anyDuplicated(Oleta$month),
    !is.null(site_marginals),
    all(site_marginals$one_ha_feasible),
    all(site_attributes$mangrove_presence==
          as.integer(site_attributes$mangrove_ha>0))
  )

  # Alternative visitation calibration
  oleta_counts<-dfst_model |>
    sf::st_drop_geometry() |>
    transmute(
      CENSUS_BLOCK_GROUP_ID,
      FEATUREID,
      oleta_visits=Oleta$visitorcountperdevice[
        match(
          as.integer(format(as.Date(DAY_IN_FEATURE),"%m")),
          Oleta$month
        )
      ]
    )

  stopifnot(
    all(is.finite(oleta_counts$oleta_visits)),
    all(oleta_counts$oleta_visits>0)
  )

  oleta_counts<-oleta_counts |>
    group_by(CENSUS_BLOCK_GROUP_ID,FEATUREID) |>
    summarise(
      oleta_visitor_days=sum(oleta_visits),
      .groups="drop"
    )

  d<-cbg_site_model |>
    dplyr::select(
      CENSUS_BLOCK_GROUP_ID,FEATUREID,
      device_visitor_days,calibrated_visitor_days,
      travel_cost_dollars,mangrove_ha,park_ha,
      mangrove_presence,log_mangrove_ha,
      all_of(site_controls)
    ) |>
    left_join(
      oleta_counts,
      by=c("CENSUS_BLOCK_GROUP_ID","FEATUREID")
    ) |>
    mutate(
      oleta_visitor_days=replace_na(oleta_visitor_days,0),
      mangrove_share=mangrove_ha/park_ha
    )

  stopifnot(
    nrow(d)==nrow(cbg_site_model),
    all((d$device_visitor_days>0)==
          (d$oleta_visitor_days>0)),
    isTRUE(all.equal(
      sum(d$oleta_visitor_days),
      sum(oleta_counts$oleta_visitor_days),
      tolerance=1e-8
    ))
  )

  rm(oleta_counts)

  sites<-site_attributes |>
    left_join(
      d |>
        group_by(FEATUREID) |>
        summarise(
          airport_visits=sum(calibrated_visitor_days),
          oleta_visits=sum(oleta_visitor_days),
          .groups="drop"
        ),
      by="FEATUREID"
    ) |>
    mutate(
      airport_visits=replace_na(airport_visits,0),
      oleta_visits=replace_na(oleta_visits,0),
      feasible=FEATUREID %in% site_marginals$FEATUREID &
        airport_visits>0 & oleta_visits>0
    )

  origin_index<-match(
    d$CENSUS_BLOCK_GROUP_ID,
    cbg_annual$CENSUS_BLOCK_GROUP_ID
  )

  site_index<-match(d$FEATUREID,sites$FEATUREID)

  stopifnot(
    !anyNA(origin_index),
    !anyNA(site_index),
    n_distinct(origin_index)==nrow(cbg_annual),
    any(sites$feasible)
  )

  welfare_rows<-which(sites$feasible[site_index])
  welfare_sites<-site_index[welfare_rows]
  welfare_origins<-origin_index[welfare_rows]

  annual_oleta<-as.numeric(
    rowsum(
      d$oleta_visitor_days,
      group=origin_index,
      reorder=TRUE
    )
  )

  stopifnot(
    isTRUE(all.equal(
      sum(d$calibrated_visitor_days),
      sum(cbg_annual$calibrated_visitor_days),
      tolerance=1e-8
    )),
    isTRUE(all.equal(
      sum(annual_oleta),sum(sites$oleta_visits),
      tolerance=1e-8
    ))
  )

  # Mangrove functional forms
  mangrove_terms<-list(
    "Presence"="mangrove_presence",
    "Log extent"="log_mangrove_ha",
    "Linear extent"="mangrove_ha",
    "Presence + extent"=c(
      "mangrove_presence","log_mangrove_ha"
    ),
    "Proportional coverage"="mangrove_share"
  )

  specifications<-tribble(
    ~calibration,       ~form,
    "Baseline",         "Presence + extent",
    "Airport-weighted", "Presence + extent",
    "Oleta-weighted",   "Presence + extent",
    "Baseline",         "Presence",
    "Baseline",         "Log extent",
    "Baseline",         "Linear extent",
    "Baseline",         "Proportional coverage"
  )

  # Alternative destination-choice and frequency models
  fit_robustness<-function(calibration,form) {

    terms<-mangrove_terms[[form]]

    outcome<-switch(
      calibration,
      "Baseline"="device_visitor_days",
      "Airport-weighted"="calibrated_visitor_days",
      "Oleta-weighted"="oleta_visitor_days"
    )

    rhs<-c("travel_cost_dollars",terms,site_controls)

    existing<-calibration=="Baseline" &&
      form=="Presence + extent"

    fit<-if(existing) {

      m_site_joint

    } else {

      fixest::fepois(
        as.formula(paste(
          outcome,"~",paste(rhs,collapse=" + "),
          "| CENSUS_BLOCK_GROUP_ID"
        )),
        data=d,
        vcov=~CENSUS_BLOCK_GROUP_ID+FEATUREID,
        nthreads=n_threads,
        lean=TRUE
      )

    }

    b<-coef(fit)

    stopifnot(
      stats::nobs(fit)==nrow(d),
      isTRUE(fit$convStatus),
      all(rhs %in% names(b)),
      all(is.finite(b)),
      b[["travel_cost_dollars"]]<0
    )

    cost_coef<--unname(b[["travel_cost_dollars"]])

    # Inclusive values
    V<-systematic_utility(fit,d)

    IV<-tibble(
      origin=origin_index,
      V=V
    ) |>
      group_by(origin) |>
      summarise(
        IV=max(V)+log(sum(exp(V-max(V)))),
        .groups="drop"
      ) |>
      arrange(origin) |>
      pull(IV)

    annual<-cbg_annual |>
      transmute(
        CENSUS_BLOCK_GROUP_ID,
        cbg_population,
        log_income,
        state_fips,
        calibrated_visitor_days=if(
          calibration=="Oleta-weighted"
        ) annual_oleta else calibrated_visitor_days,
        monetary_iv=IV/cost_coef
      )

    if(existing) {

      stopifnot(isTRUE(all.equal(IV,cbg_annual$IV_joint,tolerance=1e-8)))
      frequency_fit<-m_freq_joint
      gamma<-unname(coef(frequency_fit)[["monetary_iv_joint"]])
      predicted_visits<-cbg_annual$predicted_visits_joint

    } else {

      frequency_fit<-fit_frequency(
        "monetary_iv",
        data=annual
      )

      gamma<-unname(
        coef(frequency_fit)[["monetary_iv"]]
      )

      predicted_visits<-as.numeric(
        predict(frequency_fit,type="response")
      )

    }

    stopifnot(
      is.finite(gamma),
      length(predicted_visits)==nrow(annual),
      all(is.finite(predicted_visits)),
      all(predicted_visits>=0)
    )

    if(gamma<=0) {
      warning(
        "Nonpositive frequency response: ",
        calibration," / ",form
      )
    }

    # One-hectare restoration welfare
    delta_mangrove<-mangrove_change(b,sites$mangrove_ha,sites$park_ha)

    delta_canopy<-unname(
      b[["tree_canopy_pct"]]
    )*100/sites$park_ha

    p0<-exp(
      V[welfare_rows]-IV[welfare_origins]
    )

    scenario_welfare<-function(delta_v) {

      delta_iv<-log1p(
        p0*expm1(delta_v)
      )/cost_coef

      w<-linked_welfare(predicted_visits[welfare_origins],gamma,delta_iv)

      stopifnot(all(is.finite(w)))
      w

    }

    welfare<-tibble(
      site=welfare_sites,
      mangrove_welfare=scenario_welfare(
        delta_mangrove[welfare_sites]
      ),
      annual_welfare=scenario_welfare(
        (delta_mangrove+delta_canopy)[welfare_sites]
      )
    ) |>
      group_by(site) |>
      summarise(
        mangrove_welfare=sum(mangrove_welfare),
        annual_welfare=sum(annual_welfare),
        .groups="drop"
      ) |>
      mutate(
        FEATUREID=sites$FEATUREID[site],
        calibrated_site_visitor_days=if(
          calibration=="Oleta-weighted"
        ) sites$oleta_visits[site] else sites$airport_visits[site],
        mangrove_welfare_per_visit=mangrove_welfare/
          calibrated_site_visitor_days,
        welfare_per_visit=annual_welfare/
          calibrated_site_visitor_days
      ) |>
      dplyr::select(-site)

    stopifnot(nrow(welfare)==sum(sites$feasible))

    # Verify reproduction of baseline welfare
    if(existing) {

      check<-welfare |>
        inner_join(
          site_marginals |>
            dplyr::select(
              FEATUREID,linked_annual_dollars_1ha,mangrove_only_welfare_1ha
            ),
          by="FEATUREID"
        )

      stopifnot(
        nrow(check)==nrow(welfare),
        isTRUE(all.equal(
          check$annual_welfare,
          check$linked_annual_dollars_1ha,
          tolerance=1e-7
        )),
        isTRUE(all.equal(check$mangrove_welfare,check$mangrove_only_welfare_1ha,
                         tolerance=1e-7))
      )

    }

    # Numerical coefficient and welfare summaries
    ct<-fixest::coeftable(fit)

    coefficients<-tibble(
      calibration=calibration,
      specification=form,
      term=rownames(ct),
      estimate=as.numeric(ct[,1]),
      se=as.numeric(ct[,2]),
      p_value=as.numeric(ct[,4])
    )

    mangrove_p<-if(length(terms)==1L) {
      unname(ct[terms,4])
    } else if(existing) {
      rum_results$tables$progression_joint_p[["Full model"]]
    } else {
      joint_mangrove_p(fit)
    }

    summary<-tibble(
      calibration=calibration,
      specification=form,
      annual_visitor_days=sum(annual$calibrated_visitor_days),
      aic=if(calibration=="Baseline") stats::AIC(fit) else NA_real_,
      mangrove_p=mangrove_p,
      median_mangrove_welfare_per_visit=median(
        welfare$mangrove_welfare_per_visit
      ),
      median_welfare_per_visit=median(
        welfare$welfare_per_visit
      ),
      median_annual_welfare=median(
        welfare$annual_welfare
      )
    )

    list(
      site_model=fit,
      frequency_model=frequency_fit,
      coefficients=coefficients,
      summary=summary
    )

  }

  results<-purrr::map2(
    specifications$calibration,
    specifications$form,
    function(calibration,form) {

      message(
        "Robustness check: ",calibration," / ",form
      )

      fit_robustness(calibration,form)

    }
  )

  names(results)<-paste(
    specifications$calibration,
    specifications$form,
    sep=": "
  )

  # Relative model fit and joint significance
  welfare_summary<-purrr::map_dfr(results,"summary")

  stopifnot(
    nrow(welfare_summary)==7L,
    sum(welfare_summary$calibration=="Baseline")==5L,
    all(is.finite(welfare_summary$aic[
      welfare_summary$calibration=="Baseline"
    ]))
  )

  welfare_summary<-welfare_summary |>
    mutate(delta_aic=aic-min(aic,na.rm=TRUE))

  joint_p<-rum_results$tables$progression_joint_p[["Full model"]]

  # Monetary equivalents across functional forms
  reference_park_ha<-median(
    sites$park_ha[sites$mangrove_ha>0]
  )

  max_area<-min(
    as.numeric(quantile(
      sites$mangrove_ha[sites$mangrove_ha>0],
      probs=.90
    )),
    reference_park_ha,
    reference_park_ha*max(
      sites$mangrove_ha/sites$park_ha
    )
  )

  stopifnot(is.finite(max_area),max_area>0)

  curves<-purrr::map_dfr(
    names(mangrove_terms),
    function(form) {

      fit<-results[[
        paste("Baseline",form,sep=": ")
      ]]$site_model

      b<-coef(fit)
      S<-vcov(fit)
      terms<-mangrove_terms[[form]]
      cost_coef<--unname(b[["travel_cost_dollars"]])

      area<-c(
        0,
        seq(max_area/10000,max_area,length.out=200)
      )

      X<-mangrove_basis(
        area,
        reference_park_ha,
        terms
      )

      numerator<-as.numeric(X %*% b[terms])
      estimate<-numerator/cost_coef

      gradient<-matrix(
        0,
        nrow=length(area),
        ncol=length(b),
        dimnames=list(NULL,names(b))
      )

      gradient[,terms]<-X/cost_coef

      gradient[,"travel_cost_dollars"]<-
        numerator/cost_coef^2

      se<-sqrt(pmax(
        0,
        rowSums(
          (gradient %*% S[names(b),names(b)])*
            gradient
        )
      ))

      tibble(
        specification=form,
        mangrove_ha=area,
        monetary_equivalent=estimate,
        ci_low=estimate-1.96*se,
        ci_high=estimate+1.96*se
      )

    }
  ) |>
    mutate(
      specification=factor(
        specification,
        levels=names(mangrove_terms)
      )
    )

  list(
    models=purrr::map(
      results,
      function(x) x[c("site_model","frequency_model")]
    ),
    coefficients=purrr::map_dfr(results,"coefficients"),
    welfare=welfare_summary,
    curves=curves,
    joint_p=joint_p,
    n_parks=sum(sites$feasible),
    reference_park_ha=reference_park_ha
  )

})


# Consolidated output -----------------------------------------------------
cat("\n================ MIAMI MANGROVE RECREATION RUM ================\n")
cat("Year:",analysis_year,"| Origins:",if(is.null(fit_origin_sample)) "all" else fit_origin_sample,
    "| Travel cost: round-trip inputs (not doubled)\n")
print(rum_results$tables$inventory,width=Inf)
print(rum_results$tables$choice_set_coverage,width=Inf)
cat("\nDESTINATION CHOICE: PRESENCE + LOG EXTENT\n")
print(fixest::etable(rum_results$models$site_progression,digits=3))
cat("\nESTIMATION SAMPLE SENSITIVITY: DESTINATION CHOICE\n")
print(fixest::etable(list(
  "All origins"=m_site_joint,
  "Florida origins"=rum_results$models$florida$site_joint,
  "Waterfront parks only"=rum_results$models$waterfront$site_joint
),digits=3))
cat("\nMARINE WATERFRONT AND MANGROVE PRESENCE\n")
print(rum_results$tables$waterfront_inventory,width=Inf)
cat("\nWATERFRONT MODEL COVERAGE\n")
print(rum_results$tables$waterfront_coverage,width=Inf)
cat("\nWATERFRONT MODEL JOINT MANGROVE P-VALUE\n")
print(rum_results$tables$waterfront_joint_p)
cat("\nANNUAL TRIP FREQUENCY: ESTIMATION SAMPLE SENSITIVITY\n")
print(fixest::etable(list(
  "All origins"=m_freq_joint,
  "Florida origins"=rum_results$models$florida$frequency_joint,
  "Waterfront parks only"=rum_results$models$waterfront$frequency_joint
),digits=3))
print(rum_results$tables$frequency_effects,width=Inf)
print(rum_results$tables$population_coverage,width=Inf)
print(rum_results$tables$florida_coverage,width=Inf)
cat("\nONE-HECTARE RESTORATION: FEASIBLE VISITED PARKS\n")
print(rum_results$tables$restoration_summary,width=Inf)
cat("\nOBSERVED MANGROVE COVER VS ZERO: PREDICTED VISITATION\n")
print(rum_results$tables$visitation_predictions$observed,width=Inf)
print(rum_results$tables$site_marginals |>
        filter(calibrated_site_visitor_days>0) |>
        group_by(intervention) |>
        arrange(desc(abs(linked_annual_dollars_1ha)),FEATUREID) |>
        slice_head(n=5) |> ungroup(),n=10,width=Inf)
cat("\nCALIBRATION AND FUNCTIONAL-FORM ROBUSTNESS\n")
print(rum_results$robustness$welfare,n=Inf,width=Inf)
cat("\nResults available in rum_results$models, $tables, $data and $robustness.\n")

if(.Platform$OS.type=="windows") {
  writeClipboard(paste(capture.output({
    print(fixest::etable(rum_results$models$site_progression))
    print(fixest::etable(list(
      "All origins"=m_site_joint,
      "Florida origins"=rum_results$models$florida$site_joint,
      "Waterfront parks only"=rum_results$models$waterfront$site_joint
    )))
    print(fixest::etable(list(
      "All origins"=m_freq_joint,
      "Florida origins"=rum_results$models$florida$frequency_joint,
      "Waterfront parks only"=rum_results$models$waterfront$frequency_joint
    )))
    print(rum_results$tables)
    print(rum_results$robustness$welfare)
  }),collapse="\r\n"))
}

rm(
  cbg_site_model,cbg_site_visits,cbg_annual,site_attributes,
  site_checks,site_controls,site_terms,needed_site,choice_set_coverage,
  site_marginals,m_site_joint,m_site_progression,m_freq_joint,mangrove_joint,
  fit_site_choice,fit_frequency,systematic_utility,make_annual,
  mangrove_basis,mangrove_change,linked_welfare,joint_mangrove_p,
  travel_cost_params,analysis_year,fit_origin_sample,n_threads,cache_dir,
  counts_path,device_sample_path
)
