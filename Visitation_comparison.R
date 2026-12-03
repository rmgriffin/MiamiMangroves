# Setup -------------------------------------------------------------------
#rm(list=ls()) # Clears workspace

# # Install/call libraries
# install.packages("renv") # Run if you have cloned repository and don't already have renv installed
# renv::restore() # Run once after cloning repository
# renv::install("package") # Run to install new packages
# renv::snapshot() # Run after installing new packages
# renv::init() # Only run when the repository is first created, don't run on cloning an existing repository

# Data for this repository is at https://drive.google.com/drive/folders/1syX_y2lMbo-ETNBXAo24m2FWUK1q60Ux?usp=sharing

pkgs<-c("tidyverse")

missing<-pkgs[!vapply(pkgs, requireNamespace, logical(1), quietly=TRUE)]
if (length(missing)>0) {
  stop("Missing packages: ", paste(missing, collapse=", "),
       "\nRun renv::restore()")
}

invisible(lapply(pkgs, library, character.only=TRUE))
rm(pkgs, missing)


# Load data --------------------------------------------------------------
source("Travel_demand_count.R")

# Park and gridded visitation --------------------------------------------
visitation_comparison<-local({
  d<-rum_results$data$site_attributes

  social<-function(x,term) {
    x<-x |>
      sf::st_drop_geometry() |>
      transmute(
        FEATUREID=as.character(id),
        site_name_sm=as.character(Name),
        value=as.numeric(.data[[term]])
      )
    stopifnot(!anyNA(x$FEATUREID),!anyDuplicated(x$FEATUREID))
    x<-d |>
      select(FEATUREID,site_name) |>
      left_join(x,by="FEATUREID")
    normalize_name<-function(z) {
      z<-stringr::str_squish(stringr::str_to_lower(z))
      stringr::str_replace_all(z,"m\\.\\s*myers","m. myers")
    }
    if (anyNA(x$value) || any(!is.finite(x$value) | x$value<0)) {
      stop("Missing or invalid ",term," for one or more eligible parks.")
    }
    if (anyNA(x$site_name_sm) ||
        any(normalize_name(x$site_name)!=normalize_name(x$site_name_sm))) {
      stop("Park names do not match by id for ",term,"; inspect the source identifiers.")
    }
    x |>
      select(FEATUREID,value) |>
      rename(!!term:=value)
  }

  d<-d |>
    left_join(
      dfst_model |>
        sf::st_drop_geometry() |>
        group_by(FEATUREID) |>
        summarise(
          device_visitor_days=n(),
          calibrated_visitor_days=sum(calibrated_visits),
          .groups="drop"
        ),
      by="FEATUREID"
    ) |>
    left_join(social(SMT,"TUD_YR_AVG"),by="FEATUREID") |>
    left_join(social(SMP,"PUD_YR_AVG"),by="FEATUREID") |>
    mutate(
      device_visitor_days=replace_na(device_visitor_days,0L),
      calibrated_visitor_days=replace_na(calibrated_visitor_days,0)
    )

  stopifnot(
    nrow(d)==nrow(rum_results$data$site_attributes),
    !anyDuplicated(d$FEATUREID),
    sum(d$device_visitor_days)==nrow(dfst_model),
    isTRUE(all.equal(sum(d$calibrated_visitor_days),sum(dfst_model$calibrated_visits))),
    all(is.finite(d$calibrated_visitor_days) & d$calibrated_visitor_days>=0),
    sum(d$TUD_YR_AVG)>0,
    sum(d$PUD_YR_AVG)>0
  )

  d<-d |>
    mutate(
      social_media_index=50*(
        TUD_YR_AVG/sum(TUD_YR_AVG)+PUD_YR_AVG/sum(PUD_YR_AVG)
      )
    )

  # Comparative PPML models
  controls<-c(
    "log_beach_ha","tree_canopy_pct","impervious_pct",
    "log_park_area","sports_facilities","marine_waterfront"
  )
  outcomes<-c(
    device="device_visitor_days",
    calibrated="calibrated_visitor_days",
    social="social_media_index"
  )
  fit_park<-function(outcome,term) {
    fit<-fixest::fepois(
      reformulate(c(term,controls),response=outcome),
      data=d,
      vcov="hetero",
      glm.iter=100
    )
    if (stats::nobs(fit)!=nrow(d) ||
        !all(c(term,controls) %in% names(coef(fit))) ||
        !isTRUE(fit$convStatus)) {
      stop("Incomplete or nonconverged fit: ",outcome," / ",term)
    }
    fit
  }
  # Gridded visitation and landscape attributes
  g<-local({
    p<-SMPg |>
      select(poly_id,PUD_YR_AVG) |>
      mutate(poly_id=as.character(poly_id)) |>
      st_make_valid() |>
      st_transform(26917)
    t<-SMTg |>
      select(poly_id,TUD_YR_AVG) |>
      mutate(poly_id=as.character(poly_id)) |>
      st_make_valid() |>
      st_transform(26917)
    stopifnot(
      !anyNA(p$poly_id),!anyNA(t$poly_id),
      !anyDuplicated(p$poly_id),!anyDuplicated(t$poly_id),
      setequal(p$poly_id,t$poly_id),
      all(!st_is_empty(p)),all(!st_is_empty(t))
    )
    t<-t[match(p$poly_id,t$poly_id),]
    if (!all(vapply(seq_len(nrow(p)),function(i) {
      lengths(st_equals(st_geometry(p)[i],st_geometry(t)[i]))==1L
    },logical(1)))) {
      stop("Flickr and Twitter grid geometries do not match by poly_id.")
    }
    p$TUD_YR_AVG<-t$TUD_YR_AVG
    stopifnot(
      all(is.finite(p$PUD_YR_AVG) & p$PUD_YR_AVG>=0),
      all(is.finite(p$TUD_YR_AVG) & p$TUD_YR_AVG>=0)
    )
    p$cell_area_ha<-as.numeric(st_area(p))/10000
    stopifnot(all(is.finite(p$cell_area_ha) & p$cell_area_ha>0))
    if (max(p$cell_area_ha)/min(p$cell_area_ha)>1.001) {
      stop("Grid cells have unequal areas; constant polygon area cannot be assumed.")
    }
    bb<-st_as_sfc(st_bbox(p))
    # Intersect dissolved polygons to avoid double-counting overlapping areas.
    footprint<-function(x) {
      x<-st_transform(st_make_valid(x),26917)
      x<-st_geometry(x)[lengths(st_intersects(x,bb))>0]
      if (!length(x)) return(st_sfc(st_polygon(),crs=26917))
      st_union(st_intersection(x,bb))
    }
    area_ha<-function(x,polygons=p) {
      if (all(st_is_empty(x))) return(rep(0,nrow(polygons)))
      a<-st_intersection(
        st_sf(.row=seq_len(nrow(polygons)),geometry=st_geometry(polygons)),x
      )
      z<-tibble(.row=seq_len(nrow(polygons))) |>
        left_join(
          tibble(.row=a$.row,ha=as.numeric(st_area(a))/10000) |>
            summarise(ha=sum(ha),.by=.row),by=".row"
        )
      replace_na(z$ha,0)
    }
    p$mangrove_ha<-area_ha(footprint(st_read(
      "Data/GIS_data/Mangroves/Urbn_Mang_spatjoin_0923_EPSG26917.gpkg",quiet=TRUE
    )))
    p$beach_area_ha<-area_ha(footprint(st_read(
      "Data/GIS_data/CLC_1670_beaches.gpkg",quiet=TRUE
    ) |> st_zm(drop=TRUE,what="ZM")))
    # Park availability and sports facilities
    parks<-st_transform(st_make_valid(df),26917)
    model_parks<-parks[as.character(parks$id) %in% d$FEATUREID,]
    p$park_ha<-area_ha(footprint(parks))
    p$model_park_area_ha<-area_ha(footprint(model_parks))
    positive_overlap<-function(x) {
      if (!nrow(x)) return(integer(nrow(p)))
      lengths(st_relate(p,x,pattern="2********"))
    }
    p$n_parks<-positive_overlap(parks)
    p$n_model_parks<-positive_overlap(model_parks)
    p$sports_facilities<-as.integer(positive_overlap(
      parks[!is.na(parks$sports_facilities) & parks$sports_facilities==1L,]
    )>0)
    # Marine waterfront
    coast<-st_read("Data/GIS_data/CUSP shoreline/N25W085.shp",quiet=TRUE) |>
      st_transform(26917)
    coast<-coast[lengths(st_intersects(coast,st_buffer(bb,5)))>0,]
    p$marine_waterfront<-as.integer(
      lengths(st_is_within_distance(p,coast,dist=5))>0
    )
    # Land-cover percentages
    cover<-function(path,valid_codes) {
      r<-terra::rast(path)
      exactextractr::exact_extract(
        r,st_transform(p,terra::crs(r)),
        function(values,coverage_fraction) {
          valid<-values %in% valid_codes
          if (!any(valid)) return(NA_real_)
          100*sum(coverage_fraction[valid & values==1],na.rm=TRUE)/
            sum(coverage_fraction[valid],na.rm=TRUE)
        },progress=TRUE,max_cells_in_memory=3e+09
      )
    }
    p$tree_canopy_pct<-cover(
      "Data/GIS_data/fl_2022_ccap_v2_hires_canopy_crop.tif",c(0,1,2)
    )
    p$impervious_pct<-cover(
      "Data/GIS_data/fl_2022_ccap_v2_hires_impervious_crop.tif",c(0,1)
    )
    p<-p |>
      mutate(
        mangrove_presence=as.integer(mangrove_ha>0),
        log_mangrove_ha=log1p(mangrove_ha),
        log_beach_ha=log1p(beach_area_ha),
        grid_eligible=is.finite(tree_canopy_pct) & is.finite(impervious_pct)
      )
    if (any(!p$grid_eligible)) {
      stop("Missing land-cover values for grid cells: ",
           paste(p$poly_id[!p$grid_eligible],collapse=", "))
    }
    stopifnot(sum(p$PUD_YR_AVG)>0,sum(p$TUD_YR_AVG)>0)
    p$social_media_index<-50*(
      p$PUD_YR_AVG/sum(p$PUD_YR_AVG)+
      p$TUD_YR_AVG/sum(p$TUD_YR_AVG)
    )
    p
  })
  grid_controls<-setdiff(controls,"log_park_area")
  fit_grid<-function(term) {
    z<-g |> filter(grid_eligible) |> st_drop_geometry()
    if (nrow(z)<=length(grid_controls)+2L) {
      stop("Too few eligible grid cells to estimate the proposed grid model.")
    }
    if (nrow(z)<30L) warning("Fewer than 30 grid cells; inference may be unreliable.")
    fit<-fixest::fepois(
      reformulate(c(term,grid_controls),response="social_media_index"),
      data=z,vcov="hetero",glm.iter=100
    )
    if (stats::nobs(fit)!=nrow(z) || !term %in% names(coef(fit)) ||
        !isTRUE(fit$convStatus)) {
      stop("Incomplete, unidentified or nonconverged grid fit: ",term)
    }
    omitted<-setdiff(grid_controls,names(coef(fit)))
    if (length(omitted)) warning("Grid controls dropped: ",paste(omitted,collapse=", "))
    fit
  }
  models<-list(
    Presence=c(
      list(rum=rum_results$models$site_presence),
      purrr::map(outcomes,fit_park,term="mangrove_presence"),
      list(grid=fit_grid("mangrove_presence"))
    ),
    Extent=c(
      list(rum=rum_results$models$site_extent),
      purrr::map(outcomes,fit_park,term="log_mangrove_ha"),
      list(grid=fit_grid("log_mangrove_ha"))
    )
  )

  # Mangrove response ratios
  effects<-purrr::imap_dfr(models,\(fits,specification) {
    term<-if (specification=="Presence") "mangrove_presence" else "log_mangrove_ha"
    increment<-if (specification=="Presence") 1 else log(2)
    purrr::imap_dfr(fits,\(fit,model) {
      ct<-fixest::coeftable(fit)
      b<-unname(ct[term,1])
      se<-unname(ct[term,2])
      tibble(
        specification=specification,
        model=model,
        estimate=b,
        se=se,
        p_value=unname(ct[term,4]),
        percent_change=100*expm1(increment*b),
        ci_low=100*expm1(increment*(b-1.96*se)),
        ci_high=100*expm1(increment*(b+1.96*se))
      )
    })
  })

  list(data=d,grid_data=g,models=models,effects=effects)
})

# Grid sample summary ----------------------------------------------------
local({
  visitation_comparison$grid_data |>
    st_drop_geometry() |>
    summarise(
      grid_cells=n(),
      eligible_cells=sum(grid_eligible),
      eligible_with_parks=sum(grid_eligible & n_parks>0),
      eligible_with_model_parks=sum(grid_eligible & n_model_parks>0),
      eligible_with_sports=sum(grid_eligible & sports_facilities==1L),
      eligible_with_waterfront=sum(grid_eligible & marine_waterfront==1L),
      eligible_with_mangroves=sum(grid_eligible & mangrove_presence==1L),
      eligible_zero_social_media=sum(grid_eligible & social_media_index==0,na.rm=TRUE)
    ) |>
    print()
})



