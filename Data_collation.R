# Setup -------------------------------------------------------------------
rm(list=ls()) # Clears workspace

# # Install/call libraries
# install.packages("renv") # Run if you have cloned repository and don't already have renv installed
# renv::restore() # Run once after cloning repository
# renv::install("package") # Run to install new packages
# renv::snapshot() # Run after installing new packages
# renv::init() # Only run when the repository is first created, don't run on cloning an existing repository

# Data for this repository is at https://drive.google.com/drive/folders/1syX_y2lMbo-ETNBXAo24m2FWUK1q60Ux?usp=sharing

pkgs<-c("tidyverse","googledrive","arrow","furrr","sf","tigris","osrm","tidycensus","terra","exactextractr","osmdata")

missing<-pkgs[!vapply(pkgs, requireNamespace, logical(1), quietly=TRUE)]
if (length(missing)>0) {
  stop("Missing packages: ", paste(missing, collapse=", "),
       "\nRun renv::restore()")
}

invisible(lapply(pkgs, library, character.only=TRUE))
rm(pkgs, missing)


# Script options ---------------------------------------------------------
options(tigris_use_cache=TRUE)
options(osrm.server="http://127.0.0.1:5000/") # Run in powershell to start OSRM server: docker run --rm -t -i -p 5000:5000 -v osrm_us_data:/data osrm/osrm-backend osrm-routed --max-table-size 10000 /data/us-latest.osrm
options(osrm.profile="driving")
api_key_census<-read.csv(file = "APIkeyCensus.csv", header = FALSE)
api_key_census<-api_key_census$V1
tidycensus::census_api_key(api_key_census, install=FALSE)

# Download data ----------------------------------------------------------
# dir.create(file.path('Data'), recursive = TRUE)
# folder_url<-"https://drive.google.com/open?id=1syX_y2lMbo-ETNBXAo24m2FWUK1q60Ux"
# folder<-drive_get(as_id(folder_url))
# files<-drive_ls(folder)
# dl<-function(files){
#   walk(files, ~ drive_download(as_id(.x), overwrite = TRUE))
# }
# setwd("./Data")
# system.time(map(files$id,dl))
# system.time(unzip("GIS_data.zip", exdir = "."))
# file.remove("GIS_data.zip")
# system.time(unzip("tdata-combined.zip", exdir = "."))
# file.remove("tdata-combined.zip")
# system.time(unzip("Spectus.zip", exdir = "."))
# file.remove("Spectus.zip")
# system.time(unzip("Intercept.zip", exdir = "."))
# file.remove("Intercept.zip")
# setwd("..")
# rm(files, folder, folder_url, dl)

source("Modeling parameter settings.R") # Loading modeling parameter settings

# Loading data into workspace --------------------------------------------
pad_cbg<-function(x) { # Helper function to deal with NULLs and CBG identifiers where the leading zero was dropped
  x<-as.character(x)
  x<-trimws(x)
  x[x %in% c("", "NULL", "NA", "NaN")]<-NA_character_
  
  ifelse(
    !is.na(x) & grepl("^[0-9]+$", x) & nchar(x) < 12,
    paste0(strrep("0", 12 - nchar(x)), x),
    x
  )
}

dfs<-list.files(
  "Data/tdata-combined/",
  pattern="\\.parquet$",
  full.names=TRUE
) |>
  keep(~!str_detect(basename(.x), "single_row|batch|allterminals")) |> 
  map_dfr(function(f) {
    d.f<-read_parquet(f)
    
    d.f |> 
      mutate(
        FEATUREID=as.numeric(FEATUREID),
        CENSUS_BLOCK_GROUP_ID=pad_cbg(CENSUS_BLOCK_GROUP_ID),
        LATEST_OBSERVATION_OF_DAY=as.POSIXct(
          LATEST_OBSERVATION_OF_DAY,
          format="%Y-%m-%d %H:%M:%S",
          tz="UTC"
        ),
        EARLIEST_OBSERVATION_OF_DAY=as.POSIXct(
          EARLIEST_OBSERVATION_OF_DAY,
          format="%Y-%m-%d %H:%M:%S",
          tz="UTC"
        )
      )
  })

# dfs |> # CBG ID diagnostics
#   st_drop_geometry() |>
#   summarise(
#     n=n(),
#     n_missing=sum(is.na(CENSUS_BLOCK_GROUP_ID)),
#     min_nchar=min(nchar(CENSUS_BLOCK_GROUP_ID), na.rm=TRUE),
#     max_nchar=max(nchar(CENSUS_BLOCK_GROUP_ID), na.rm=TRUE),
#     n_12=sum(nchar(CENSUS_BLOCK_GROUP_ID) == 12, na.rm=TRUE),
#     n_not_12=sum(nchar(CENSUS_BLOCK_GROUP_ID) != 12, na.rm=TRUE)
#   )

dfs26<-read_parquet("Data/tdata-combined/202604_202606data_1_68_120_130_357_358.parquet")

dfs<-rbind(dfs,dfs26) %>%
  filter(!FEATUREID %in% c(357,358))

df<-st_transform(st_read("Data/GIS_data/County_State_National_Municipal_v3.gpkg"), crs=4326)
df$id<-seq_len(nrow(df))

df<-df %>%
  filter(!id %in% c(357,358)) |>
  mutate(Name = case_match(
    Name,
    "Kenneth M.Myers Bayside Park" ~ "Kenneth M. Myers Bayside Park",
    .default = Name
  )) 

dfst<-left_join(dfs,df,join_by(FEATUREID == id))

# Airport visits and 24 hour window after movement
dds_path<-"Data/intermediate/airport_24h_post_terminal_observations.parquet"

dir.create(dirname(dds_path), recursive=TRUE, showWarnings=FALSE)

if(file.exists(dds_path)) {
  
  dds<-read_parquet(dds_path)
  
} else {
  mtdf<-read_parquet("Data/tdata-combined/Airportvisittrends2024_allterminals.parquet")
  mtdf<-mtdf %>%
    mutate(
      datetime_et=as.POSIXct(
        TIMESTAMP_EPOCH_MS/1000,
        origin="1970-01-01",
        tz="UTC"
      ) %>%
        lubridate::with_tz("America/New_York"),
      airport_service_date=as.Date(datetime_et - lubridate::hours(3)) # Using 3am as the split between airport "days" to avoid single airport trips being split into 2 trips
    )

  mtdf<-mtdf %>%
    arrange(REGISTRATION_ID, airport_service_date, desc(TIMESTAMP_EPOCH_MS)) %>%
    distinct(REGISTRATION_ID, airport_service_date, .keep_all=TRUE)

  haversine_m <- function(lat1, lon1, lat2, lon2) {
    r <- 6371000
    to_rad <- pi/180
    dlat <- (lat2 - lat1) * to_rad
    dlon <- (lon2 - lon1) * to_rad
    a <- sin(dlat/2)^2 + cos(lat1*to_rad) * cos(lat2*to_rad) * sin(dlon/2)^2
    2 * r * asin(pmin(1, sqrt(a)))
  }

  filter_parquet_folder <- function( # Reading in only observations within 24 hours into the future for last point seen in the terminal for a registration id on a given day 
      parquet_dir,
      ref_df,
      workers = 4
  ) {
    # 24h windows per anchor (no trimming → overlaps allowed)
    ref_windows <- ref_df %>%
      transmute(
        REGISTRATION_ID,
        start_ms   = as.numeric(TIMESTAMP_EPOCH_MS),
        end_ms     = start_ms + 24 * 3600 * 1000,
        anchor_lat = LATITUDE,
        anchor_lon = LONGITUDE
      ) %>%
      distinct()
    
    files <- list.files(parquet_dir, pattern = "^batch_.*\\.parquet$", full.names = TRUE)
    if (!length(files)) stop("No matching parquet files found")
    
    plan(multisession, workers = workers)
    
    pieces <- future_map(
      files,
      function(f) {
        ref_tab <- arrow_table(ref_windows) # Arrow objects must be constructed inside the worker
        
        tab <- tryCatch(read_parquet(f, as_data_frame = FALSE), error = function(e) NULL)
        if (is.null(tab) || tab$num_rows == 0L) return(NULL)
        
        needed <- c("REGISTRATION_ID", "TIMESTAMP_EPOCH_MS", "LATITUDE", "LONGITUDE")
        if (!all(needed %in% names(tab))) return(NULL)
        
        out<-tab %>%
          mutate(TIMESTAMP_EPOCH_MS=cast(TIMESTAMP_EPOCH_MS, float64())) %>%
          inner_join(ref_tab, by="REGISTRATION_ID") %>%
          filter(
            TIMESTAMP_EPOCH_MS > start_ms,
            TIMESTAMP_EPOCH_MS <= end_ms
          ) %>%
          mutate(
            matched_anchor_ms=start_ms
          ) %>%
          select(-start_ms, -end_ms) %>%
          collect()
        
        if (!nrow(out)) return(NULL)

        out %>%
          mutate(
            matched_anchor_time=as.POSIXct(
              matched_anchor_ms/1000,
              origin="1970-01-01",
              tz="UTC"
            ) %>%
              lubridate::with_tz("America/New_York"),
            matched_anchor_date=as.Date(matched_anchor_time),
            dist_km=haversine_m(anchor_lat, anchor_lon, LATITUDE, LONGITUDE)/1000
          )
      },
      .progress = TRUE,
      .options = furrr_options(seed = TRUE, packages = c("tidyverse","googledrive","arrow","lubridate"))
    )
    
    plan(sequential)
    pieces |> compact() |> bind_rows()
  }

  dds_time<-system.time({
      dds<-filter_parquet_folder(
        parquet_dir="Data/tdata-combined/",
        ref_df=mtdf,
        workers=10
      )
    })
    
    print(dds_time)

    write_parquet(dds, dds_path)
}


# Data cleaning ----------------------------------------------------------
dfst<-dfst |> mutate(timespan_min=(as.numeric(LATEST_OBSERVATION_OF_DAY) - as.numeric(EARLIEST_OBSERVATION_OF_DAY)) / 60) |> # Minutes between earliest and latest time in location
  filter(timespan_min > 5) |> # Dropping observations with gap in latest/earliest less than 5 minutes
  mutate(CENSUS_BLOCK_GROUP_ID=as.character(CENSUS_BLOCK_GROUP_ID)) |>
  filter( # Filtering out null and water / pseudo / invalid CBG identifiers 
    !is.na(CENSUS_BLOCK_GROUP_ID),
    CENSUS_BLOCK_GROUP_ID != "NULL",
    nchar(CENSUS_BLOCK_GROUP_ID) == 12,
    substr(CENSUS_BLOCK_GROUP_ID, 12, 12) != "0",
    substr(CENSUS_BLOCK_GROUP_ID, 6, 11) != "990000"
  )


# Travel distance and time -----------------------------------------------
travel_distance_path<-"Data/intermediate/travel_distance_results.csv"
dir.create(dirname(travel_distance_path), recursive=TRUE, showWarnings=FALSE)

if(file.exists(travel_distance_path)) { # Checking to see if travel distance and time results exist, if so loads data, if not runs model
  
  distance_results<-read_csv(
    travel_distance_path,
    col_types=cols(
      .default=col_guess(),
      FEATUREID=col_character(),
      CENSUS_BLOCK_GROUP_ID=col_character()
    )
  )
  
} else {

  pairs<-tidyr::crossing(
  FEATUREID=as.character(df$id),
  CENSUS_BLOCK_GROUP_ID=dfst |>
      st_drop_geometry() |>
      mutate(CENSUS_BLOCK_GROUP_ID=as.character(CENSUS_BLOCK_GROUP_ID)) |>
      filter(
        !is.na(CENSUS_BLOCK_GROUP_ID),
        CENSUS_BLOCK_GROUP_ID != "NULL",
        nchar(CENSUS_BLOCK_GROUP_ID) == 12,
        substr(CENSUS_BLOCK_GROUP_ID, 12, 12) != "0",
        substr(CENSUS_BLOCK_GROUP_ID, 6, 11) != "990000"
      ) |>
      distinct(CENSUS_BLOCK_GROUP_ID) |>
      pull(CENSUS_BLOCK_GROUP_ID)
  )

  # unique_feature_cbg <- dfs %>%
  #   select(FEATUREID, CENSUS_BLOCK_GROUP_ID, geometry) %>%
  #   distinct(FEATUREID, CENSUS_BLOCK_GROUP_ID, .keep_all=TRUE)

  dfst<-st_as_sf(dfst, sf_column_name="geom")

  feature_pts<-df %>%
  mutate(FEATUREID=as.character(id)) %>%
  dplyr::select(FEATUREID) %>%
  st_make_valid() %>%
  st_transform(26917) %>%
  st_point_on_surface() %>%
  st_transform(4326) %>%
  mutate(
    feature_lon=st_coordinates(.)[,1],
    feature_lat=st_coordinates(.)[,2]
  ) %>%
  st_drop_geometry()

  state_fips<-pairs %>%
    mutate(state_fips=substr(CENSUS_BLOCK_GROUP_ID, 1, 2)) %>%
    distinct(state_fips) %>%
    pull(state_fips)

  cbg_poly<-map_dfr(state_fips, function(s) { # Download census block group polygons
    block_groups(
      state=s,
      year=2024,
      cb=TRUE,
      class="sf"
    )
  }) %>%
    st_transform(4326) %>%
    mutate(GEOID=as.character(GEOID)) %>%
    filter(GEOID %in% pairs$CENSUS_BLOCK_GROUP_ID)

  missing_cbgs_initial<-pairs %>% # Check for CBGs missing from 2024 tigris pull
    distinct(CENSUS_BLOCK_GROUP_ID) %>%
    anti_join(
      cbg_poly %>%
        st_drop_geometry() %>%
        transmute(CENSUS_BLOCK_GROUP_ID=GEOID),
      by="CENSUS_BLOCK_GROUP_ID"
    )

  # missing_cbg_diag<-missing_cbgs_initial %>% # Missing CBG diagnostics
  #   mutate(
  #     state_fips=substr(CENSUS_BLOCK_GROUP_ID, 1, 2),
  #     county_fips=substr(CENSUS_BLOCK_GROUP_ID, 1, 5),
  #     tract=substr(CENSUS_BLOCK_GROUP_ID, 6, 11),
  #     block_group=substr(CENSUS_BLOCK_GROUP_ID, 12, 12),
  #     is_990000_tract=tract == "990000",
  #     is_bg_zero=block_group == "0"
  #   )

  # missing_cbg_diag %>%
  #   count(state_fips, is_990000_tract, is_bg_zero, sort=TRUE)

  # missing_cbg_diag %>%
  #   count(state_fips, county_fips, sort=TRUE) %>%
  #   print(n=100)

  missing_ct<-missing_cbgs_initial %>% # Connecticut recovery for old county-based CBG IDs
    filter(substr(CENSUS_BLOCK_GROUP_ID, 1, 2) == "09") %>%
    mutate(ct_tract_bg=substr(CENSUS_BLOCK_GROUP_ID, 6, 12))

  if(nrow(missing_ct) > 0) {
    
    ct_cbg_2024<-block_groups(
      state="09",
      year=2024,
      cb=TRUE,
      class="sf"
    ) %>%
      st_transform(4326) %>%
      mutate(
        GEOID=as.character(GEOID),
        ct_tract_bg=substr(GEOID, 6, 12)
      )
    
    ct_lookup<-missing_ct %>%
      select(CENSUS_BLOCK_GROUP_ID, ct_tract_bg) %>%
      left_join(
        ct_cbg_2024 %>%
          st_drop_geometry() %>%
          select(GEOID_2024=GEOID, ct_tract_bg),
        by="ct_tract_bg"
      )
    
    ct_match_diag<-ct_lookup %>%
      count(CENSUS_BLOCK_GROUP_ID, name="n_matches") %>%
      count(n_matches, sort=TRUE)
    
    print(ct_match_diag)
    
    ct_cbg_recovered<-ct_cbg_2024 %>%
      inner_join(
        ct_lookup %>%
          select(GEOID_2024, CENSUS_BLOCK_GROUP_ID),
        by=c("GEOID"="GEOID_2024")
      ) %>%
      mutate(GEOID=CENSUS_BLOCK_GROUP_ID) %>%
      select(-CENSUS_BLOCK_GROUP_ID, -ct_tract_bg)
    
    cbg_poly_combined<-bind_rows(
      cbg_poly,
      ct_cbg_recovered
    ) %>%
      distinct(GEOID, .keep_all=TRUE)
    
  } else {
    
    cbg_poly_combined<-cbg_poly
    
  }

  # missing_cbgs_after_ct<-pairs %>% # Re-check CBG polygon coverage
  #   distinct(CENSUS_BLOCK_GROUP_ID) %>%
  #   anti_join(
  #     cbg_poly_combined %>%
  #       st_drop_geometry() %>%
  #       transmute(CENSUS_BLOCK_GROUP_ID=GEOID),
  #     by="CENSUS_BLOCK_GROUP_ID"
  #   )

  # nrow(missing_cbgs_initial)
  # nrow(missing_cbgs_after_ct)

  # missing_cbgs_after_ct %>%
  #   mutate(
  #     state_fips=substr(CENSUS_BLOCK_GROUP_ID, 1, 2),
  #     county_fips=substr(CENSUS_BLOCK_GROUP_ID, 1, 5),
  #     tract=substr(CENSUS_BLOCK_GROUP_ID, 6, 11),
  #     block_group=substr(CENSUS_BLOCK_GROUP_ID, 12, 12),
  #     is_990000_tract=tract == "990000",
  #     is_bg_zero=block_group == "0"
  #   ) %>%
  #   count(state_fips, is_990000_tract, is_bg_zero, sort=TRUE) %>%
  #   print(n=100)

  cbg_pts<-cbg_poly_combined %>% # CBG polygon surface points
    select(CENSUS_BLOCK_GROUP_ID=GEOID, geometry) %>%
    st_make_valid() %>%
    st_point_on_surface() %>%
    mutate(
      cbg_lon=st_coordinates(.)[,1],
      cbg_lat=st_coordinates(.)[,2]
    ) %>%
    st_drop_geometry()

  rm(cbg_poly, missing_cbgs_initial, missing_ct)

  if(exists("ct_cbg_2024")) rm(ct_cbg_2024)
  if(exists("ct_lookup")) rm(ct_lookup)
  if(exists("ct_cbg_recovered")) rm(ct_cbg_recovered)

  if(Sys.getenv("CENSUS_API_KEY") == "") {
  stop("Missing Census API key. Set Sys.setenv(CENSUS_API_KEY=...) before ACS calls.")
  }

  cbg_income_path <- "Data/intermediate/cbg_income_acs5_2024.csv"
  dir.create(dirname(cbg_income_path), recursive=TRUE, showWarnings=FALSE)

  if(file.exists(cbg_income_path)) {

    cbg_income <- readr::read_csv(
      cbg_income_path,
      col_types=readr::cols(
        CENSUS_BLOCK_GROUP_ID=readr::col_character(),
        med_hh_income=readr::col_double(),
        med_hh_income_moe=readr::col_double(),
        income_source=readr::col_character()
      ),
      show_col_types=FALSE
    )

  } else {

    cbg_income <- local({

      cbg_income_ids <- cbg_pts %>%
        transmute(
          CENSUS_BLOCK_GROUP_ID=as.character(CENSUS_BLOCK_GROUP_ID),
          state_fips=substr(CENSUS_BLOCK_GROUP_ID, 1, 2),
          county_fips=substr(CENSUS_BLOCK_GROUP_ID, 3, 5),
          tract_bg=substr(CENSUS_BLOCK_GROUP_ID, 6, 12)
        ) %>%
        distinct()

      get_cbg_income_county <- function(state_fips, county_fips) {
        tryCatch(
          tidycensus::get_acs(
            geography="block group",
            variables=c(med_hh_income="B19013_001"),
            state=state_fips,
            county=county_fips,
            year=2024,
            survey="acs5",
            geometry=FALSE,
            output="wide"
          ),
          error=function(e) {
            if(state_fips != "09") {
              stop(
                "ACS block-group income request failed for state ",
                state_fips, ", county ", county_fips, ": ",
                conditionMessage(e),
                call.=FALSE
              )
            }
            message("Connecticut ACS county request failed: ",
                    conditionMessage(e))
            tibble(
              GEOID=character(),
              NAME=character(),
              med_hh_incomeE=double(),
              med_hh_incomeM=double()
            )
          }
        )
      }

      # Retrieve block-group income estimates
      cbg_income_raw <- cbg_income_ids %>%
        distinct(state_fips, county_fips) %>%
        purrr::pmap_dfr(~get_cbg_income_county(..1, ..2))

      income <- cbg_income_raw %>%
        transmute(
          CENSUS_BLOCK_GROUP_ID=as.character(GEOID),
          source_geoid=as.character(GEOID),
          med_hh_income=as.numeric(med_hh_incomeE),
          med_hh_income_moe=as.numeric(med_hh_incomeM)
        ) %>%
        distinct(CENSUS_BLOCK_GROUP_ID, .keep_all=TRUE)

      # Recover Connecticut origins with older county identifiers
      missing_ct_income <- cbg_income_ids %>%
        anti_join(income, by="CENSUS_BLOCK_GROUP_ID") %>%
        filter(state_fips == "09")

      if(nrow(missing_ct_income) > 0) {

        ct_income_lookup <- tigris::counties(
          state="09", year=2024, cb=TRUE, class="sf"
        ) %>%
          sf::st_drop_geometry() %>%
          transmute(county_fips=substr(GEOID, 3, 5)) %>%
          distinct() %>%
          pull(county_fips) %>%
          purrr::map_dfr(~get_cbg_income_county("09", .x)) %>%
          transmute(
            source_geoid=as.character(GEOID),
            tract_bg=substr(source_geoid, 6, 12),
            med_hh_income=as.numeric(med_hh_incomeE),
            med_hh_income_moe=as.numeric(med_hh_incomeM)
          ) %>%
          add_count(tract_bg, name="n_matches") %>%
          filter(n_matches == 1) %>%
          dplyr::select(-n_matches)

        income <- bind_rows(
          income,
          missing_ct_income %>%
            inner_join(ct_income_lookup, by="tract_bg") %>%
            dplyr::select(
              CENSUS_BLOCK_GROUP_ID,
              source_geoid,
              med_hh_income,
              med_hh_income_moe
            )
        ) %>%
          distinct(CENSUS_BLOCK_GROUP_ID, .keep_all=TRUE)
      }

      income <- cbg_income_ids %>%
        dplyr::select(CENSUS_BLOCK_GROUP_ID, state_fips) %>%
        left_join(income, by="CENSUS_BLOCK_GROUP_ID") %>%
        mutate(
          source_geoid=if_else(
            is.na(source_geoid) & state_fips != "09",
            CENSUS_BLOCK_GROUP_ID,
            source_geoid
          ),
          med_hh_income=if_else(
            is.finite(med_hh_income) & med_hh_income > 0,
            med_hh_income,
            NA_real_
          ),
          income_source=if_else(
            !is.na(med_hh_income),
            "block_group",
            NA_character_
          )
        ) %>%
        dplyr::select(-state_fips)

      # Identify states requiring geographic income fallback
      missing_states <- income %>%
        filter(is.na(med_hh_income), !is.na(source_geoid)) %>%
        transmute(state_fips=substr(source_geoid, 1, 2)) %>%
        distinct() %>%
        pull(state_fips)

      if(length(missing_states) > 0) {

        # Retrieve tract-level median household income
        tract_income <- purrr::map_dfr(missing_states, function(s) {
          tidycensus::get_acs(
            geography="tract",
            variables=c(med_hh_income="B19013_001"),
            state=s,
            year=2024,
            survey="acs5",
            geometry=FALSE,
            output="wide"
          ) %>%
            transmute(
              tract_geoid=as.character(GEOID),
              tract_income=if_else(
                is.finite(med_hh_incomeE) & med_hh_incomeE > 0,
                as.numeric(med_hh_incomeE),
                NA_real_
              ),
              tract_moe=as.numeric(med_hh_incomeM)
            )
        })

        # Retrieve county-level median household income
        county_income <- purrr::map_dfr(missing_states, function(s) {
          tidycensus::get_acs(
            geography="county",
            variables=c(med_hh_income="B19013_001"),
            state=s,
            year=2024,
            survey="acs5",
            geometry=FALSE,
            output="wide"
          ) %>%
            transmute(
              county_geoid=as.character(GEOID),
              county_income=if_else(
                is.finite(med_hh_incomeE) & med_hh_incomeE > 0,
                as.numeric(med_hh_incomeE),
                NA_real_
              ),
              county_moe=as.numeric(med_hh_incomeM)
            )
        })

        # Fill missing income using tract and county estimates
        income <- income %>%
          mutate(
            tract_geoid=substr(source_geoid, 1, 11),
            county_geoid=substr(source_geoid, 1, 5)
          ) %>%
          left_join(tract_income, by="tract_geoid") %>%
          left_join(county_income, by="county_geoid") %>%
          mutate(
            income_source=case_when(
              !is.na(med_hh_income) ~ "block_group",
              !is.na(tract_income) ~ "tract",
              !is.na(county_income) ~ "county",
              TRUE ~ "unavailable"
            ),
            med_hh_income_moe=case_when(
              !is.na(med_hh_income) ~ med_hh_income_moe,
              !is.na(tract_income) ~ tract_moe,
              !is.na(county_income) ~ county_moe,
              TRUE ~ NA_real_
            ),
            med_hh_income=coalesce(
              med_hh_income,
              tract_income,
              county_income
            )
          ) %>%
          dplyr::select(
            CENSUS_BLOCK_GROUP_ID,
            med_hh_income,
            med_hh_income_moe,
            income_source
          )

      } else {

        income <- income %>%
          dplyr::select(
            CENSUS_BLOCK_GROUP_ID,
            med_hh_income,
            med_hh_income_moe,
            income_source
          ) %>%
          mutate(
            income_source=replace_na(income_source, "unavailable")
          )
      }

      if(anyDuplicated(income$CENSUS_BLOCK_GROUP_ID)) {
        stop("Duplicate CBG identifiers in the household income table.")
      }

      readr::write_csv(income, cbg_income_path)
      income
    })
  }

  # Summarize income geographic sources
  cbg_income %>%
    count(income_source, name="n_cbgs") %>%
    print()

  # Attach income estimates to origin coordinates
  cbg_pts <- cbg_pts %>%
    left_join(
      cbg_income %>%
        dplyr::select(
          CENSUS_BLOCK_GROUP_ID,
          med_hh_income,
          med_hh_income_moe
        ),
      by="CENSUS_BLOCK_GROUP_ID"
    )

  income_fallback_summary <- cbg_income |> 
  count(income_source, name = "n_cbgs") |> 
  mutate(
    pct_cbgs = 100 * n_cbgs / sum(n_cbgs)
  ) |> 
  arrange(match(
    income_source,
    c("block_group", "tract", "county", "unavailable")
  ))

  pair_pts<-pairs %>% # Pair table with origin and destination coordinates
    left_join(feature_pts, by="FEATUREID") %>%
    left_join(cbg_pts, by="CENSUS_BLOCK_GROUP_ID") %>%
    filter(
      !is.na(feature_lon),
      !is.na(feature_lat),
      !is.na(cbg_lon),
      !is.na(cbg_lat)
    )

  # missing_features<-pair_pts %>% # Missing coordinate checks
  #   filter(is.na(feature_lon) | is.na(feature_lat)) %>%
  #   distinct(FEATUREID)

  # missing_cbgs<-pair_pts %>%
  #   filter(is.na(cbg_lon) | is.na(cbg_lat)) %>%
  #   distinct(CENSUS_BLOCK_GROUP_ID)
  
  print(
    pair_pts %>%
      summarise(
        n_pairs=n(),
        n_features=n_distinct(FEATUREID),
        n_cbgs=n_distinct(CENSUS_BLOCK_GROUP_ID)
      )
  )

  # cbgs_per_feature<-pair_pts %>% # Pair density diagnostics
  #   count(FEATUREID, name="n_cbgs") %>%
  #   arrange(desc(n_cbgs))

  # summary(cbgs_per_feature$n_cbgs)
  # max(cbgs_per_feature$n_cbgs)

  get_distance_batch<-function(cbg_batch, feature_pts) { # OSRM table function: many CBGs x many FEATUREIDs
    
    src<-cbg_batch %>%
      transmute(
        id=as.character(CENSUS_BLOCK_GROUP_ID),
        lon=cbg_lon,
        lat=cbg_lat
      ) %>%
      as.data.frame() %>%
      st_as_sf(coords=c("lon", "lat"), crs=4326)
    
    dst<-feature_pts %>%
      transmute(
        id=as.character(FEATUREID),
        lon=feature_lon,
        lat=feature_lat
      ) %>%
      as.data.frame() %>%
      st_as_sf(coords=c("lon", "lat"), crs=4326)
    
    tryCatch(
      {
        outbound_tab<-osrmTable(
          src=src,
          dst=dst,
          measure=c("duration", "distance")
        )
        
        return_tab<-osrmTable(
          src=dst,
          dst=src,
          measure=c("duration", "distance")
        )
        
      tidyr::expand_grid(
        CENSUS_BLOCK_GROUP_ID=cbg_batch$CENSUS_BLOCK_GROUP_ID,
        FEATUREID=feature_pts$FEATUREID
      ) %>%
        mutate(
          med_hh_income=rep(cbg_batch$med_hh_income, each=nrow(feature_pts)),
          med_hh_income_moe=rep(cbg_batch$med_hh_income_moe, each=nrow(feature_pts)),
          outbound_distance_m=as.vector(t(outbound_tab$distances)),
          outbound_duration_min=as.vector(t(outbound_tab$durations)),
          return_distance_m=as.vector(return_tab$distances),
          return_duration_min=as.vector(return_tab$durations),
          distance_m=outbound_distance_m + return_distance_m,
          duration_min=outbound_duration_min + return_duration_min,
          osrm_success=TRUE,
          osrm_error=NA_character_
        )
      },
      error=function(e) {
        tidyr::expand_grid(
          CENSUS_BLOCK_GROUP_ID=cbg_batch$CENSUS_BLOCK_GROUP_ID,
          FEATUREID=feature_pts$FEATUREID
        ) %>%
          mutate(
            med_hh_income=rep(cbg_batch$med_hh_income, each=nrow(feature_pts)),
            med_hh_income_moe=rep(cbg_batch$med_hh_income_moe, each=nrow(feature_pts)),
            outbound_distance_m=NA_real_,
            outbound_duration_min=NA_real_,
            return_distance_m=NA_real_,
            return_duration_min=NA_real_,
            distance_m=NA_real_,
            duration_min=NA_real_,
            osrm_success=FALSE,
            osrm_error=conditionMessage(e)
          )
      }
    )
  }

  cbg_batches<-cbg_pts %>% # CBG batches; each batch gets routed to all FEATUREIDs
    filter(
      CENSUS_BLOCK_GROUP_ID %in% unique(pair_pts$CENSUS_BLOCK_GROUP_ID),
      !is.na(cbg_lon),
      !is.na(cbg_lat),
      is.finite(cbg_lon),
      is.finite(cbg_lat)
    ) %>%
    arrange(CENSUS_BLOCK_GROUP_ID) %>%
    split(ceiling(seq_len(nrow(.)) / 500))

  feature_pts<-feature_pts %>% # Make sure site points are clean and ordered
    filter(
      FEATUREID %in% unique(pair_pts$FEATUREID),
      !is.na(feature_lon),
      !is.na(feature_lat),
      is.finite(feature_lon),
      is.finite(feature_lat)
    ) %>%
    arrange(FEATUREID)

  print(tibble(
    n_cbg_batches=length(cbg_batches),
    n_cbgs=sum(map_int(cbg_batches, nrow)),
    n_features=nrow(feature_pts),
    n_pairs=sum(map_int(cbg_batches, nrow)) * nrow(feature_pts)
  ))

  # test_batch<-get_distance_batch(cbg_batches[[1]] %>% slice_head(n=10), feature_pts %>% slice_head(n=5))
  # test_batch %>% print(n=50)

  travel_distance_dir<-"Data/intermediate/travel_distance_results"
  dir.create(travel_distance_dir, recursive=TRUE, showWarnings=FALSE)

  system.time({
    walk(seq_along(cbg_batches), function(i) {
      
      out_path<-file.path(travel_distance_dir, paste0("cbg_batch_", stringr::str_pad(i, width=5, pad="0"), ".parquet"))
      
      if(!file.exists(out_path)) {
        get_distance_batch(cbg_batches[[i]], feature_pts) %>%
          write_parquet(out_path)
      }
      
      message("Finished CBG batch ", i, " of ", length(cbg_batches))
    })
  })

  distance_results<-open_dataset(travel_distance_dir) %>%
    collect() %>%
    mutate(
      FEATUREID=as.character(FEATUREID),
      CENSUS_BLOCK_GROUP_ID=as.character(CENSUS_BLOCK_GROUP_ID)
    )

  write_csv(distance_results, travel_distance_path)
}

dfst<-dfst %>%
  mutate(
    FEATUREID=as.character(FEATUREID),
    CENSUS_BLOCK_GROUP_ID=as.character(CENSUS_BLOCK_GROUP_ID)
  ) %>%
  left_join(
    distance_results %>%
      mutate(
        FEATUREID=as.character(FEATUREID),
        CENSUS_BLOCK_GROUP_ID=as.character(CENSUS_BLOCK_GROUP_ID)
      ),
    by=c("FEATUREID", "CENSUS_BLOCK_GROUP_ID")
  )

rm(dfs,dfs26,dds_path,travel_distance_path,pad_cbg,api_key_census)

dfst$Name<-str_to_title(dfst$Name)

# CBG population ----------------------------------------------------------
cbg_population_path <- "Data/intermediate/cbg_population_acs5_2024.csv"
dir.create(dirname(cbg_population_path), recursive=TRUE, showWarnings=FALSE)

cbg_population <- if(file.exists(cbg_population_path)) {

  read_csv(
    cbg_population_path,
    col_types=cols(
      CENSUS_BLOCK_GROUP_ID=col_character(),
      cbg_population=col_double(),
      cbg_population_moe=col_double()
    )
  )

} else {

  local({

    cbg_population_ids <- dfst %>%
      st_drop_geometry() %>%
      distinct(CENSUS_BLOCK_GROUP_ID) %>%
      transmute(
        CENSUS_BLOCK_GROUP_ID=as.character(CENSUS_BLOCK_GROUP_ID),
        state_fips=substr(CENSUS_BLOCK_GROUP_ID, 1, 2),
        county_fips=substr(CENSUS_BLOCK_GROUP_ID, 3, 5),
        tract_bg=substr(CENSUS_BLOCK_GROUP_ID, 6, 12)
      )

    get_cbg_population_county <- function(state_fips, county_fips) {
      tryCatch(
        tidycensus::get_acs(
          geography="block group",
          variables=c(cbg_population="B01003_001"),
          state=state_fips,
          county=county_fips,
          year=2024,
          survey="acs5",
          geometry=FALSE,
          output="wide"
        ),
        error=function(e) {
          message(
            "ACS population failed for state ", state_fips,
            ", county ", county_fips, ": ",
            conditionMessage(e)
          )

          tibble(
            GEOID=character(),
            NAME=character(),
            cbg_populationE=double(),
            cbg_populationM=double()
          )
        }
      )
    }

    cbg_population <- cbg_population_ids %>%
      distinct(state_fips, county_fips) %>%
      pmap_dfr(~get_cbg_population_county(..1, ..2)) %>%
      transmute(
        CENSUS_BLOCK_GROUP_ID=as.character(GEOID),
        cbg_population=cbg_populationE,
        cbg_population_moe=cbg_populationM
      ) %>%
      mutate(
        cbg_population=if_else(
          cbg_population >= 0,
          cbg_population,
          NA_real_
        )
      ) %>%
      semi_join(
        cbg_population_ids %>%
          dplyr::select(CENSUS_BLOCK_GROUP_ID),
        by="CENSUS_BLOCK_GROUP_ID"
      )

    missing_ct_population <- cbg_population_ids %>%
      dplyr::select(CENSUS_BLOCK_GROUP_ID, tract_bg) %>%
      anti_join(cbg_population, by="CENSUS_BLOCK_GROUP_ID") %>%
      filter(substr(CENSUS_BLOCK_GROUP_ID, 1, 2) == "09")

    if(nrow(missing_ct_population) > 0) {

      ct_population_lookup <- counties(
        state="09",
        year=2024,
        cb=TRUE,
        class="sf"
      ) %>%
        st_drop_geometry() %>%
        transmute(county_fips=substr(GEOID, 3, 5)) %>%
        distinct() %>%
        pull(county_fips) %>%
        map_dfr(~get_cbg_population_county("09", .x)) %>%
        transmute(
          GEOID_2024=as.character(GEOID),
          tract_bg=substr(GEOID_2024, 6, 12),
          cbg_population=cbg_populationE,
          cbg_population_moe=cbg_populationM
        ) %>%
        mutate(
          cbg_population=if_else(
            cbg_population >= 0,
            cbg_population,
            NA_real_
          )
        )

      cbg_population <- bind_rows(
        cbg_population,
        missing_ct_population %>%
          left_join(ct_population_lookup, by="tract_bg") %>%
          add_count(CENSUS_BLOCK_GROUP_ID, name="n_matches") %>%
          filter(n_matches == 1) %>%
          transmute(
            CENSUS_BLOCK_GROUP_ID,
            cbg_population,
            cbg_population_moe
          )
      ) %>%
        distinct(CENSUS_BLOCK_GROUP_ID, .keep_all=TRUE)
    }

    write_csv(cbg_population, cbg_population_path)

    cbg_population
  })
}


# Intercept survey -------------------------------------------------------
I<-read.csv("Data/Intercept/miami_mangrove_survey_raw.csv")
I<-I %>%
  filter(is.na(terminate)) |>
  filter(!is.na(start_time), !is.na(end_time)) |> 
  mutate(
    travel_tot_min = replace_na(travel_hours, 0)*60+replace_na(travel_mins, 0),
    expense = replace_na(expense_oneway, 0)*2+replace_na(expense_parking, 0),
    park = case_match(
    park,
    "ORP" ~ "Oleta River State Park",
    "VKP" ~ "Virginia Key Park",
    "HVP" ~ "Virginia Key Park",
    "PCP" ~ "Peacock / K. Myers Park",
    "DTK" ~ "David T. Kennedy Park",
    .default = park
  )) 


# Flickr and twitter data ------------------------------------------------
SMP<-st_read("Data/InVESTflickrtwitter/Park/PUD_results.gpkg")
SMT<-st_read("Data/InVESTflickrtwitter/Park/TUD_results.gpkg")
SMPg<-st_read("Data/InVESTflickrtwitter/Grid/PUD_results.gpkg")
SMTg<-st_read("Data/InVESTflickrtwitter/Grid/TUD_results.gpkg")

# GIS data ---------------------------------------------------------------
# Mangroves

#gmw<-rast("Data/GIS_data/Mangroves/Miami_area_gmw_v3_2020.tif") # 2020 Global Mangrove Watch data for Miami 
#df$mangrove_m2<-exact_extract(gmw,df,"sum",coverage_area=TRUE) # Area in m2 of mangrove within each park boundary

mangroves<-st_read("Data/GIS_data/Mangroves/Urbn_Mang_spatjoin_0923_EPSG26917.gpkg")
df$mangrove_m2<-df |>
  st_transform(32617) |>
  mutate(.id=row_number()) |>
  select(.id) |>
  st_intersection(st_transform(st_geometry(mangroves), 32617)) |>
  mutate(area_m2=as.numeric(st_area(geom))) |>
  st_drop_geometry() |>
  group_by(.id) |>
  summarise(area_m2=sum(area_m2), .groups="drop") |>
  right_join(tibble(.id=seq_len(nrow(df))), by=".id") |>
  arrange(.id) |>
  pull(area_m2) |>
  replace_na(0)

df<-df |> # Mangrove indicator variable
  mutate(mangrove_presence = as.integer(coalesce(mangrove_m2, 0) > 0))
rm(mangroves)

# Park area
df$park_area_m2 <- as.numeric(st_area(st_transform(df, 26917)))

# Beach
beach<-st_read("Data/GIS_data/CLC_1670_beaches.gpkg", quiet=TRUE) |> st_zm(drop=TRUE, what="ZM") |>st_make_valid() |> st_transform(26917)
df <- df |>
  left_join(
    st_intersection(
      st_transform(df |> select(id), 26917),
      beach
    ) |>
      mutate(beach_area_m2=as.numeric(st_area(geom))) |>
      st_drop_geometry() |>
      summarise(beach_area_m2=sum(beach_area_m2), .by=id),
    by="id"
  ) |>
  mutate(
    beach_area_m2=replace_na(beach_area_m2, 0),
    beach_area_ha=beach_area_m2 / 10000,
    beach_pct=100 * beach_area_m2 / park_area_m2
  )
rm(beach)

# Canopy
canopy<-rast("Data/GIS_data/fl_2022_ccap_v2_hires_canopy_crop.tif")
df$tree_canopy_pct <- exact_extract( # Coverage fraction of tree canopy
  canopy, max_cells_in_memory=3e+09,
  st_transform(df, crs(canopy)),
  function(values, coverage_fraction) {
    valid <- values %in% c(0, 1, 2)
    if (!any(valid)) return(NA_real_)
    100 * sum(coverage_fraction[valid & values == 1], na.rm=TRUE) / # Only tree forest canopy (1), not background (0) or shrub/scrub (2)
      sum(coverage_fraction[valid], na.rm=TRUE)
  },
  progress=TRUE
)
rm(canopy)

# Impervious
impervious<-rast("Data/GIS_data/fl_2022_ccap_v2_hires_impervious_crop.tif")
df$impervious_pct <- exact_extract(
  impervious, max_cells_in_memory=3e+09,
  st_transform(df, crs(impervious)),
  function(values, coverage_fraction) {
    valid <- values %in% c(0, 1)
    if (!any(valid))
      return(NA_real_)
    100 *
      sum(coverage_fraction[valid & values == 1], na.rm=TRUE) /
      sum(coverage_fraction[valid], na.rm=TRUE)
  },
  progress=TRUE
)
rm(impervious)

# Island
df<-df |> # Island (boat access only) indicator variable
  mutate(
    island = 0
  ) |>
  mutate(
    island = if_else(
      Name %in% c(
        "Little Sandspur Island",
        "Crescent Islands",
        "Helkers Island",
        "Quayside Island",
        "Tern Island",
        "Morningside Picnic Island #3",
        "Sandpiper Island",
        "PELICAN ISLAND",
        "Pace Park picnic Islands #1",
        "Willis Island",
        "Bird Key",
        "Legion Picnic Island Park #2",
        "Frigate Island",
        "Mangrove Island",
        "Morningside Island",
        "Pace Park picnic Islands #1",
        "Flagler Memorial Monument",
        "Willis Island",
        "Dinner Key Picnic Islands #4, #5, #6",
        "Dinner Key Island A",
        "Biscayne National Park"
      ),
      1L,
      island
    )
  )


# Sports facilities - Florida Outdoor Recreation Inventory
fori <- local({

  base <- paste0(
    "https://cadev.dep.state.fl.us/arcgis/rest/services/",
    "OpenData/PARKS_FORI/MapServer/0/query"
  )

  bb <- st_bbox(st_transform(df, 4326))
  bb[c("xmin", "ymin")] <- bb[c("xmin", "ymin")] - 0.01
  bb[c("xmax", "ymax")] <- bb[c("xmax", "ymax")] + 0.01

  query <- paste0(
    "?where=1%3D1",
    "&geometry=", paste(unname(bb), collapse=","),
    "&geometryType=esriGeometryEnvelope",
    "&inSR=4326",
    "&spatialRel=esriSpatialRelIntersects"
  )

  n <- jsonlite::fromJSON(
    paste0(base, query, "&returnCountOnly=true&f=json")
  )$count

  if (is.null(n) || n == 0)
    stop("No FORI records returned.")

  purrr::map_dfr(seq(0, n - 1, by=1000), function(offset) {
    st_read(
      paste0(
        base, query,
        "&outFields=*",
        "&returnGeometry=true",
        "&outSR=4326",
        "&orderByFields=OBJECTID",
        "&resultOffset=", offset,
        "&resultRecordCount=1000",
        "&f=geojson"
      ),
      quiet=TRUE
    )
  }) |>
    st_transform(26917)
})

# Identify sports facilities from inventory counts
fori$fori_sports <- local({

  sports <- fori |>
    st_drop_geometry() |>
    dplyr::select(
      OUTDOOR_TENNIS_COURTS,
      OUTDOOR_BASKETBALL_COURTS,
      BASEBALL_SOFTBALL_FIELDS,
      FOOTBALL_SOCCER_FIELDS,
      VOLLEYBALL_COURTS,
      MULTIUSE_COURTS,
      MULTIPLE_USE_FIELDS,
      RACQUETBALL_COURTS,
      SHUFFLEBOARD_COURTS,
      SKATEPARKS,
      OUTDOOR_SWIMMING_POOLS,
      GOLF_HOLES_TOTAL,
      GOLF_EXECUTIVE,
      GOLF_18_HOLE,
      GOLF_9_HOLE,
      PLAYGROUNDS,
      RECREATIONAL_CENTERS
    )

  case_when(
    rowSums(sports > 0, na.rm=TRUE) > 0 ~ 1L,
    rowSums(is.na(sports)) > 0 ~ NA_integer_,
    TRUE ~ 0L
  )
})

# Match recreation inventory sites to park boundaries
fori_matches <- st_join(
  fori,
  st_transform(
    df |> dplyr::select(id, Name),
    26917
  ),
  join=st_intersects,
  left=FALSE
) |>
  st_drop_geometry()

# Sports facilities
df <- df |>
  left_join(
    st_join(
      fori |>
        mutate(
          fori_sports=as.integer(
            rowSums(
              dplyr::pick(
                OUTDOOR_TENNIS_COURTS,
                OUTDOOR_BASKETBALL_COURTS,
                BASEBALL_SOFTBALL_FIELDS,
                FOOTBALL_SOCCER_FIELDS,
                VOLLEYBALL_COURTS,
                MULTIUSE_COURTS,
                MULTIPLE_USE_FIELDS,
                RACQUETBALL_COURTS,
                SHUFFLEBOARD_COURTS,
                SKATEPARKS,
                OUTDOOR_SWIMMING_POOLS,
                GOLF_HOLES_TOTAL,
                GOLF_EXECUTIVE,
                GOLF_18_HOLE,
                GOLF_9_HOLE,
                PLAYGROUNDS,
                RECREATIONAL_CENTERS
              ) > 0,
              na.rm=TRUE
            ) > 0
          )
        ) |>
        dplyr::select(fori_sports),
      st_transform(df |> dplyr::select(id), 26917),
      join=st_intersects,
      left=FALSE
    ) |>
      st_drop_geometry() |>
      group_by(id) |>
      summarise(
        sports_facilities=as.integer(any(fori_sports == 1L)),
        .groups="drop"
      ),
    by="id"
  ) |>
  mutate(
    sports_facilities=coalesce(sports_facilities, 0L)
  )

# Additional sports facilities verified from imagery
df <- df |>
  mutate(
    sports_facilities=if_else(
      Name %in% c(
        "St. Agnes Athletic Field",
        "Town Center and Skate Park",
        "Peace Park Tennis Court",
        "Founders Park SplashPad",
        "Indian Creek Golf Club",
        "Bay Harbor Island Tennis Courts",
        "Jose Marti Park Baseball Field",
        "La Gorce Golf Course",
        "Little Haiti Soccer Park",
        "Veterans Park & Tennis Center",
        "Victory Homes Recreation Area",
        "IVES ESTATES TENNIS CENTER",
        "Key Biscayne K-8 Center Field",
        "Mast Academy Field",
        "Waterway Park",
        "Margaret Pace Park",
        "Saga Bay Park",
        "Biscayne Elementary Park",
        "Bal Harbour Park",
        "DEBBIE CURTIN PARK",
        "Cutler Ridge Park and Pool",
        "Franjo Park",
        "Fulford Park",
        "Harry Cohen Complex / Challenger Park",
        "South Miami Dog Park",
        "SABAL PALM PARK",
        "Uleta Park Community Center",
        "Flagler Grove Park",
        "Bel Aire Park",
        "HOMESTEAD AIR RESERVE PARK",
        "KEVIN BROILS PARK",
        "Mayor Roscoe Warren Municipal Park",
        "PALMLAND PARK"
      ),
      1L,
      sports_facilities
    )
  )

rm(fori,fori_matches)

# Waterfront
coast<-local({
  shp<-"Data/GIS_data/CUSP shoreline/N25W085.shp"
  coast_crs<-st_layers(shp)$crs[[1]]

  st_read(
    shp,
    wkt_filter=st_as_text(
      st_transform(
        st_buffer(st_as_sfc(st_bbox(st_transform(df,26917))),10),
        coast_crs
      )
    ),
    quiet=TRUE
  ) |>
    st_transform(26917)
})

df$marine_waterfront<-as.integer(
  lengths(st_is_within_distance(
    st_boundary(st_transform(df,26917)),
    coast,
    dist=5
  )) > 0
)

rm(coast)

