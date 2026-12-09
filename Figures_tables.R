# Setup -------------------------------------------------------------------
#rm(list=ls()) # Clears workspace

# # Install/call libraries
# install.packages("renv") # Run if you have cloned repository and don't already have renv installed
# renv::restore() # Run once after cloning repository
# renv::install("package") # Run to install new packages
# renv::snapshot() # Run after installing new packages
# renv::init() # Only run when the repository is first created, don't run on cloning an existing repository

# Data for this repository is at https://drive.google.com/drive/folders/1syX_y2lMbo-ETNBXAo24m2FWUK1q60Ux?usp=sharing

pkgs<-c("tidyverse","arrow","sf","shiny","mapgl","gt")

missing<-pkgs[!vapply(pkgs, requireNamespace, logical(1), quietly=TRUE)]
if (length(missing)>0) {
  stop("Missing packages: ", paste(missing, collapse=", "),
       "\nRun renv::restore()")
}

invisible(lapply(pkgs, library, character.only=TRUE))
rm(pkgs, missing)


# Load data --------------------------------------------------------------
source("Visitation_comparison.R")

# Park summaries ---------------------------------------------------------
site_summary<-rum_results$data$site_attributes |>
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
  mutate(
    device_visitor_days=replace_na(device_visitor_days,0),
    calibrated_visitor_days=replace_na(calibrated_visitor_days,0),
    mangrove_group=if_else(mangrove_presence==1L,"Mangroves","No mangroves")
  )


# Site stats -------------------------------------------------------------
local({ # Park characteristics and visitation
  fmt<-function(x,accuracy=.1) {
    if (!is.finite(x)) return("NA")
    scales::comma(x,accuracy=accuracy)
  }

  mean_sd<-function(x,accuracy=.1) {
    paste0(fmt(mean(x,na.rm=TRUE),accuracy),
           " (",fmt(sd(x,na.rm=TRUE),accuracy),")")
  }

  d<-site_summary |>
    left_join(
      dfst_model |>
        st_drop_geometry() |>
        group_by(FEATUREID) |>
        summarise(
          site_device_pairs=n_distinct(DEVICEID,na.rm=TRUE),
          median_distance_km=median(outbound_distance_m/1000,na.rm=TRUE),
          median_duration_min=median(outbound_duration_min,na.rm=TRUE),
          .groups="drop"
        ),
      by="FEATUREID"
    )

  site_descriptives<-function(x,group) {
    tibble(
      characteristic=c(
        "Total parks",
        "Calibrated annual visitor-days",
        "Observed device-days",
        "Unique device IDs",
        "Unique device–park combinations",
        "Park area (ha)",
        "Mangrove area (ha)",
        "Beach area (ha)",
        "Tree canopy (%)",
        "Impervious cover (%)",
        "Marine waterfront (%)",
        "Sports facilities (%)",
        "Annual visitor-days per park",
        "One-way travel distance (km)",
        "One-way travel time (min)"
      ),
      value=c(
        scales::comma(nrow(x)),
        scales::comma(sum(x$calibrated_visitor_days)),
        scales::comma(sum(x$device_visitor_days)),
        scales::comma(n_distinct(
          dfst_model$DEVICEID[
            dfst_model$FEATUREID %in% x$FEATUREID
          ],
          na.rm=TRUE
        )),
        scales::comma(sum(x$site_device_pairs,na.rm=TRUE)),
        mean_sd(x$park_ha),
        mean_sd(x$mangrove_ha),
        mean_sd(x$beach_area_ha),
        mean_sd(x$tree_canopy_pct),
        mean_sd(x$impervious_pct),
        fmt(100*mean(x$marine_waterfront,na.rm=TRUE)),
        fmt(100*mean(x$sports_facilities,na.rm=TRUE)),
        mean_sd(x$calibrated_visitor_days,accuracy=1),
        mean_sd(x$median_distance_km),
        mean_sd(x$median_duration_min)
      ),
      group=group
    )
  }

  d<-list(
    "All parks"=d,
    "No mangroves"=filter(d,mangrove_presence==0L),
    "Mangroves"=filter(d,mangrove_presence==1L)
  ) |>
    purrr::imap_dfr(site_descriptives) |>
    pivot_wider(names_from=group,values_from=value) |>
    dplyr::select(characteristic,`All parks`,`No mangroves`,Mangroves) |>
    gt::gt() |>
    gt::tab_row_group(
      label="Devices and visits",
      rows=characteristic %in% c(
        "Calibrated annual visitor-days",
        "Observed device-days",
        "Unique device IDs",
        "Unique device–park combinations",
        "Annual visitor-days per park",
        "One-way travel distance (km)",
        "One-way travel time (min)"
      )
    ) |>
    gt::tab_row_group(
      label="Park attributes",
      rows=characteristic %in% c(
        "Total parks",
        "Park area (ha)",
        "Mangrove area (ha)",
        "Beach area (ha)",
        "Tree canopy (%)",
        "Impervious cover (%)",
        "Marine waterfront (%)",
        "Sports facilities (%)"
      )
    ) |>
    gt::row_group_order(
      groups=c("Park attributes","Devices and visits")
    ) |>
    gt::cols_label(
      characteristic="Characteristic"
    ) |>
    gt::cols_align(
      align="right",
      columns=c(`All parks`,`No mangroves`,Mangroves)
    ) |>
    project_table(
      title="Park characteristics and recreational visitation, 2024",
      note="Continuous variables are reported as mean (standard deviation), and binary attributes as percentages. Travel statistics summarize park-level median travel distances and times for visited parks. Unique device IDs are not additive across groups."
    )

  print(d)
})


df |> # Map of annual visitation for the RUM estimation sample
  mutate(FEATUREID=as.character(id)) |>
  semi_join(site_summary |> dplyr::select(FEATUREID),by="FEATUREID") |>
  left_join(
    site_summary |>
      dplyr::select(FEATUREID,annual_visitor_days=calibrated_visitor_days),
    by="FEATUREID"
  ) |>
  mutate(
    annual_visitor_days=replace_na(annual_visitor_days,0),
    visitor_days_class=as.character(cut(
      annual_visitor_days,
      breaks=c(-Inf,2500,10000,50000,250000,1000000,Inf),
      right=FALSE,
      labels=c("< 2,500","2,500 - 9,999","10,000 - 49,999",
               "50,000 - 249,999","250,000 - 999,999","1,000,000+")
    ))
  ) |>
  st_transform(4326) |>
  (\(x) mapgl::maplibre(
    style=mapgl::openfreemap_style("positron"),
    bounds=x
  ) |>
    mapgl::add_source(id="parks",data=x) |>
    mapgl::add_fill_layer(
      id="visitor-days",
      source="parks",
      fill_color=mapgl::match_expr(
        column="visitor_days_class",
        values=c("< 2,500","2,500 - 9,999","10,000 - 49,999",
                 "50,000 - 249,999","250,000 - 999,999","1,000,000+"),
        stops=c("#7FC8E3","#42A5D5","#1F78B4","#155A96","#103E73","#08264F"),
        default="#bdbdbd"
      ),
      fill_opacity=.9,
      fill_outline_color="white",
      tooltip="Name"
    ) |>
    mapgl::add_legend(
      "Calibrated visitor-days, 2024 (RUM sample)",
      values=c("< 2,500","2,500 - 9,999","10,000 - 49,999",
               "50,000 - 249,999","250,000 - 999,999","1,000,000+"),
      colors=c("#7FC8E3","#42A5D5","#1F78B4","#155A96","#103E73","#08264F"),
      type="categorical",
      position="bottom-left"
    )
  )()

local({ # Park size and visitation
  d<-site_summary |>
    filter(park_ha>0) |>
    ggplot(aes(park_ha,calibrated_visitor_days+1,color=mangrove_group)) +
    geom_point(alpha=.75,size=1.9) +
    scale_x_log10(labels=scales::comma) +
    scale_y_log10(labels=scales::comma) +
    labs(
      title="Park area and recreational visitation",
      x="Park area (ha, log scale)",
      y="Calibrated annual visitor-days + 1 (log scale)",
      color=NULL
    ) +
    theme_minimal(base_size=11) +
    theme(
      plot.title=element_text(face="bold",size=12),
      panel.grid.minor=element_blank(),
      legend.position="bottom"
    )

  print(d)
})

site_summary |> # Calibrated visitor-days by park for high and low visitation parks
  mutate(
    annual_visitor_days=calibrated_visitor_days
  ) |>
  arrange(desc(annual_visitor_days)) |>
  mutate(rank=row_number()) |>
  (\(x) bind_rows(
    x |>
      slice_max(annual_visitor_days,n=30,with_ties=FALSE) |>
      mutate(panel="A. Highest visitation parks"),
    x |>
      filter(mangrove_presence==1L) |>
      mutate(panel="B. Parks with mangroves")
  ))() |>
  mutate(
    panel=factor(panel,levels=c("A. Highest visitation parks","B. Parks with mangroves")),
    site_label=paste0(str_to_title(site_name)," [rank ",rank,"]")
  ) |>
  ggplot(aes(annual_visitor_days,reorder(site_label,annual_visitor_days))) +
  geom_col() +
  geom_text(
    aes(label=scales::comma(round(annual_visitor_days))),
    hjust=-0.1,
    size=3
  ) +
  facet_wrap(~panel,scales="free_y",ncol=1,drop=FALSE) +
  scale_x_continuous(
    labels=scales::comma,
    expand=expansion(mult=c(0,0.18))
  ) +
  coord_cartesian(clip="off") +
  labs(
    x="Visitor-days",
    y=NULL,
    title="Calibrated visitor-days by site, 2024",
    subtitle="Nationwide RUM estimation sample; site rank shown in brackets"
  ) +
  theme_minimal() +
  theme(plot.margin=margin(5.5,35,5.5,5.5))

dfst_model |> # Observed visitor-days per device ID, 2024
  st_drop_geometry() |>
  filter(!is.na(DEVICEID)) |>
  group_by(DEVICEID) |>
  summarise(
    n_visits=n(),
    state_fips=first(substr(CENSUS_BLOCK_GROUP_ID[!is.na(CENSUS_BLOCK_GROUP_ID)], 1, 2),
                     default=NA_character_),
    .groups="drop"
  ) |>
  filter(!is.na(state_fips)) |>
  mutate(
    location=factor(if_else(state_fips=="12", "Florida", "Outside Florida"),
                    levels=c("Florida", "Outside Florida")),
    freq_bin=cut(n_visits, breaks=c(1,2,3,5,10,25,50,100,250,Inf), right=FALSE,
                 labels=c("1","2","3-4","5-9","10-24","25-49","50-99","100-249","250+"))
  ) |>
  count(freq_bin, location, name="n_devices") |>
  mutate(share_devices=n_devices/sum(n_devices)) |>
  ggplot(aes(freq_bin, share_devices, fill=location)) +
  geom_col(color="black", linewidth=.25) +
  scale_fill_manual(
    values=c("Florida"="white", "Outside Florida"="grey55")) +
  geom_text(
    aes(label=if_else(share_devices>=.005,
                      scales::percent(share_devices, accuracy=.1), "")),
    position=position_stack(vjust=.5), size=3
  ) +
  scale_y_continuous(labels=scales::percent, expand=expansion(mult=c(0,.1))) +
  labs(
    x="Park visitor-days per device ID",
    y="Share of device IDs",
    fill="Home location",
    title="Park visits per device ID, 2024"
  ) +
  theme_minimal()

dfst |> # Observed visitor-days per device ID, 2024
  st_drop_geometry() |>
  mutate(year=as.integer(format(as.Date(DAY_IN_FEATURE), "%Y"))) |>
  filter(year==2024, !is.na(DEVICEID)) |>
  group_by(DEVICEID) |>
  summarise(
    n_visits=n(),
    state_fips=first(substr(CENSUS_BLOCK_GROUP_ID[!is.na(CENSUS_BLOCK_GROUP_ID)], 1, 2),
                     default=NA_character_),
    .groups="drop"
  ) |>
  filter(!is.na(state_fips)) |>
  mutate(
    location=factor(if_else(state_fips=="12", "Florida", "Outside Florida"),
                    levels=c("Florida", "Outside Florida")),
    freq_bin=cut(n_visits, breaks=c(1,2,3,5,10,25,50,100,250,Inf), right=FALSE,
                 labels=c("1","2","3-4","5-9","10-24","25-49","50-99","100-249","250+"))
  ) |>
  count(freq_bin, location, name="n_devices") |>
  mutate(share_devices=n_devices/sum(n_devices)) |>
  ggplot(aes(freq_bin, share_devices, fill=location)) +
  geom_col(color="black", linewidth=.25) +
  scale_fill_manual(
    values=c("Florida"="white", "Outside Florida"="grey55")) +
  geom_text(
    aes(label=if_else(share_devices>=.005,
                      scales::percent(share_devices, accuracy=.1), "")),
    position=position_stack(vjust=.5), size=3
  ) +
  scale_y_continuous(labels=scales::percent, expand=expansion(mult=c(0,.1))) +
  labs(
    x="Park visitor-days per device ID",
    y="Share of device IDs",
    fill="Home location",
    title="Park visitor-days per device ID, 2024"
  ) +
  theme_minimal()

dfst |> # Number of parks visited per device-day
  st_drop_geometry() |>
  mutate(year=as.integer(format(as.Date(DAY_IN_FEATURE), "%Y"))) |>
  filter(year==2024, !is.na(DEVICEID), !is.na(DAY_IN_FEATURE), !is.na(FEATUREID)) |>
  distinct(DEVICEID, DAY_IN_FEATURE, FEATUREID) |>
  count(DEVICEID, DAY_IN_FEATURE, name="n_parks") |>
  mutate(n_parks=factor(if_else(n_parks>=6, "6+", as.character(n_parks)),
                        levels=c("1","2","3","4","5","6+"))) |>
  count(n_parks, name="n_device_days") |>
  mutate(share_device_days=n_device_days/sum(n_device_days)) |>
  ggplot(aes(n_parks, share_device_days)) +
  geom_col() +
  geom_text(aes(label=scales::percent(share_device_days, accuracy=.1)),
            vjust=-.3, size=3) +
  scale_y_continuous(labels=scales::percent, expand=expansion(mult=c(0,.1))) +
  labs(
    x="Distinct parks visited in one day",
    y="Share of device-days",
    title="Number of parks visited per device-day, 2024"
  ) +
  theme_minimal()

dfst |> # Parks most associated with multi-park device-days
  st_drop_geometry() |>
  mutate(
    year=as.integer(format(as.Date(DAY_IN_FEATURE), "%Y")),
    FEATUREID=trimws(as.character(FEATUREID)),
    Name=if_else(is.na(Name) | Name=="", paste0("FEATUREID ", FEATUREID), Name)
  ) |>
  filter(year==2024, !is.na(DEVICEID), !is.na(DAY_IN_FEATURE), !is.na(FEATUREID)) |>
  distinct(DEVICEID, DAY_IN_FEATURE, FEATUREID, Name, Jurisdiction) |>
  add_count(DEVICEID, DAY_IN_FEATURE, name="n_parks") |>
  group_by(FEATUREID, Name, Jurisdiction) |>
  summarise(
    total_visits=n(),
    multi_park_visits=sum(n_parks>1),
    share_multi_park=mean(n_parks>1),
    .groups="drop"
  ) |>
  filter(total_visits>=100) |>
  slice_max(share_multi_park, n=20, with_ties=FALSE) |>
  mutate(site_label=paste0(Name, " [n=", scales::comma(total_visits), "]")) |>
  ggplot(aes(share_multi_park, reorder(site_label, share_multi_park))) +
  geom_col() +
  geom_text(aes(label=scales::percent(share_multi_park, accuracy=.1)),
            hjust=-.1, size=3) +
  scale_x_continuous(labels=scales::percent, expand=expansion(mult=c(0,.18))) +
  coord_cartesian(clip="off") +
  labs(
    x="Share of visits occurring on multi-park visitor-days",
    y=NULL,
    title="Parks most often included in multi-park visitor-days, 2024",
    subtitle="Parks with at least 100 observed visits; visitor-day count shown in brackets"
  ) +
  theme_minimal() +
  theme(plot.margin=margin(5.5,35,5.5,5.5))

dfst |> # Most common same-day park pairs
  st_drop_geometry() |>
  mutate(
    year=as.integer(format(as.Date(DAY_IN_FEATURE), "%Y")),
    FEATUREID=trimws(as.character(FEATUREID)),
    park_name=if_else(is.na(Name) | Name=="", paste0("FEATUREID ", FEATUREID), Name)
  ) |>
  filter(year==2024, !is.na(DEVICEID), !is.na(DAY_IN_FEATURE), !is.na(FEATUREID)) |>
  distinct(DEVICEID, DAY_IN_FEATURE, FEATUREID, park_name) |>
  group_by(DEVICEID, DAY_IN_FEATURE) |>
  filter(n()>1) |>
  summarise(parks=list(sort(unique(park_name))), .groups="drop") |>
  mutate(pair=map(parks, \(x) combn(x, 2, FUN=\(z) paste(z, collapse=" + ")))) |>
  select(-parks) |>
  unnest_longer(pair) |>
  count(pair, sort=TRUE, name="n_device_days") |>
  slice_head(n=20) |>
  ggplot(aes(n_device_days, reorder(pair, n_device_days))) +
  geom_col() +
  geom_text(aes(label=scales::comma(n_device_days)), hjust=-.1, size=3) +
  scale_x_continuous(labels=scales::comma, expand=expansion(mult=c(0,.15))) +
  coord_cartesian(clip="off") +
  labs(
    x="Visitor-days",
    y=NULL,
    title="Most common same-day park pairs, 2024",
    subtitle="Top 20 pairs visited by the same device on the same day"
  ) +
  theme_minimal() +
  theme(plot.margin=margin(5.5,35,5.5,5.5))


# Calibration ------------------------------------------------------------
local({ # Visitor calibration
  d<-Oleta |>
    transmute(
      month, Month=month_name,
      park_visitors=counts,
      park_devices=device_visits
    ) |>
    full_join(
      mia_enplanements_monthly |>
        transmute(
          month, Month_mia=month_name,
          airport_visitors=enplanements,
          airport_devices=device_enplanements
        ),
      by="month"
    ) |>
    arrange(month) |>
    mutate(
      Month=coalesce(Month,Month_mia),
      park_ratio=park_visitors/park_devices,
      airport_ratio=airport_visitors/airport_devices
    ) |>
    select(-month,-Month_mia) |>
    (\(x) bind_rows(x,tibble(
      Month="Annual total",
      park_visitors=sum(x$park_visitors,na.rm=TRUE),
      park_devices=sum(x$park_devices,na.rm=TRUE),
      airport_visitors=sum(x$airport_visitors,na.rm=TRUE),
      airport_devices=sum(x$airport_devices,na.rm=TRUE),
      park_ratio=park_visitors/park_devices,
      airport_ratio=airport_visitors/airport_devices
    )))() |>
    gt::gt() |>
    gt::tab_spanner(
      label="Oleta River State Park",
      columns=c(park_visitors,park_devices,park_ratio)
    ) |>
    gt::tab_spanner(
      label="Miami International Airport",
      columns=c(airport_visitors,airport_devices,airport_ratio)
    ) |>
    gt::cols_label(
      Month="Month",
      park_visitors="Visitors",
      park_devices="Device visits",
      park_ratio="Visitors/device",
      airport_visitors="Enplanements",
      airport_devices="Device enplanements",
      airport_ratio="Passengers/device"
    ) |>
    gt::cols_move_to_end(columns=c(airport_visitors,airport_devices,airport_ratio)) |>
    gt::fmt_number(
      columns=c(park_visitors,park_devices,airport_visitors,airport_devices),
      decimals=0
    ) |>
    gt::fmt_number(
      columns=c(park_ratio,airport_ratio),
      decimals=1
    ) |>
    gt::cols_align(
      align="right",
      columns=c(park_visitors,park_devices,park_ratio,
                airport_visitors,airport_devices,airport_ratio)
    ) |>
    gt::tab_style(
      style=gt::cell_text(weight="bold"),
      locations=gt::cells_body(rows=Month=="Annual total")
    ) |>
    gt::tab_style(
      style=gt::cell_borders(sides="top",color="black",weight=gt::px(1)),
      locations=gt::cells_body(rows=Month=="Annual total")
    ) |>
    project_table(
      title="Visitor calibration at Oleta River State Park and Miami International Airport, 2024",
      note="Calibration factors are calculated as visitor counts divided by observed device visits at Oleta River State Park and passenger enplanements divided by observed device enplanements at Miami International Airport. Annual factors are calculated from annual totals."
    )

  print(d)
})

ggplot( # Share of devices classified as enplaned by distance
  enplanement_by_dist, aes(x=dist_median_km, y=p_enplaned)) +
  geom_line() +
  geom_point() +
  geom_text(
    aes(label=paste0("n=", round(n_classified / 1000, 1), "k")),
    vjust=-0.7,
    size=5
  ) +
  scale_x_log10() +
  scale_y_continuous(labels=scales::percent_format()) +
  labs(
    x="Distance from MIA to fastest ping, km",
    y="Share classified as enplaned",
    title="Share of devices classified as enplaned by distance from MIA",
    #subtitle="2024",
    #caption=paste("Note: Passengers per observed device equals passenger enplanements", "divided by observed device enplanements.")
  )

ggplot( # Median net difference in driving vs device time by distance from MIA
  conus_dist_margin, aes(x=dist_median_km, y=median_drive_time_margin_hr)) +
  geom_hline(yintercept=0, linetype="dashed") +
  geom_line() +
  geom_point() +
  geom_text(
    aes(label=paste0("n=", round(n / 1000, 1), "k")),
    vjust=-0.7,
    size=5
  ) +
  scale_x_log10() +
  labs(
    x="Distance from MIA to fastest ping, km",
    y="Median drive-time margin, hours",
    title="Median net difference in driving vs device time by distance from MIA",
    #subtitle="2024",
    #caption=paste("Note: Passengers per observed device equals passenger enplanements", "divided by observed device enplanements.")
  )


# Home location stats --------------------------------------------------------------
dfst_model |> # Origin CBG representation in park-visit device data
  st_drop_geometry() |>
  mutate(
    year=as.integer(format(as.Date(DAY_IN_FEATURE), "%Y"))
  ) |> 
  filter(!is.na(CENSUS_BLOCK_GROUP_ID), year == 2024) |>
  count(CENSUS_BLOCK_GROUP_ID, name="n_visits") |>
  mutate(freq_bin=cut(n_visits, breaks=c(1,2,3,5,10,25,50,100,250,500,1000,2500,5000,Inf), right=FALSE,
                      labels=c("1","2","3-4","5-9","10-24","25-49","50-99","100-249","250-499","500-999","1000-2499","2500-4999","5000+"))) |>
  count(freq_bin, name="n_cbgs") |>
  mutate(share_cbgs=n_cbgs / sum(n_cbgs)) |>
  ggplot(aes(freq_bin, share_cbgs)) +
  geom_col() +
  geom_text(aes(label=scales::percent(share_cbgs, accuracy=0.1)), vjust=-0.3, size=3) +
  scale_y_continuous(labels=scales::percent, expand=expansion(mult=c(0, 0.1))) +
  labs(x="Frequency of visitor-days across all parks by CBG", y="Share of CBGs",
       title = "Frequency of visitor-days to all parks by census block group, 2024" )


dfst_model |> # Share of visitors by distance band
  st_drop_geometry() |>
  mutate(
    year=as.integer(format(as.Date(DAY_IN_FEATURE), "%Y")),
    distance_km=outbound_distance_m / 1000,
    distance_band=cut(
      distance_km,
      breaks=c(0, 5, 10, 25, 50, 100, 250, 500, 1000, Inf),
      right=FALSE,
      labels=c("0-5 km", "5-10 km", "10-25 km", "25-50 km", "50-100 km",
               "100-250 km", "250-500 km", "500-1000 km","1000+ km")
    )
  ) |>
  filter(!is.na(distance_band), year == 2024) |>
  group_by(distance_band) |>
  summarise(
    annual_visitor_days=sum(calibrated_visits, na.rm=TRUE),
    observed_device_days=n(),
    unique_devices=n_distinct(DEVICEID),
    unique_sites=n_distinct(FEATUREID),
    .groups="drop"
  ) |>
  mutate(share_visitor_days=annual_visitor_days / sum(annual_visitor_days)) |>
  ggplot(aes(distance_band, share_visitor_days)) +
  geom_col() +
  geom_text(aes(label=scales::percent(share_visitor_days, accuracy=0.1)), vjust=-0.25, size=3) +
  scale_y_continuous(labels=scales::percent, expand=expansion(mult=c(0, 0.12))) +
  labs(
    x="One-way travel distance band",
    y="Share of annual visitor-days",
    title="Estimated visitor-days by one-way travel-distance band"
  ) +
  theme_minimal()

dfst_model |> # Home location by state and Miami metro
  st_drop_geometry() |>
  mutate(
    year=as.integer(format(as.Date(DAY_IN_FEATURE), "%Y")),
    state_fips=substr(CENSUS_BLOCK_GROUP_ID, 1, 2),
    county_fips=substr(CENSUS_BLOCK_GROUP_ID, 1, 5)
  ) |>
  filter(year == 2024, !is.na(state_fips)) |>
  left_join(
    tibble(
      state_fips=c("01","02","04","05","06","08","09","10","11","12","13","15","16","17","18","19","20","21","22","23","24","25","26","27","28","29","30","31","32","33","34","35","36","37","38","39","40","41","42","44","45","46","47","48","49","50","51","53","54","55","56","72"),
      state=c("AL","AK","AZ","AR","CA","CO","CT","DE","DC","FL","GA","HI","ID","IL","IN","IA","KS","KY","LA","ME","MD","MA","MI","MN","MS","MO","MT","NE","NV","NH","NJ","NM","NY","NC","ND","OH","OK","OR","PA","RI","SC","SD","TN","TX","UT","VT","VA","WA","WV","WI","WY","PR")
    ),
    by="state_fips"
  ) |>
  filter(!is.na(state)) |>
  mutate(
    origin=case_when(
      state=="FL" & county_fips %in% c("12011","12086","12099") ~ "Miami metro",
      state=="FL" ~ "Rest of Florida",
      TRUE ~ state
    )
  ) |>
  group_by(origin) |>
  summarise(
    annual_visitor_days=sum(calibrated_visits, na.rm=TRUE),
    observed_device_days=n(),
    unique_devices=n_distinct(DEVICEID),
    unique_sites=n_distinct(FEATUREID),
    .groups="drop"
  ) |>
  mutate(share_visitor_days=annual_visitor_days / sum(annual_visitor_days)) |>
  arrange(desc(annual_visitor_days)) |>
  mutate(other_rank=cumsum(!origin %in% c("Miami metro","Rest of Florida"))) |>
  filter(origin %in% c("Miami metro","Rest of Florida") | other_rank<=8) |>
  ggplot(aes(annual_visitor_days, reorder(origin, annual_visitor_days))) +
  geom_col() +
  geom_text(aes(label=scales::percent(share_visitor_days, accuracy=0.1)), hjust=-0.1, size=3) +
  scale_x_continuous(labels=scales::comma, expand=expansion(mult=c(0, 0.18))) +
  coord_cartesian(clip="off") +
  labs(
    x="Annual visitor-days",
    y=NULL,
    title="Estimated visitor-days by origin",
    subtitle="Miami metro, rest of Florida, and top 8 other states"
  ) +
  theme_minimal() +
  theme(plot.margin=margin(5.5, 35, 5.5, 5.5))

dfst_model |> # One-way travel-distance distributions for highest- and lowest-visitation parks
  st_drop_geometry() |>
  mutate(
    year=as.integer(format(as.Date(DAY_IN_FEATURE), "%Y")),
    FEATUREID=trimws(as.character(FEATUREID)),
    distance_km=outbound_distance_m / 1000
  ) |>
  filter(year == 2024, !is.na(distance_km), is.finite(distance_km), distance_km >= 0) |>
  inner_join(
    dfst_model |>
      st_drop_geometry() |>
      mutate(
        year=as.integer(format(as.Date(DAY_IN_FEATURE), "%Y")),
        FEATUREID=trimws(as.character(FEATUREID))
      ) |>
      filter(year == 2024) |>
      group_by(FEATUREID, Name) |>
      summarise(
        annual_visitor_days=sum(calibrated_visits, na.rm=TRUE),
        .groups="drop"
      ) |>
      arrange(desc(annual_visitor_days)) |>
      mutate(visitation_rank=row_number()) |>
      (\(x) bind_rows(
        x |>
          slice_max(annual_visitor_days, n=15, with_ties=FALSE) |>
          mutate(panel="A. Highest visitation parks"),
        x |>
          slice_min(annual_visitor_days, n=15, with_ties=FALSE) |>
          mutate(panel="B. Lowest visitation parks")
      ))() |>
      select(FEATUREID, panel, annual_visitor_days, visitation_rank),
    by="FEATUREID"
  ) |>
  group_by(panel, FEATUREID, Name, annual_visitor_days, visitation_rank) |>
  summarise(
    p10_distance_km=quantile(distance_km, 0.10, na.rm=TRUE),
    p25_distance_km=quantile(distance_km, 0.25, na.rm=TRUE),
    median_distance_km=median(distance_km, na.rm=TRUE),
    p75_distance_km=quantile(distance_km, 0.75, na.rm=TRUE),
    p90_distance_km=quantile(distance_km, 0.90, na.rm=TRUE),
    .groups="drop"
  ) |>
  group_by(panel) |>
  arrange(annual_visitor_days, .by_group=TRUE) |>
  mutate(
    site_label=paste0(Name, " [rank ", visitation_rank, "]"),
    site_label_panel=factor(
      paste(panel, site_label, sep="___"),
      levels=unique(paste(panel, site_label, sep="___"))
    )
  ) |>
  ungroup() |>
  ggplot(aes(median_distance_km, site_label_panel)) +
  geom_segment(
    aes(x=p10_distance_km, xend=p90_distance_km, y=site_label_panel, yend=site_label_panel),
    alpha=0.25,
    linewidth=1
  ) +
  geom_segment(
    aes(x=p25_distance_km, xend=p75_distance_km, y=site_label_panel, yend=site_label_panel),
    linewidth=1.6
  ) +
  geom_point(size=2) +
  facet_wrap(~panel, scales="free_y", ncol=1) +
  scale_y_discrete(labels=\(x) sub(".*___", "", x)) +
  scale_x_continuous(labels=scales::comma, expand=expansion(mult=c(0.02, 0.06))) +
  labs(
    x="Travel distance, km",
    y=NULL,
    title="One-way travel-distance distributions for highest- and lowest-visitation parks",
    subtitle="Point is median; dark line is IQR; light line is 10th to 90th percentile"
  ) +
  theme_minimal()

dfst_model |> # One-way travel-distance distributions for shortest- and furthest-travel-distance parks
  st_drop_geometry() |>
  mutate(year=as.integer(format(as.Date(DAY_IN_FEATURE), "%Y")),
         FEATUREID=trimws(as.character(FEATUREID)),
         distance_km=outbound_distance_m/1000) |>
  filter(year==2024, !is.na(distance_km), is.finite(distance_km), distance_km>=0) |>
  inner_join(
    dfst_model |>
      st_drop_geometry() |>
      mutate(year=as.integer(format(as.Date(DAY_IN_FEATURE), "%Y")),
             FEATUREID=trimws(as.character(FEATUREID)),
             distance_km=outbound_distance_m/1000) |>
      filter(year==2024, !is.na(distance_km), is.finite(distance_km), distance_km>=0) |>
      group_by(FEATUREID, Name) |>
      summarise(
        median_distance_km=median(distance_km, na.rm=TRUE),
        annual_visitor_days=sum(calibrated_visits, na.rm=TRUE),
        .groups="drop"
      ) |>
      arrange(desc(annual_visitor_days)) |>
      mutate(visitation_rank=row_number()) |>
      (\(x) bind_rows(
        slice_min(x, median_distance_km, n=15, with_ties=FALSE) |>
          mutate(panel="A. Shortest-distance parks"),
        slice_max(x, median_distance_km, n=15, with_ties=FALSE) |>
          mutate(panel="B. Furthest-distance parks")
      ))() |>
      select(FEATUREID, panel, visitation_rank),
    by="FEATUREID"
  ) |>
  group_by(panel, FEATUREID, Name, visitation_rank) |>
  summarise(
    p10_distance_km=quantile(distance_km, .10, na.rm=TRUE),
    p25_distance_km=quantile(distance_km, .25, na.rm=TRUE),
    median_distance_km=median(distance_km, na.rm=TRUE),
    p75_distance_km=quantile(distance_km, .75, na.rm=TRUE),
    p90_distance_km=quantile(distance_km, .90, na.rm=TRUE),
    .groups="drop"
  ) |>
  group_by(panel) |>
  arrange(median_distance_km, .by_group=TRUE) |>
  mutate(
    site_label=paste0(Name, " [rank ", visitation_rank, "]"),
    site_label_panel=factor(
      paste(panel, site_label, sep="___"),
      levels=unique(paste(panel, site_label, sep="___"))
    )
  ) |>
  ungroup() |>
  ggplot(aes(median_distance_km, site_label_panel)) +
  geom_segment(aes(x=p10_distance_km, xend=p90_distance_km,
                   y=site_label_panel, yend=site_label_panel),
               alpha=.25, linewidth=1) +
  geom_segment(aes(x=p25_distance_km, xend=p75_distance_km,
                   y=site_label_panel, yend=site_label_panel),
               linewidth=1.6) +
  geom_point(size=2) +
  facet_wrap(~panel, scales="free_y", ncol=1) +
  scale_y_discrete(labels=\(x) sub(".*___", "", x)) +
  scale_x_continuous(labels=scales::comma, expand=expansion(mult=c(.02,.06))) +
  labs(
    x="Travel distance, km",
    y=NULL,
    title="One-way travel-distance distributions for shortest- and furthest-travel-distance parks",
    subtitle="Point is median; dark line is IQR; light line is 10th to 90th percentile; visitation rank in brackets"
  ) +
  theme_minimal()


local({ # Intercept survey versus mobile-device travel times

  survey<-I |>
    transmute(
      Name=as.character(park),
      travel_time_min=as.numeric(travel_tot_min)
    ) |>
    filter(!is.na(Name),is.finite(travel_time_min),
           travel_time_min>=0)

  if (length(setdiff(unique(survey$Name),unique(dfst_model$Name)))>0) {
    stop("Unmatched survey parks: ",
         paste(setdiff(unique(survey$Name),unique(dfst_model$Name)),
               collapse=", "))
  }

  bind_rows(
    survey |>
      transmute(
        source=paste0("Intercept survey (n = ",scales::comma(n()),")"),
        travel_time_min,
        weight=1
      ),
    dfst_model |>
      st_drop_geometry() |>
      filter(
        as.integer(format(as.Date(DAY_IN_FEATURE),"%Y"))==2024,
        is.finite(outbound_duration_min),
        outbound_duration_min>=0,
        is.finite(calibrated_visits),
        calibrated_visits>0
      ) |>
      inner_join(
        survey |> count(Name,name="n_survey"),
        by="Name"
      ) |>
      group_by(Name) |>
      mutate(
        weight=calibrated_visits/sum(calibrated_visits)*first(n_survey)
      ) |>
      ungroup() |>
      transmute(
        source=paste0("Mobile-device data (n = ",scales::comma(n()),")"),
        travel_time_min=outbound_duration_min,
        weight
      )
  ) |>
    group_by(source,travel_time_min) |>
    summarise(weight=sum(weight),.groups="drop") |>
    arrange(source,travel_time_min) |>
    group_by(source) |>
    mutate(cumulative_share=cumsum(weight)/sum(weight)) |>
    ungroup() |>
    ggplot(aes(travel_time_min,cumulative_share,color=source)) +
    geom_step(linewidth=1) +
    scale_y_continuous(labels=scales::percent,limits=c(0,1)) +
    labs(
      x="One-way travel time (minutes)",
      y="Cumulative share of visitors",
      color=NULL,
      title="Visitor travel times: intercept survey versus mobile-device data",
      subtitle="Pooled across four intercepted parks",
      caption=paste(
        "Mobile-device observations are weighted by calibrated visitor-days,",
        "with each park's total weight normalized to match its proportion",
        "of valid intercept survey responses. Sample sizes reflect observed",
        "records before reweighting."
      )
    ) +
    theme_minimal() +
    theme(
      legend.position="bottom",
      plot.caption=element_text(hjust=0)
    )

})

local({ # Positive mangrove attributes

  n_valid<-I |>
    filter(!is.na(pos_mang),str_trim(pos_mang)!="") |>
    nrow()

  I |>
    filter(!is.na(pos_mang),str_trim(pos_mang)!="") |>
    mutate(respondent=row_number()) |>
    separate_rows(pos_mang,sep=",") |>
    mutate(pos_mang=str_trim(pos_mang)) |>
    filter(pos_mang!="") |>
    distinct(respondent,pos_mang) |>
    count(pos_mang,name="n") |>
    mutate(
      attribute=case_match(
        pos_mang,
        "rec_other" ~ "Recreational activities",
        "Providing_habitat_for_wildlife_" ~ "Wildlife habitat",
        "Providing_learning_and_teaching" ~ "Learning and teaching",
        "Providing_cultural_value" ~ "Cultural value",
        "Providing_connection_to_friends" ~ "Connection to friends and family",
        "Providing_sense_of_peace" ~ "Peace and relaxation",
        "Nice_to_look_at" ~ "Scenic value",
        "other" ~ "Other",
        .default=pos_mang
      ),
      share=n/n_valid,
      recreation=attribute=="Recreational activities"
    ) |>
    ggplot(aes(share,reorder(attribute,share),fill=recreation)) +
    geom_col(width=.7) +
    geom_text(
      aes(label=paste0(scales::percent(share,accuracy=.1),
                       " (n=",n,")")),
      hjust=-.1,
      size=3.5
    ) +
    scale_fill_manual(
      values=c("TRUE"="#399980","FALSE"="grey65"),
      guide="none"
    ) +
    scale_x_continuous(
      labels=scales::percent,
      expand=expansion(mult=c(0,.25))
    ) +
    labs(
      x="Share of respondents",
      y=NULL,
      title="Perceived positive attributes of mangroves",
      subtitle=paste0("Respondents answering Q2.4 (n = ",n_valid,")"),
      caption="Respondents could select up to three attributes; percentages do not sum to 100%."
    ) +
    theme_minimal() +
    theme(
      plot.title=element_text(face="bold"),
      panel.grid.major.y=element_blank()
    )

})

local({ # Mangrove awareness and importance in park choice

  d<-I |>
    transmute(
      awareness=case_match(
        as.character(aware_mang),
        "Yes" ~ "Aware",
        "No" ~ "Not aware",
        .default=NA_character_
      ),
      importance=case_match(
        as.character(factor_visit),
        "Strongly disagree" ~ "Not a factor",
        "Disagree" ~ "Minor factor",
        "Moderate factor" ~ "Moderate factor",
        "Major factor" ~ "Major factor",
        "Primary factor" ~ "Primary factor",
        .default=NA_character_
      )
    ) |>
    filter(!is.na(awareness)) |>
    mutate(
      importance=if_else(
        awareness=="Not aware",
        "Not asked",
        coalesce(importance,"No response")
      )
    ) |>
    count(awareness,importance,name="n") |>
    mutate(
      y_end=case_match(
        importance,
        "Not a factor" ~ 6,
        "Minor factor" ~ 5,
        "Moderate factor" ~ 4,
        "Major factor" ~ 3,
        "Primary factor" ~ 2,
        "No response" ~ 1,
        "Not asked" ~ 0,
        .default=NA_real_
      )
    )

  links<-bind_rows(
    d |>
      group_by(awareness) |>
      summarise(n=sum(n),.groups="drop") |>
      transmute(
        awareness,n,
        x=0,y=3.3,
        xend=2,
        yend=if_else(awareness=="Aware",4,0)
      ),
    d |>
      filter(awareness=="Aware") |>
      transmute(
        awareness,n,
        x=2,y=4,
        xend=4,yend=y_end
      )
  )

  labels<-bind_rows(
    tibble(
      x=0,y=3.3,
      label=paste0("All respondents\nn = ",sum(d$n))
    ),
    d |>
      group_by(awareness) |>
      summarise(n=sum(n),.groups="drop") |>
      transmute(
        x=2,
        y=if_else(awareness=="Aware",4,0),
        label=paste0(
          awareness,"\nn = ",n," (",
          scales::percent(n/sum(d$n),accuracy=.1),")"
        )
      ),
    d |>
      filter(awareness=="Aware") |>
      transmute(
        x=4,y=y_end,
        label=paste0(
          importance,"\nn = ",n," (",
          scales::percent(
            n/sum(d$n[d$awareness=="Aware"]),
            accuracy=.1
          ),")"
        )
      )
  )

  ggplot() +
    geom_curve(
      data=links,
      aes(
        x=x,y=y,
        xend=xend,yend=yend,
        linewidth=n
      ),
      curvature=.12,
      color="grey45",
      alpha=.75,
      lineend="round"
    ) +
    scale_linewidth(range=c(2,13),guide="none") +
    geom_label(
      data=labels,
      aes(x=x,y=y,label=label),
      fill="white",
      color="#29333C",
      size=3.5,
      label.padding=grid::unit(.27,"lines"),
      label.r=grid::unit(.15,"lines"),
      linewidth=.25,
      lineheight=.95
    ) +
    annotate(
      "text",
      x=c(0,2,4),
      y=7.35,
      label=c(
        "All respondents",
        "Before today, were you aware\nthat there are mangroves\nin this park?",
        "Was the presence of mangroves\na deciding factor for you\nvisiting the park today?"
      ),
      fontface="bold",
      hjust=c(.5,.5,.5),
      size=3.8,
      lineheight=1.05
    ) +
    coord_cartesian(
      xlim=c(-.5,4.8),
      ylim=c(-.7,7.8),
      clip="off"
    ) +
    labs(
      title="Mangrove awareness and importance in park visitation",
      subtitle="Flow thickness represents the number of respondents",
      caption="Respondents unaware of mangroves were not asked about their importance"
    ) +
    theme_void(base_size=11) +
    theme(
      plot.title=element_text(face="bold",size=13),
      plot.subtitle=element_text(color="grey40"),
      plot.caption=element_text(
        hjust=0,
        color="grey45",
        margin=margin(t=12)
      ),
      plot.margin=margin(25,50,15,15),
      legend.position="none"
    )

})

# Travel cost summary stats ----------------------------------------------
local({ # Distribution of estimated travel costs
  d <- dfst_model |>
    st_drop_geometry() |>
    mutate(
      year=as.integer(format(as.Date(DAY_IN_FEATURE), "%Y")),
      travel_cost=rum_travel_cost_dollars
    ) |>
    filter(year == 2024, !is.na(travel_cost), is.finite(travel_cost), travel_cost >= 0)

  qs <- quantile(d$travel_cost, probs=c(0.25, 0.50, 0.75), na.rm=TRUE)

  ggplot(d, aes(travel_cost, weight=calibrated_visits)) +
    geom_histogram(bins=40) +
    geom_vline(xintercept=qs[1], linetype="dashed") +
    geom_vline(xintercept=qs[2], linewidth=0.7) +
    geom_vline(xintercept=qs[3], linetype="dashed") +
    scale_x_continuous(labels=scales::dollar) +
    scale_y_continuous(labels=scales::comma) +
    labs(
      x="Travel cost",
      y="Estimated visitor-days",
      title="Distribution of estimated travel costs",
      subtitle="Solid line is median; dashed lines are 25th and 75th percentiles"
    ) +
    theme_minimal()
})

dfst_model |> # Travel cost distribution for highest and lowest parks
  st_drop_geometry() |>
  mutate(
    year=as.integer(format(as.Date(DAY_IN_FEATURE), "%Y")),
    FEATUREID=trimws(as.character(FEATUREID)),
    travel_cost=rum_travel_cost_dollars
  ) |>
  filter(year == 2024, !is.na(travel_cost), is.finite(travel_cost), travel_cost >= 0) |>
  inner_join(
    dfst_model |>
      st_drop_geometry() |>
      mutate(
        year=as.integer(format(as.Date(DAY_IN_FEATURE), "%Y")),
        FEATUREID=trimws(as.character(FEATUREID)),
        travel_cost=rum_travel_cost_dollars
      ) |>
      filter(year == 2024, !is.na(travel_cost), is.finite(travel_cost), travel_cost >= 0) |>
      group_by(FEATUREID, Name) |>
      summarise(
        median_travel_cost=median(travel_cost, na.rm=TRUE),
        .groups="drop"
      ) |>
      (\(x) bind_rows(
        x |>
          slice_min(median_travel_cost, n=15, with_ties=FALSE) |>
          mutate(panel="A. Lowest-cost parks"),
        x |>
          slice_max(median_travel_cost, n=15, with_ties=FALSE) |>
          mutate(panel="B. Highest-cost parks")
      ))() |>
      select(FEATUREID, panel),
    by="FEATUREID"
  ) |>
  group_by(panel, FEATUREID, Name) |>
  summarise(
    p10_travel_cost=quantile(travel_cost, 0.10, na.rm=TRUE),
    p25_travel_cost=quantile(travel_cost, 0.25, na.rm=TRUE),
    median_travel_cost=median(travel_cost, na.rm=TRUE),
    p75_travel_cost=quantile(travel_cost, 0.75, na.rm=TRUE),
    p90_travel_cost=quantile(travel_cost, 0.90, na.rm=TRUE),
    .groups="drop"
  ) |>
  group_by(panel) |>
  arrange(median_travel_cost, .by_group=TRUE) |>
  mutate(
    site_label=Name,
    site_label_panel=factor(
      paste(panel, site_label, sep="___"),
      levels=rev(paste(panel, site_label, sep="___"))
    )
  ) |>
  ungroup() |>
  ggplot(aes(median_travel_cost, site_label_panel)) +
  geom_errorbarh(aes(xmin=p10_travel_cost, xmax=p90_travel_cost), height=0, alpha=0.25) +
  geom_errorbarh(aes(xmin=p25_travel_cost, xmax=p75_travel_cost), height=0.18) +
  geom_point(size=1.8) +
  facet_wrap(~panel, scales="free_y", ncol=1) +
  scale_y_discrete(labels=\(x) sub(".*___", "", x)) +
  scale_x_continuous(labels=scales::dollar) +
  labs(
    x="Travel cost",
    y=NULL,
    title="Travel-cost distributions for lowest- and highest-cost parks",
    subtitle="Point is median; dark line is IQR; light line is 10th to 90th percentile"
  ) +
  theme_minimal()

local({ # Income data sources
  d<-readr::read_csv(
    "Data/intermediate/cbg_income_acs5_2024.csv",
    col_types=readr::cols(
      income_source=readr::col_character(),
      .default=readr::col_skip()
    ),
    show_col_types=FALSE
  ) |>
    count(income_source,name="n_cbgs") |>
    mutate(
      pct_cbgs=100*n_cbgs/sum(n_cbgs),
      income_source=recode(
        income_source,
        block_group="Block group",
        tract="Census tract",
        county="County",
        unavailable="Unavailable"
      ),
      income_source=factor(
        income_source,
        levels=c("Block group","Census tract","County","Unavailable")
      )
    ) |>
    arrange(income_source) |>
    gt::gt() |>
    gt::cols_label(
      income_source="Income data source",
      n_cbgs="CBGs",
      pct_cbgs="Share (%)"
    ) |>
    gt::fmt_number(columns=n_cbgs,decimals=0) |>
    gt::fmt_number(columns=pct_cbgs,decimals=1) |>
    gt::cols_align(align="right",columns=c(n_cbgs,pct_cbgs)) |>
    project_table(
      title="Geographic sources of median household income estimates, 2024",
      note="Income estimates are taken from census block groups where available, with census tract and county estimates used when block-group estimates are unavailable."
    )

  print(d)
})


# RUM tables and figures -------------------------------------------------
local({ # Destination-choice regression table
  models<-list(
    all_travel=rum_results$models$site_progression[["Travel cost"]],
    all_area=rum_results$models$site_progression[["Park area"]],
    all_joint=rum_results$models$site_joint
  )
  joint_p<-setNames(rum_results$tables$progression_joint_p,names(models))

  labels<-c(
    travel_cost_dollars="Round-trip travel cost ($)",
    mangrove_presence="Mangroves present",
    log_mangrove_ha="Log(1 + mangrove ha)",
    log_beach_ha="Log(1 + beach ha)",
    tree_canopy_pct="Tree canopy (%)",
    impervious_pct="Impervious cover (%)",
    log_park_area="Log(park ha)",
    sports_facilities="Sports facilities present",
    marine_waterfront="Marine waterfront"
  )

  fmt<-function(x) {
    ifelse(abs(x)<.01 & x!=0,sprintf("%.5f",x),
           ifelse(abs(x)<.1 & x!=0,sprintf("%.4f",x),sprintf("%.3f",x)))
  }

  d<-purrr::imap_dfr(models,\(fit,model) {
    ct<-fixest::coeftable(fit)
    tibble(
      term=rownames(ct),
      estimate=as.numeric(ct[,1]),
      se=as.numeric(ct[,2]),
      p_value=as.numeric(ct[,4]),
      model=model
    )
  }) |>
    mutate(
      stars=case_when(
        p_value<.001~"***",
        p_value<.01~"**",
        p_value<.05~"*",
        TRUE~""
      ),
      cell=paste0(fmt(estimate),stars," (",fmt(se),")")
    ) |>
    dplyr::select(term,model,cell) |>
    pivot_wider(names_from=model,values_from=cell)

  d<-tibble(term=names(labels)) |>
    left_join(d,by="term")

  obs<-tibble(term=c("Mangrove p-value","Observations (CBG–park pairs)","AIC"))
  for(model in names(models)) {
    p<-joint_p[[model]]
    obs[[model]]<-c(
      if(is.na(p)) "Unavailable" else if(p<.001) "<0.001" else sprintf("%.3f",p),
      scales::comma(c(stats::nobs(models[[model]]),stats::AIC(models[[model]])),accuracy=1)
    )
  }

  d<-bind_rows(d,obs) |>
    mutate(term=coalesce(unname(labels[term]),term)) |>
    rename(Characteristic=term) |>
    gt::gt() |>
    gt::cols_label(
      all_travel="(1) Travel cost + mangroves",
      all_area="(2) + Park area",
      all_joint="(3) Full model"
    ) |>
    gt::sub_missing(missing_text="") |>
    gt::cols_align("right",columns=-Characteristic) |>
    project_table(
      title="Destination-choice models",
      note="All models include mangrove presence and log extent, use PPML with origin CBG fixed effects and standard errors clustered by origin CBG and park. The mangrove p-value is from a joint Wald test that both mangrove coefficients equal zero. AIC is based on the working Poisson likelihood and compared on the same sample. * p < 0.05; ** p < 0.01; *** p < 0.001."
    )

  print(d)
})

local({ # One-hectare mangrove restoration welfare

  d<-rum_results$tables$site_responses |>
    filter(
      calibrated_site_visitor_days>0,
      is.finite(linked_annual_dollars_1ha)
    ) |>
    mutate(
      intervention=factor(
        intervention,
        levels=c("Establishment","Expansion")
      )
    ) |>
    group_by(intervention) |>
    arrange(
      desc(abs(linked_annual_dollars_1ha)),
      FEATUREID,.by_group=TRUE
    ) |>
    slice_head(n=5) |>
    mutate(rank=row_number()) |>
    ungroup() |>
    mutate(
      site_label=paste0(
        stringr::str_to_title(site_name)," (",
        scales::comma(calibrated_site_visitor_days,accuracy=1),")"
      ),
      welfare_per_visit=linked_annual_dollars_1ha/
        calibrated_site_visitor_days
    )

  rows<-bind_rows(
    d |>
      transmute(
        FEATUREID,intervention,rank,label=site_label
      ),
    d |>
      distinct(intervention) |>
      transmute(
        FEATUREID=paste0("__heading_",intervention),
        intervention,rank=0L,
        label=as.character(intervention)
      )
  ) |>
    arrange(intervention,rank) |>
    mutate(y=rev(seq_len(n())))

  d<-d |>
    left_join(
      rows |> dplyr::select(FEATUREID,y),
      by="FEATUREID"
    )

  axis_labels<-function(x) {
    as.expression(lapply(x,function(y) {
      i<-match(y,rows$y)
      label<-rows$label[i]
      if(rows$rank[i]==0L) {
        bquote(bold(.(label)))
      } else {
        paste0("    ",label)
      }
    }))
  }

  panels<-c(
    "A. Welfare per park visitor-day ($)",
    "B. Annual welfare ($)"
  )

  components<-d |>
    transmute(
      y,
      mangrove_welfare_1ha=
        mangrove_welfare_1ha/calibrated_site_visitor_days,
      canopy_welfare_1ha=
        canopy_welfare_1ha/calibrated_site_visitor_days
    ) |>
    pivot_longer(
      c(mangrove_welfare_1ha,canopy_welfare_1ha),
      names_to="component",values_to="value"
    ) |>
    mutate(
      component=recode(
        component,
        mangrove_welfare_1ha="Mangroves",
        canopy_welfare_1ha="Tree canopy"
      ),
      panel=factor(panels[1],levels=panels)
    )

  net<-d |>
    dplyr::select(
      y,welfare_per_visit,linked_annual_dollars_1ha
    ) |>
    pivot_longer(
      c(welfare_per_visit,linked_annual_dollars_1ha),
      names_to="panel",values_to="value"
    ) |>
    mutate(
      panel=factor(
        panel,
        levels=c(
          "welfare_per_visit",
          "linked_annual_dollars_1ha"
        ),
        labels=panels
      )
    )

  caption<-paste(
    "Five feasible parks per intervention, ranked by absolute annual welfare change within each category.",
    "Establishment adds mangroves to a park with none; expansion adds to an existing stand.",
    "Feasibility requires marine waterfront and at least one hectare each of non-canopy and non-mangrove area, not ecological suitability.",
    "Mangrove and canopy contributions are calculated using a Shapley decomposition, which allocates the nonlinear interaction between the two attributes equally and ensures that their contributions sum to net restoration welfare.",
    "Panel A divides system-wide welfare changes by observed calibrated visitor-days at the affected park.",
    "Black points show net welfare, including substitution and trip-frequency responses.",
    "Point estimates; no confidence intervals shown."
  )

  p<-ggplot() +
    geom_hline(
      data=filter(rows,rank>0),
      aes(yintercept=y),
      color="grey90",linewidth=.4
    ) +
    geom_vline(
      xintercept=0,
      linetype="dashed",color="grey60"
    ) +
    geom_col(
      data=components,
      aes(x=value,y=y,fill=component),
      orientation="y",width=.7
    ) +
    geom_point(
      data=net,
      aes(x=value,y=y),
      size=2.6,color="black"
    ) +
    facet_grid(.~panel,scales="free_x") +
    scale_y_continuous(
      limits=c(.5,nrow(rows)+.5),
      breaks=rows$y,
      labels=axis_labels,
      expand=expansion(mult=0)
    ) +
    scale_fill_manual(
      values=c(
        Mangroves="#B46B55",
        `Tree canopy`="#399980"
      )
    ) +
    scale_x_continuous(
      breaks=function(limits) {
        if(max(abs(limits))>1e4) {
          scales::breaks_extended(n=5)(limits)
        } else {
          scales::breaks_width(5)(limits)
        }
      },
      labels=scales::label_dollar(
        accuracy=.01,
        scale_cut=scales::cut_short_scale()
      )
    ) +
    labs(
      title="Recreational welfare effects of mangrove restoration",
      subtitle="One additional hectare at each park; parentheses show calibrated annual visitor-days",
      x="Change in recreational welfare",
      y=NULL,fill=NULL,
      caption=caption
    ) +
    theme_minimal(base_size=11) +
    theme(
      plot.title=element_text(face="bold",size=12),
      strip.text=element_text(face="bold"),
      axis.text.y=element_text(hjust=0),
      panel.grid.major.y=element_blank(),
      panel.grid.minor=element_blank(),
      legend.position="bottom",
      plot.caption.position="plot",
      plot.caption=element_text(hjust=0),
      panel.spacing.x=grid::unit(1.5,"lines")
    )

  if(requireNamespace("ggtext",quietly=TRUE)) {
    p<-p+theme(
      plot.caption=ggtext::element_textbox_simple(
        size=9,hjust=0,halign=0,
        width=grid::unit(1,"npc")
      )
    )
  } else {
    p<-p+labs(caption=stringr::str_wrap(caption,width=115))
  }

  print(p)
})


# Twitter/Flickr comparisons ----------------------------------------------

local({ # Mangrove associations across visitation models

  labels<-c(
    rum="Mobile device RUM",
    device="Mobile device PPML",
    calibrated="Calibrated mobile device PPML",
    social="Social media PPML (parks)",
    grid="Social media PPML (grid)"
  )

  colors<-c(
    rum="#222222",
    device="#0072B2",
    calibrated="#56B4E9",
    social="#009E73",
    grid="#D55E00"
  )

  line_types<-c(
    rum="solid",
    device="dashed",
    calibrated="dotdash",
    social="solid",
    grid="longdash"
  )

  models<-visitation_comparison$models
  terms<-c("mangrove_presence","log_mangrove_ha")

  stopifnot(all(names(labels) %in% names(models)))

  jp<-visitation_comparison$joint_p[names(labels)]

  legend_labels<-paste0(
    unname(labels)," (",
    case_when(
      is.na(jp)~"joint p unavailable",
      jp<.001~"joint p < 0.001",
      TRUE~paste0("joint p = ",sprintf("%.3f",jp))
    ),")"
  )

  # Observed mangrove area distributions
  observed<-bind_rows(
    rum_results$data$site_attributes |>
      transmute(sample="Parks",mangrove_ha),
    visitation_comparison$grid_data |>
      sf::st_drop_geometry() |>
      filter(grid_eligible) |>
      transmute(sample="Grid",mangrove_ha)
  ) |>
    filter(
      is.finite(mangrove_ha),
      mangrove_ha>0
    )

  # Common observed mangrove area range
  area_ranges<-observed |>
    group_by(sample) |>
    summarise(
      minimum=min(mangrove_ha),
      maximum=max(mangrove_ha),
      .groups="drop"
    )

  stopifnot(nrow(area_ranges)==2L)

  min_area<-max(area_ranges$minimum)
  max_area<-min(area_ranges$maximum)

  stopifnot(
    is.finite(min_area),
    is.finite(max_area),
    max_area>min_area
  )

  area<-expm1(seq(
    log1p(min_area),
    log1p(max_area),
    length.out=500
  ))

  # Fitted relative visitation and confidence intervals
  d<-purrr::map_dfr(names(labels),function(model) {

    fit<-models[[model]]
    b<-stats::coef(fit)
    S<-stats::vcov(fit)

    stopifnot(
      all(terms %in% names(b)),
      all(terms %in% rownames(S)),
      all(terms %in% colnames(S))
    )

    x<-log1p(area)

    bp<-unname(b["mangrove_presence"])
    bm<-unname(b["log_mangrove_ha"])

    vp<-S["mangrove_presence","mangrove_presence"]
    vm<-S["log_mangrove_ha","log_mangrove_ha"]
    cov_pm<-S["mangrove_presence","log_mangrove_ha"]

    eta<-bp+bm*x

    se<-sqrt(pmax(
      0,vp+x^2*vm+2*x*cov_pm
    ))

    tibble(
      model=model,
      mangrove_ha=area,
      estimate=100*expm1(eta),
      ci_low=100*expm1(eta-1.96*se),
      ci_high=100*expm1(eta+1.96*se)
    )
  }) |>
    mutate(model=factor(model,levels=names(labels)))

  caption<-paste(
    "Estimated relative visitation across mangrove extent, holding all other modeled attributes constant.",
    "RUM estimates represent relative destination-choice rates; aggregate PPML estimates represent relative expected visitation or social media index values.",
    "Curves are restricted to the overlapping observed range of positive mangrove areas across parks and grid cells.",
    "Bottom and top rug marks show observed mangrove areas at parks and grid cells within the displayed range, respectively.",
    "Shading shows pointwise 95% confidence intervals incorporating covariance between mangrove coefficients.",
    "Joint Wald p-values test both mangrove coefficients."
  )

  p<-ggplot(
    d,
    aes(
      x=mangrove_ha,
      y=estimate,
      color=model,
      fill=model,
      linetype=model
    )
  ) +
    geom_hline(
      yintercept=0,
      linetype="dashed",color="grey60"
    ) +
    geom_ribbon(
      aes(ymin=ci_low,ymax=ci_high),
      alpha=.07,color=NA
    ) +
    geom_line(linewidth=1) +
    geom_rug(
      data=filter(
        observed,
        sample=="Parks",
        mangrove_ha<=max_area
      ),
      aes(x=mangrove_ha),
      inherit.aes=FALSE,
      sides="b",
      color="grey40",alpha=.45,
      length=grid::unit(.025,"npc")
    ) +
    geom_rug(
      data=filter(
        observed,
        sample=="Grid",
        mangrove_ha<=max_area
      ),
      aes(x=mangrove_ha),
      inherit.aes=FALSE,
      sides="t",
      color="#D55E00",alpha=.45,
      length=grid::unit(.025,"npc")
    ) +
    scale_color_manual(
      name=NULL,
      values=colors,
      breaks=names(labels),
      labels=legend_labels
    ) +
    scale_fill_manual(
      values=colors,
      guide="none"
    ) +
    scale_linetype_manual(
      name=NULL,
      values=line_types,
      breaks=names(labels),
      labels=legend_labels
    ) +
    scale_x_continuous(
      limits=c(0,max_area),
      breaks=scales::breaks_extended(n=7),
      labels=scales::label_comma()
    ) +
    scale_y_continuous(
      breaks=scales::breaks_extended(n=8),
      labels=scales::label_percent(scale=1)
    ) +
    guides(
      color=guide_legend(ncol=2,byrow=TRUE),
      linetype=guide_legend(ncol=2,byrow=TRUE)
    ) +
    labs(
      title="Mangrove associations across visitation models",
      x="Mangrove area (ha)",
      y="Estimated relative difference in visitation (%)",
      caption=caption
    ) +
    theme_minimal(base_size=11) +
    theme(
      plot.title=element_text(face="bold",size=12),
      panel.grid.minor=element_blank(),
      legend.position="bottom",
      legend.key.width=grid::unit(2.2,"lines"),
      legend.text=element_text(size=9),
      plot.caption.position="plot",
      plot.caption=element_text(hjust=0,size=9)
    )

  if(requireNamespace("ggtext",quietly=TRUE)) {
    p<-p+theme(
      plot.caption=ggtext::element_textbox_simple(
        size=9,hjust=0,halign=0,
        width=grid::unit(1,"npc")
      )
    )
  } else {
    p<-p+labs(caption=stringr::str_wrap(caption,width=115))
  }

  print(p)
})



# Appendix ---------------------------------------------------------------
local({ # Appendix - Welfare effects of expanding existing mangroves

  d<-rum_results$tables$site_responses |>
    filter(
      intervention=="Expansion",
      calibrated_site_visitor_days>0,
      is.finite(linked_annual_dollars_1ha)
    ) |>
    arrange(
      desc(abs(linked_annual_dollars_1ha)),
      FEATUREID
    ) |>
    mutate(
      site_label=paste0(
        stringr::str_to_title(site_name)," (",
        scales::comma(calibrated_site_visitor_days,accuracy=1),")"
      ),
      site=factor(FEATUREID,levels=rev(FEATUREID)),
      welfare_per_visit=linked_annual_dollars_1ha/
        calibrated_site_visitor_days
    )

  labels<-setNames(d$site_label,d$FEATUREID)

  panels<-c(
    "A. Welfare per park visitor-day ($)",
    "B. Annual welfare ($)"
  )

  components<-d |>
    transmute(
      site,
      mangrove_welfare_1ha=
        mangrove_welfare_1ha/calibrated_site_visitor_days,
      canopy_welfare_1ha=
        canopy_welfare_1ha/calibrated_site_visitor_days
    ) |>
    pivot_longer(
      c(mangrove_welfare_1ha,canopy_welfare_1ha),
      names_to="component",values_to="value"
    ) |>
    mutate(
      component=recode(
        component,
        mangrove_welfare_1ha="Mangroves",
        canopy_welfare_1ha="Tree canopy"
      ),
      panel=factor(panels[1],levels=panels)
    )

  net<-d |>
    dplyr::select(
      site,welfare_per_visit,linked_annual_dollars_1ha
    ) |>
    pivot_longer(
      c(welfare_per_visit,linked_annual_dollars_1ha),
      names_to="panel",values_to="value"
    ) |>
    mutate(
      panel=factor(
        panel,
        levels=c(
          "welfare_per_visit",
          "linked_annual_dollars_1ha"
        ),
        labels=panels
      )
    )

  caption<-paste(
    "All",nrow(d),"feasible visited parks with existing mangroves are shown, ranked by absolute annual welfare change.",
    "Feasibility requires marine waterfront and at least one hectare each of non-canopy and non-mangrove area, not ecological suitability.",
    "Mangrove and canopy contributions are calculated using a Shapley decomposition of the joint restoration welfare effect.",
    "Panel A divides system-wide welfare changes by observed calibrated visitor-days at the affected park.",
    "Black points show net welfare, including substitution and trip-frequency responses.",
    "Point estimates; no confidence intervals shown."
  )

  p<-ggplot() +
    geom_vline(
      xintercept=0,
      linetype="dashed",color="grey60"
    ) +
    geom_col(
      data=components,
      aes(x=value,y=site,fill=component),
      orientation="y",width=.7
    ) +
    geom_point(
      data=net,
      aes(x=value,y=site),
      size=2.6,color="black"
    ) +
    facet_grid(.~panel,scales="free_x") +
    scale_y_discrete(
      labels=labels
    ) +
    scale_fill_manual(
      values=c(
        Mangroves="#B46B55",
        `Tree canopy`="#399980"
      )
    ) +
    scale_x_continuous(
      breaks=function(limits) {
        if(max(abs(limits))>1e4) {
          scales::breaks_extended(n=5)(limits)
        } else {
          scales::breaks_extended(n=6)(limits)
        }
      },
      labels=function(x) {
        if(max(abs(x),na.rm=TRUE)>1e4) {
          scales::label_dollar(
            accuracy=1,
            scale_cut=scales::cut_short_scale()
          )(x)
        } else {
          scales::label_dollar(accuracy=.01)(x)
        }
      }
    ) +
    labs(
      title="Recreational welfare effects of expanding existing mangroves",
      subtitle="One additional hectare at each park; parentheses show calibrated annual visitor-days",
      x="Change in recreational welfare",
      y=NULL,fill=NULL,
      caption=caption
    ) +
    theme_minimal(base_size=11) +
    theme(
      plot.title=element_text(face="bold",size=12),
      strip.text=element_text(face="bold"),
      axis.text.y=element_text(hjust=0),
      panel.grid.minor=element_blank(),
      legend.position="bottom",
      plot.caption.position="plot",
      plot.caption=element_text(hjust=0),
      panel.spacing.x=grid::unit(1.5,"lines")
    )

  if(requireNamespace("ggtext",quietly=TRUE)) {
    p<-p+theme(
      plot.caption=ggtext::element_textbox_simple(
        size=9,hjust=0,halign=0,
        width=grid::unit(1,"npc")
      )
    )
  } else {
    p<-p+labs(caption=stringr::str_wrap(caption,width=115))
  }

  print(p)
})

local({ # Appendix - Trip-frequency regression table
  models<-list(
    "all_origins"=rum_results$models$frequency_joint,
    "florida_origins"=rum_results$models$florida$frequency_joint,
    "waterfront_parks"=rum_results$models$waterfront$frequency_joint
  )

  labels<-c(
    monetary_iv_joint="Monetary inclusive value ($)",
    log_income="Log median household income",
    "(Intercept)"="Intercept"
  )

  fmt<-function(x) {
    ifelse(abs(x)<.01 & x!=0,sprintf("%.5f",x),
           ifelse(abs(x)<.1 & x!=0,sprintf("%.4f",x),sprintf("%.3f",x)))
  }

  d<-purrr::imap_dfr(models,\(fit,model) {
    ct<-fixest::coeftable(fit)
    tibble(
      term=rownames(ct),
      estimate=as.numeric(ct[,1]),
      se=as.numeric(ct[,2]),
      p_value=as.numeric(ct[,4]),
      model=model
    )
  }) |>
    mutate(
      stars=case_when(
        p_value<.001~"***",
        p_value<.01~"**",
        p_value<.05~"*",
        TRUE~""
      ),
      cell=paste0(fmt(estimate),stars," (",fmt(se),")")
    ) |>
    dplyr::select(term,model,cell) |>
    pivot_wider(names_from=model,values_from=cell)

  d<-tibble(term=names(labels)) |>
    left_join(d,by="term")

  obs<-tibble(
    term=c("Observations (CBGs)","Residential population of origin CBGs"),
    all_origins=scales::comma(c(
      stats::nobs(models$all_origins),
      sum(rum_results$data$cbg_annual$cbg_population)
    ),accuracy=1),
    florida_origins=scales::comma(c(
      stats::nobs(models$florida_origins),
      rum_results$tables$florida_coverage$represented_population
    ),accuracy=1),
    waterfront_parks=scales::comma(c(
      stats::nobs(models$waterfront_parks),
      rum_results$tables$waterfront_coverage$represented_population
    ),accuracy=1)
  )

  d<-bind_rows(d,obs) |>
    mutate(term=coalesce(unname(labels[term]),term)) |>
    rename(Characteristic=term) |>
    gt::gt() |>
    gt::cols_label(
      all_origins="All origins",
      florida_origins="Florida origins",
      waterfront_parks="Waterfront parks only"
    ) |>
    gt::sub_missing(missing_text="") |>
    gt::cols_align("right",columns=-Characteristic) |>
    project_table(
      title="Annual trip-frequency models",
      note=paste(
        "Dependent variable: calibrated annual visitor-days per CBG to the parks in each specification.",
        "PPML with log CBG population as an offset and heteroskedasticity-robust standard errors.",
        "Each model uses the monetary inclusive value from its corresponding destination-choice specification.",
        "Origins are restricted to CBGs with at least one observed visitor-day in the corresponding park system;",
        "the waterfront model counts visits only to marine waterfront parks.",
        "Population includes nonvisiting residents within represented CBGs, so per-capita demand combines",
        "participation and visit frequency without estimating these margins separately.",
        "* p < 0.05; ** p < 0.01; *** p < 0.001."
      )
    )

  print(d)
})

local({ # Appendix - Estimation sample sensitivity of destination choice
  models<-list(
    all_origins=rum_results$models$site_joint,
    florida_origins=rum_results$models$florida$site_joint,
    waterfront_parks=rum_results$models$waterfront$site_joint
  )
  joint_p<-c(all_origins=rum_results$tables$progression_joint_p[["Full model"]],
             florida_origins=rum_results$tables$florida_joint_p,
             waterfront_parks=rum_results$tables$waterfront_joint_p)
  coverage<-list(
    all_origins=rum_results$tables$population_coverage,
    florida_origins=rum_results$tables$florida_coverage,
    waterfront_parks=rum_results$tables$waterfront_coverage
  )

  labels<-c(
    travel_cost_dollars="Round-trip travel cost ($)",
    mangrove_presence="Mangroves present",
    log_mangrove_ha="Log(1 + mangrove ha)",
    log_beach_ha="Log(1 + beach ha)",
    tree_canopy_pct="Tree canopy (%)",
    impervious_pct="Impervious cover (%)",
    log_park_area="Log(park ha)",
    sports_facilities="Sports facilities present",
    marine_waterfront="Marine waterfront"
  )

  fmt<-function(x) {
    ifelse(abs(x)<.01 & x!=0,sprintf("%.5f",x),
           ifelse(abs(x)<.1 & x!=0,sprintf("%.4f",x),sprintf("%.3f",x)))
  }

  d<-purrr::imap_dfr(models,\(fit,model) {
    ct<-fixest::coeftable(fit)
    tibble(
      term=rownames(ct),
      estimate=as.numeric(ct[,1]),
      se=as.numeric(ct[,2]),
      p_value=as.numeric(ct[,4]),
      model=model
    )
  }) |>
    mutate(
      stars=case_when(
        p_value<.001~"***",
        p_value<.01~"**",
        p_value<.05~"*",
        TRUE~""
      ),
      cell=paste0(fmt(estimate),stars," (",fmt(se),")")
    ) |>
    dplyr::select(term,model,cell) |>
    pivot_wider(names_from=model,values_from=cell)

  d<-tibble(term=names(labels)) |>
    left_join(d,by="term") |>
    mutate(waterfront_parks=if_else(term=="marine_waterfront","Not applicable",waterfront_parks))

  obs<-tibble(term=c("Mangrove p-value","Observations (CBG–park pairs)","Origin CBGs","Parks in choice sets"))
  for(model in names(models)) {
    p<-joint_p[[model]]
    obs[[model]]<-c(
      if(is.na(p)) "Unavailable" else if(p<.001) "<0.001" else sprintf("%.3f",p),
      scales::comma(stats::nobs(models[[model]]),accuracy=1),
      scales::comma(coverage[[model]]$origin_cbgs,accuracy=1),
      scales::comma(coverage[[model]]$represented_parks,accuracy=1)
    )
  }

  d<-bind_rows(d,obs) |>
    mutate(term=coalesce(unname(labels[term]),term)) |>
    rename(Characteristic=term) |>
    gt::gt() |>
    gt::cols_label(
      all_origins="All origins",florida_origins="Florida origins",
      waterfront_parks="Waterfront parks only"
    ) |>
    gt::sub_missing(missing_text="") |>
    gt::cols_align("right",columns=-Characteristic) |>
    project_table(
      title="Sensitivity of destination choice to estimation sample",
      note=paste(
        "All models include mangrove presence and log extent, use PPML with origin CBG fixed effects and standard errors clustered by origin CBG and park.",
        "The Florida model restricts origins to Florida CBGs.",
        "The waterfront model restricts alternatives to marine waterfront parks and retains origins with at least one observed visitor-day at a waterfront park in the estimation sample.",
        "The marine waterfront indicator is omitted from the restricted model because it is constant.",
        "Parks in choice sets counts distinct destinations represented in the estimation data, including unvisited alternatives.",
        "The mangrove p-value is from a joint Wald test that both mangrove coefficients equal zero.",
        "AIC is not compared across different samples. * p < 0.05; ** p < 0.01; *** p < 0.001."
      )
    )

  print(d)
})

local({ # Appendix - Frequency model fit
  d<-rum_results$data$cbg_annual |>
    mutate(accessibility_decile=ntile(monetary_iv_joint,10)) |>
    group_by(accessibility_decile) |>
    summarise(
      Observed=sum(calibrated_visitor_days)/sum(cbg_population),
      Predicted=sum(predicted_visits_joint)/sum(cbg_population),
      .groups="drop"
    ) |>
    pivot_longer(c(Observed,Predicted),names_to="series",values_to="rate") |>
    ggplot(aes(accessibility_decile,rate,linetype=series)) +
    geom_line() + geom_point() +
    scale_x_continuous(breaks=1:10) +
    labs(title="Annual visitation and recreation accessibility",
         subtitle="Population-weighted visitor-day rates by monetary-accessibility decile",
         x="Accessibility decile (presence + extent model)",
         y="Annual visitor-days per resident",linetype=NULL) +
    theme_minimal(base_size=11) +
    theme(plot.title=element_text(face="bold",size=12),legend.position="bottom")
  print(d)
})


local({ # Appendix - Welfare decomposition of mangrove restoration

  d<-rum_results$tables$site_responses |>
    filter(
      calibrated_site_visitor_days>0,
      is.finite(linked_annual_dollars_1ha)
    ) |>
    arrange(
      desc(abs(linked_annual_dollars_1ha)),
      FEATUREID
    ) |>
    slice_head(n=10) |>
    mutate(
      site_label=paste0(
        stringr::str_to_title(site_name)," (",
        scales::comma(calibrated_site_visitor_days,accuracy=1),")"
      ),
      site=factor(site_label,levels=rev(site_label))
    )

  components<-d |>
    dplyr::select(
      site,direct_welfare,
      substitution_welfare,frequency_adjustment
    ) |>
    pivot_longer(
      c(
        direct_welfare,
        substitution_welfare,
        frequency_adjustment
      ),
      names_to="component",values_to="value"
    ) |>
    mutate(
      component=factor(
        component,
        levels=c(
          "direct_welfare",
          "substitution_welfare",
          "frequency_adjustment"
        ),
        labels=c(
          "Direct destination effect",
          "Destination substitution",
          "Trip-frequency adjustment"
        )
      )
    )

  caption<-paste(
    "The ten feasible visited parks with the largest absolute annual welfare changes are shown.",
    "Direct effect holds baseline destination choices fixed.",
    "Substitution measures welfare recovered through destination adjustment.",
    "The trip-frequency adjustment accounts for changes in total recreation demand.",
    "All components use model-predicted calibrated visitor-days.",
    "Parentheses show observed baseline calibrated visitor-days at each park.",
    "Black points show net annual welfare.",
    "Point estimates; no confidence intervals shown."
  )

  p<-ggplot() +
    geom_vline(
      xintercept=0,
      linetype="dashed",color="grey60"
    ) +
    geom_col(
      data=components,
      aes(x=value,y=site,fill=component),
      orientation="y",width=.7
    ) +
    geom_point(
      data=d,
      aes(x=net_welfare,y=site),
      size=2.6,color="black"
    ) +
    scale_fill_manual(
      values=c(
        "Direct destination effect"="#B46B55",
        "Destination substitution"="#399980",
        "Trip-frequency adjustment"="#769BB7"
      )
    ) +
    scale_x_continuous(
      labels=scales::label_dollar(
        accuracy=.01,
        scale_cut=scales::cut_short_scale()
      )
    ) +
    labs(
      title="Welfare decomposition of mangrove restoration",
      subtitle="One additional hectare at each park; black points indicate net annual welfare",
      x="Annual welfare change ($)",
      y=NULL,fill=NULL,
      caption=caption
    ) +
    theme_minimal(base_size=11) +
    theme(
      plot.title=element_text(face="bold",size=12),
      panel.grid.minor=element_blank(),
      legend.position="bottom",
      plot.caption.position="plot",
      plot.caption=element_text(hjust=0)
    )

  if(requireNamespace("ggtext",quietly=TRUE)) {
    p<-p+theme(
      plot.caption=ggtext::element_textbox_simple(
        size=9,hjust=0,halign=0,
        width=grid::unit(1,"npc")
      )
    )
  } else {
    p<-p+labs(caption=stringr::str_wrap(caption,width=115))
  }

  print(p)
})

local({ # Appendix - Comparative visitation regression table
  labels<-c(
    "(Intercept)"="Intercept",
    travel_cost_dollars="Round-trip travel cost ($)",
    mangrove_presence="Mangroves present",
    log_mangrove_ha="Log(1 + mangrove ha)",
    log_beach_ha="Log(1 + beach ha)",
    tree_canopy_pct="Tree canopy (%)",
    impervious_pct="Impervious cover (%)",
    log_park_area="Log(park ha)",
    sports_facilities="Sports facilities present",
    marine_waterfront="Marine waterfront"
  )
  fmt<-function(x) {
    ifelse(abs(x)<.01 & x!=0,sprintf("%.5f",x),
           ifelse(abs(x)<.1 & x!=0,sprintf("%.4f",x),sprintf("%.3f",x)))
  }
  fits<-visitation_comparison$models
  coefficients<-purrr::imap_dfr(fits,\(fit,model) {
      ct<-fixest::coeftable(fit)
      tibble(
        term=rownames(ct),
        estimate=as.numeric(ct[,1]),
        se=as.numeric(ct[,2]),
        p_value=as.numeric(ct[,4]),
        model=model
      )
    }) |>
      mutate(
        stars=case_when(
          p_value<.001~"***",
          p_value<.01~"**",
          p_value<.05~"*",
          TRUE~""
        ),
        cell=paste0(fmt(estimate),stars," (",fmt(se),")")
      ) |>
      select(term,model,cell) |>
      pivot_wider(names_from=model,values_from=cell)
    rows<-names(labels)
    rows<-rows[rows %in% coefficients$term]
    obs<-tibble(term=c("Origin CBG fixed effects","Observations","Mangrove p-value"))
    for (model in names(fits)) {
      p<-visitation_comparison$joint_p[[model]]
      obs[[model]]<-c(
        if (model=="rum") "Yes" else "No",
        scales::comma(stats::nobs(fits[[model]]),accuracy=1),
        if(is.na(p)) "Unavailable" else if(p<.001) "<0.001" else sprintf("%.3f",p)
      )
    }
  d<-tibble(term=rows) |>
      left_join(coefficients,by="term") |>
      bind_rows(obs) |>
      mutate(
        Characteristic=coalesce(unname(labels[term]),term)
      ) |>
      select(Characteristic,rum,device,calibrated,social,grid) |>
    gt::gt() |>
    gt::cols_label(
      rum="Mobile RUM",
      device="Mobile PPML",
      calibrated="Calibrated mobile PPML",
      social="Social media PPML (parks)",
      grid="Social media PPML (grid)"
    ) |>
    gt::sub_missing(missing_text="") |>
    gt::cols_align("right",columns=-Characteristic) |>
    project_table(
      title="Comparative models of park and landscape visitation",
      note=paste(
        "Mobile data: 2024. Social media: 2012–2017 annual-average Flickr and Twitter user-days,",
        "normalized separately and combined with equal platform weights.",
        "All models use PPML with mangrove presence and log extent. RUM observations are CBG–park pairs, with standard errors clustered",
        "by CBG and park; aggregate models use park or hexagon observations and heteroskedasticity-robust",
        "standard errors. Grid sports facilities indicate overlap with a park containing sports facilities;",
        "grid waterfront indicates shoreline intersecting or no more than 5 m from the cell. Equal grid cell area is",
        "absorbed by the intercept. Blank cells indicate omitted or dropped terms.",
        "The mangrove p-value is from a joint Wald test that both coefficients equal zero;",
        "it is unavailable if either mangrove coefficient is unidentified.",
        "* p < 0.05; ** p < 0.01; *** p < 0.001."
      )
    )
  print(d)
})


# Robustness of regression results ---------------------------------------
local({ # Appendix - Mangrove functional-form comparison
  r<-rum_results$robustness
  stopifnot(nrow(r$welfare)==7L,"mangrove_p" %in% names(r$welfare))

  fmt<-function(x) {
    ifelse(abs(x)<.01 & x!=0,sprintf("%.5f",x),
           ifelse(abs(x)<.1 & x!=0,sprintf("%.4f",x),sprintf("%.3f",x)))
  }

  coefficients<-r$coefficients |>
    filter(term %in% c("travel_cost_dollars","mangrove_presence",
                       "log_mangrove_ha","mangrove_ha","mangrove_share")) |>
    mutate(
      stars=case_when(
        p_value<.001~"***",p_value<.01~"**",p_value<.05~"*",TRUE~""
      ),
      cell=paste0(fmt(estimate),stars," (",fmt(se),")"),
      term=case_when(
        term=="travel_cost_dollars"~"travel_cost",
        term=="mangrove_presence"~"presence",
        TRUE~"extent"
      )
    ) |>
    dplyr::select(calibration,specification,term,cell) |>
    pivot_wider(names_from=term,values_from=cell)

  d<-r$welfare |>
    left_join(coefficients,by=c("calibration","specification")) |>
    mutate(mangrove_p=case_when(
      is.na(mangrove_p)~"Unavailable",
      mangrove_p<.001~"<0.001",
      TRUE~sprintf("%.3f",mangrove_p)
    ))

  d<-d |>
    filter(calibration=="Baseline") |>
    arrange(delta_aic) |>
    dplyr::select(specification,travel_cost,presence,extent,mangrove_p,delta_aic,
                  median_mangrove_welfare_per_visit,median_welfare_per_visit,median_annual_welfare)
  stopifnot(nrow(d)==5L,all(is.finite(d$delta_aic)))

  d<-d |>
    gt::gt() |>
    gt::cols_label(
      specification="Specification",delta_aic="\u0394AIC",
      travel_cost="Travel cost",presence="Mangrove presence",extent="Mangrove extent",
      mangrove_p="Mangrove p-value",
      median_mangrove_welfare_per_visit="Mangrove only, per visitor-day",
      median_welfare_per_visit="Restoration, per visitor-day",
      median_annual_welfare="Restoration, annual"
    ) |>
    gt::tab_spanner(label="Coefficient (SE)",columns=c(travel_cost,presence,extent)) |>
    gt::tab_spanner(label="Median park welfare change ($)",columns=c(
      median_mangrove_welfare_per_visit,median_welfare_per_visit,median_annual_welfare)) |>
    gt::fmt_number(columns=c(median_mangrove_welfare_per_visit,median_welfare_per_visit),decimals=3) |>
    gt::fmt_number(columns=median_annual_welfare,decimals=0,use_seps=TRUE) |>
    gt::fmt_number(columns=delta_aic,decimals=1,use_seps=TRUE) |>
    gt::sub_missing(columns=c(presence,extent),missing_text="") |>
    gt::tab_style(style=gt::cell_text(weight="bold"),
                  locations=gt::cells_body(columns=delta_aic,rows=delta_aic==0)) |>
    gt::cols_align("right",columns=-specification) |>
    project_table(
      title="Mangrove functional-form comparison",
      note=paste0(
        "All destination-choice models use uncalibrated device-day counts, PPML, origin CBG fixed effects, ",
        "the full park covariate set and standard errors clustered by origin CBG and park. Frequency and ",
        "welfare use airport calibration. Extent is log(1 + hectares), hectares, or proportion of park area ",
        "as indicated by the specification. The mangrove p-value is a joint Wald test for the combined model ",
        "and the two-sided coefficient test for single-term models. Delta AIC is relative to the minimum ",
        "working-likelihood AIC on the same sample; the minimum is bold. ",
        "Welfare estimates are medians across ",r$n_parks,
        " independent one-hectare scenarios at visited marine waterfront parks with at least one hectare ",
        "of non-canopy area and at least one hectare of non-mangrove area. This simplified spatial screen ",
        "does not establish ecological restoration suitability. Mangrove-only welfare holds canopy constant; ",
        "restoration converts one hectare of non-canopy area to mature mangrove canopy. Both include ",
        "destination substitution and trip-frequency responses. Per-visitor-day values divide system-wide ",
        "welfare changes by observed calibrated baseline visitor-days at the affected park. ",
        "* p < 0.05; ** p < 0.01; *** p < 0.001."
      )
    )
  print(d)
})

local({ # Appendix - Visitation calibration comparison
  r<-rum_results$robustness
  stopifnot(nrow(r$welfare)==7L,"mangrove_p" %in% names(r$welfare))

  fmt<-function(x) {
    ifelse(abs(x)<.01 & x!=0,sprintf("%.5f",x),
           ifelse(abs(x)<.1 & x!=0,sprintf("%.4f",x),sprintf("%.3f",x)))
  }

  coefficients<-r$coefficients |>
    filter(term %in% c("travel_cost_dollars","mangrove_presence",
                       "log_mangrove_ha","mangrove_ha","mangrove_share")) |>
    mutate(
      stars=case_when(
        p_value<.001~"***",p_value<.01~"**",p_value<.05~"*",TRUE~""
      ),
      cell=paste0(fmt(estimate),stars," (",fmt(se),")"),
      term=case_when(
        term=="travel_cost_dollars"~"travel_cost",
        term=="mangrove_presence"~"presence",
        TRUE~"extent"
      )
    ) |>
    dplyr::select(calibration,specification,term,cell) |>
    pivot_wider(names_from=term,values_from=cell)

  d<-r$welfare |>
    left_join(coefficients,by=c("calibration","specification")) |>
    mutate(mangrove_p=case_when(
      is.na(mangrove_p)~"Unavailable",
      mangrove_p<.001~"<0.001",
      TRUE~sprintf("%.3f",mangrove_p)
    ))

  d<-d |>
    filter(specification=="Presence + extent") |>
    mutate(
      calibration=recode(calibration,"Baseline"="None / Airport",
                         "Airport-weighted"="Airport / Airport","Oleta-weighted"="Oleta / Oleta"),
      visitor_days_millions=annual_visitor_days/1e6
    ) |>
    dplyr::select(calibration,visitor_days_millions,travel_cost,presence,extent,mangrove_p,
                  median_mangrove_welfare_per_visit,median_welfare_per_visit,median_annual_welfare)
  stopifnot(nrow(d)==3L,!anyNA(d$presence),!anyNA(d$extent))

  d<-d |>
    gt::gt() |>
    gt::cols_label(
      calibration="Calibration (choice / frequency)",visitor_days_millions="Annual visitor-days (millions)",
      travel_cost="Travel cost",presence="Mangrove presence",extent="Log mangrove extent",
      mangrove_p="Mangrove p-value",
      median_mangrove_welfare_per_visit="Mangrove only, per visitor-day",
      median_welfare_per_visit="Restoration, per visitor-day",
      median_annual_welfare="Restoration, annual"
    ) |>
    gt::tab_spanner(label="Coefficient (SE)",columns=c(travel_cost,presence,extent)) |>
    gt::tab_spanner(label="Median park welfare change ($)",columns=c(
      median_mangrove_welfare_per_visit,median_welfare_per_visit,median_annual_welfare)) |>
    gt::fmt_number(columns=c(median_mangrove_welfare_per_visit,median_welfare_per_visit),decimals=3) |>
    gt::fmt_number(columns=median_annual_welfare,decimals=0,use_seps=TRUE) |>
    gt::fmt_number(columns=visitor_days_millions,decimals=2) |>
    gt::cols_align("right",columns=-calibration) |>
    project_table(
      title="Sensitivity to visitation calibration",
      note=paste0(
        "All models include mangrove presence and log(1 + hectares). Destination choice uses PPML with ",
        "origin CBG fixed effects, full park covariates and standard errors clustered by origin CBG and park. ",
        "Calibration is shown separately for destination choice and trip frequency; welfare uses the frequency ",
        "calibration. Annual visitor-days refer to the entire modeled park system. The mangrove p-value is ",
        "from a joint Wald test that both coefficients equal zero. ",
        "Welfare estimates are medians across ",r$n_parks,
        " independent one-hectare scenarios at visited marine waterfront parks with at least one hectare ",
        "of non-canopy area and at least one hectare of non-mangrove area. This simplified spatial screen ",
        "does not establish ecological restoration suitability. Mangrove-only welfare holds canopy constant; ",
        "restoration converts one hectare of non-canopy area to mature mangrove canopy. Both include ",
        "destination substitution and trip-frequency responses. Per-visitor-day values divide system-wide ",
        "welfare changes by observed calibrated baseline visitor-days at the affected park. ",
        "* p < 0.05; ** p < 0.01; *** p < 0.001."
      )
    )
  print(d)
})

# Travel stats viewer -----------------------------------------------------------
cdf_df<-dfst |>
  st_drop_geometry() |>
  mutate(FEATUREID=as.character(FEATUREID),
         Name=if_else(is.na(Name) | Name=="", "Unnamed site", Name),
         site_label=paste0(Name, " [", FEATUREID, "]"),
         distance_km=as.numeric(distance_m)/1000,
         duration_min=as.numeric(duration_min)) |>
  select(FEATUREID, Name, site_label, distance_km, duration_min) |>
  filter(!is.na(FEATUREID), is.finite(distance_km), is.finite(duration_min))

site_choices<-cdf_df |>
  distinct(FEATUREID, site_label) |>
  arrange(site_label) |>
  select(site_label, FEATUREID) |>
  deframe()


ui<-fluidPage(
  titlePanel("CDF viewer by site"),
  sidebarLayout(
    sidebarPanel(
      selectizeInput("features", "Select site(s)", choices=site_choices, selected=head(site_choices, 1),
                     multiple=TRUE, options=list(placeholder="Search by name or FEATUREID", maxItems=20)),
      checkboxInput("overlay", "Overlay selected sites", value=TRUE),
      checkboxInput("log_x", "Log-scale x-axis", value=FALSE),
      sliderInput("min_n", "Minimum observations per site", min=1, max=1000, value=20, step=1)
    ),
    mainPanel(tabsetPanel(
      tabPanel("Distance CDF", plotOutput("distance_plot", height="700px")),
      tabPanel("Duration CDF", plotOutput("duration_plot", height="700px")),
      tabPanel("Site summary", tableOutput("summary_table"))
    ))
  )
)

server<-function(input, output, session) {
  
  filtered_df<-reactive({
    req(input$features)
    cdf_df |> filter(FEATUREID %in% input$features) |> group_by(FEATUREID) |> filter(n() >= input$min_n) |> ungroup()
  })
  
  make_cdf_plot<-function(df, var, x_lab) {
    p<-ggplot(df, aes(x=.data[[var]], color=site_label)) +
      stat_ecdf(linewidth=0.8) + labs(x=x_lab, y="Cumulative proportion", color="Site") + theme_bw()
    if(!input$overlay) p<-p + facet_wrap(~site_label, scales="free_x") + theme(legend.position="none")
    if(input$log_x) p<-p + scale_x_log10()
    p
  }
  
  output$distance_plot<-renderPlot({
    make_cdf_plot(filtered_df() |> filter(distance_km > 0), "distance_km", "Distance (km)")
  })
  
  output$duration_plot<-renderPlot({
    make_cdf_plot(filtered_df() |> filter(duration_min > 0), "duration_min", "Duration (minutes)")
  })
  
  output$summary_table<-renderTable({
    filtered_df() |>
      group_by(FEATUREID, Name, site_label) |>
      summarise(n=n(),
                distance_p25_km=quantile(distance_km, 0.25, na.rm=TRUE),
                distance_median_km=median(distance_km, na.rm=TRUE),
                distance_p75_km=quantile(distance_km, 0.75, na.rm=TRUE),
                duration_p25=quantile(duration_min, 0.25, na.rm=TRUE),
                duration_median=median(duration_min, na.rm=TRUE),
                duration_p75=quantile(duration_min, 0.75, na.rm=TRUE),
                .groups="drop") |>
      arrange(site_label)
  })
}

shinyApp(ui, server)

