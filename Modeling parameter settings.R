# Functions --------------------------------------------------------------
`%ni%`<- Negate(`%in%`) # Useful function

project_weighted_quantile<-function(x,w,probs=.5) {
  stopifnot(length(x)==length(w),all(is.finite(probs)),all(probs>=0 & probs<=1))
  keep<-is.finite(x) & is.finite(w) & w>0
  if(!any(keep)) return(rep(NA_real_,length(probs)))
  x<-x[keep]
  w<-w[keep]
  i<-order(x)
  x<-x[i]
  cumulative<-cumsum(w[i])
  cumulative<-cumulative/tail(cumulative,1)
  vapply(probs,function(prob) x[which(cumulative>=prob)[1L]],numeric(1))
}


# Global settings --------------------------------------------------------
options(scipen = 999) # Prevent scientific notation
set.seed(1)


# Modeling parameters ----------------------------------------------------


# General formatting -----------------------------------------------------
project_colors<-c(
  charcoal="#222222", gray="#858585", light_gray="#D9D9D9",
  mangrove="#007A59", canopy="#E69F00", mobile="#0072B2",
  survey="#D55E00", light_blue="#56B4E9", social="#009E73",
  grid="#CC79A7", white="#FFFFFF"
)

project_table <- function(x, title = NULL, note = NULL) {

  x <- x |>
    gt::tab_options(
      table.font.names = c("Arial", "Helvetica", "sans-serif"),
      table.font.size = gt::px(14),
      heading.align = "left",
      table.border.top.style = "solid",
      table.border.top.width = gt::px(2),
      table.border.bottom.style = "solid",
      table.border.bottom.width = gt::px(2),
      column_labels.border.bottom.style = "solid",
      column_labels.border.bottom.width = gt::px(1.5),
      data_row.padding = gt::px(8)
    )

  if (!is.null(title)) {
    x <- x |>
      gt::tab_header(title = title) |>
      gt::tab_style(
        style = gt::cell_text(weight = "bold"),
        locations = gt::cells_title(groups = "title")
      )
  }

  if (!is.null(note)) {
    x <- x |>
      gt::tab_source_note(
        gt::md(paste0("*Note:* ", note))
      )
  }

  x
}

project_figure<-function(void=FALSE) {
  base<-if(void) ggplot2::theme_void(base_size=11,base_family="Arial") else
    ggplot2::theme_minimal(base_size=11,base_family="Arial")
  base+ggplot2::theme(
    plot.title=ggplot2::element_text(face="bold",size=12,hjust=0),
    plot.subtitle=ggplot2::element_blank(),
    axis.title=if(void) ggplot2::element_blank() else
      ggplot2::element_text(size=11,color=project_colors[["charcoal"]]),
    axis.text=if(void) ggplot2::element_blank() else
      ggplot2::element_text(size=10,color=project_colors[["charcoal"]]),
    strip.text=ggplot2::element_text(face="bold",size=11),
    legend.position="bottom",
    legend.text=ggplot2::element_text(size=10),
    legend.title=ggplot2::element_text(size=10),
    plot.caption.position="plot",
    plot.caption=if(requireNamespace("ggtext",quietly=TRUE))
      ggtext::element_textbox_simple(size=9,hjust=0,halign=0,
                                     width=grid::unit(1,"npc")) else
      ggplot2::element_text(hjust=0,size=9),
    plot.background=ggplot2::element_rect(fill="white",color=NA),
    panel.background=ggplot2::element_rect(fill="white",color=NA),
    panel.grid.minor=ggplot2::element_blank(),
    panel.grid.major=if(void) ggplot2::element_blank() else
      ggplot2::element_line(color="#E5E5E5",linewidth=.35)
  )
}

project_caption<-function(x) {
  if(requireNamespace("ggtext",quietly=TRUE)) x else stringr::str_wrap(x,width=100)
}

project_coefficient<-function(estimate,se,p_value) {
  fmt<-function(x) {
    ifelse(abs(x)<.01 & x!=0,sprintf("%.5f",x),
           ifelse(abs(x)<.1 & x!=0,sprintf("%.4f",x),sprintf("%.3f",x)))
  }
  stars<-ifelse(is.na(p_value),"",ifelse(p_value<.001,"***",
                ifelse(p_value<.01,"**",ifelse(p_value<.05,"*",""))))
  paste0(fmt(estimate),stars," (",fmt(se),")")
}

project_p_value<-function(p) {
  ifelse(is.na(p),"Unavailable",ifelse(p<.001,"<0.001",sprintf("%.3f",p)))
}

# Project labels ---------------------------------------------------------
project_visitation_colors<-c("#7FC8E3","#42A5D5","#1F78B4",
                             "#155A96","#103E73","#08264F")

project_model_labels<-c(
  rum="Mobile-device RUM",
  device="Mobile-device PPML",
  calibrated="Calibrated mobile-device PPML",
  social="Social media PPML (parks)",
  grid="Social media PPML (grid)"
)

project_model_colors<-setNames(
  unname(project_colors[c("charcoal","mobile","light_blue","social","grid")]),
  names(project_model_labels)
)

project_regression_labels<-c(
  travel_cost_dollars="Round-trip travel cost ($)",
  mangrove_presence="Mangrove presence",
  log_mangrove_ha="Log(1 + mangrove area in ha)",
  log_beach_ha="Log(1 + beach area in ha)",
  tree_canopy_pct="Tree canopy cover (%)",
  impervious_pct="Impervious cover (%)",
  log_park_area="Log(park area in ha)",
  sports_facilities="Sports facilities present",
  marine_waterfront="Marine waterfront"
)

project_frequency_labels<-c(
  monetary_iv_joint="Monetary inclusive value ($)",
  log_income="Log median household income",
  "(Intercept)"="Intercept"
)
