import html
import logging
import math
import os
import re

import numpy as np
import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from dotenv import load_dotenv

from src import negotiation, registry, reports, users
from src.cross_source import PORTAL_NAMES
from src.database import db_manager
from src.unit_types import UNIT_TYPE_FAMILIES

load_dotenv()

logger = logging.getLogger(__name__)

# Free map tiles from Carto, drawn with MapLibre: no token needed
MAP_STYLE = "carto-positron"

# What a shared link may say in its query string, as ?cidade=...&negocio=...
CITY_PARAMS = {"sao-paulo": "São Paulo", "rio-de-janeiro": "Rio de Janeiro"}
BUSINESS_PARAMS = {"comprar": "SALE", "alugar": "RENTAL"}

# Filters a shared link may carry, as words people can read in the address
UNIT_TYPE_PARAMS = {"apartamentos": "Apartamentos", "casas": "Casas"}
GREEN_DENSITY_PARAMS = {
    "urbano": "Pouco Verde",
    "balanceado": "Moderadamente Verde",
    "arborizado": "Bastante Verde",
}
# Link word -> the lowest negotiation level shown
NEGOTIATION_PARAMS = {"medio": negotiation.MEDIUM, "alto": negotiation.HIGH}
NEGOTIATION_CHOICES = {
    None: "Qualquer",
    negotiation.MEDIUM: "Médio ou alto",
    negotiation.HIGH: "Alto",
}
MOVEMENT_PARAMS = {
    "muito-calmo": "Muito Calmo",
    "calmo": "Calmo",
    "movimentado": "Movimentado",
    "agitado": "Agitado",
}


def link_choices(name, options, names=None):
    """
    The choices a link gives for a filter, keeping only valid ones. With
    `names`, the link uses those words for the options (word -> option).
    """
    values = st.query_params.get_all(name)
    if names:
        values = [names[v] for v in values if v in names]
    return [v for v in values if v in list(options)]


def link_number(name, low, high, default):
    """A number a link gives for a filter, kept within the slider's range."""
    try:
        return min(max(type(default)(float(st.query_params[name])), low), high)
    except (KeyError, ValueError):
        return default


def words_for(options, names):
    """The link words for the chosen options."""
    return [word for word, option in names.items() if option in options]


# ---- Signed-in users ------------------------------------------------------------

def auth_configured():
    """Whether Google sign-in is set up in the app's secrets ([auth] and [auth.google])"""
    try:
        return "auth" in st.secrets and "google" in st.secrets["auth"]
    except Exception:  # no secrets file at all
        return False


def current_user():
    """
    The signed-in user as {user_id, email, name}, or None. The first time in
    a session, records them and loads what they keep into the session.
    """
    if not auth_configured() or not st.user.is_logged_in:
        return None
    user = {
        "user_id": st.user.get("sub"),
        "email": st.user.get("email"),
        "name": st.user.get("name"),
    }
    if not user["user_id"] or not user["email"]:
        return None
    if st.session_state.get("user_id") != user["user_id"]:
        with db_manager.get_transaction() as conn:
            users.remember_user(conn, **user)
            st.session_state.user_marks = users.marks(conn, user["user_id"])
            st.session_state.user_seen = users.seen(conn, user["user_id"])
            st.session_state.user_searches = users.saved_searches(conn, user["user_id"])
        st.session_state.user_id = user["user_id"]
    return user


def mark_listing(listing_id, mark):
    """Save or hide a listing for the signed-in user, or clear it with None"""
    user_id = st.session_state.get("user_id")
    if not user_id:
        return
    with db_manager.get_transaction() as conn:
        users.set_mark(conn, user_id, listing_id, mark)
    if mark is None:
        st.session_state.user_marks.pop(listing_id, None)
    else:
        st.session_state.user_marks[listing_id] = mark


def note_seen(listing_id):
    """Remember that the signed-in user opened this listing"""
    user_id = st.session_state.get("user_id")
    if not user_id or listing_id in st.session_state.user_seen:
        return
    with db_manager.get_transaction() as conn:
        users.record_seen(conn, user_id, listing_id)
    st.session_state.user_seen.add(listing_id)


def search_link(params):
    """The app's relative link for a saved search's parameters"""
    from urllib.parse import urlencode
    return "?" + urlencode(params, doseq=True)


# Listing cards beside the map: how many, and the height of their scroll box
MAX_CARDS = 30
CARDS_HEIGHT = 820
# Reports one visitor can send in a session
MAX_REPORTS_PER_SESSION = 5


# Expire the cache so the app picks up each ETL run. Without a TTL it kept
# serving listings until the app restarted, long after they were deleted.
@st.cache_data(show_spinner=False, ttl="6h")
def get_listings(business_type, city):
    """
    Get listings with optimized database access
    """
    with db_manager.get_connection() as conn:
        listings = pd.read_sql(
            """
            -- Median R$/m² of every active listing of the same kind (home or
            -- apartment) in the neighbourhood, not only the ones shown
            WITH medians AS (
                SELECT
                    neighborhood,
                    unit_type = ANY(%(homes)s) AS is_home,
                    percentile_cont(0.5) WITHIN GROUP (ORDER BY price_per_area)
                        AS neighborhood_median_price_per_area
                FROM fact_listings
                WHERE is_active
                AND business_type = %(business_type)s
                AND city = %(city)s
                -- A home on two portals counts once
                AND duplicate_of IS NULL
                GROUP BY 1, 2
            ),
            -- The same home on another portal, for a second link on the card.
            -- Read once from the few rows with a twin (a partial index), not
            -- looked up per listing
            twins AS (
                SELECT DISTINCT ON (duplicate_of) duplicate_of, url AS twin_url,
                    source AS twin_source, price AS twin_price
                FROM fact_listings
                WHERE duplicate_of IS NOT NULL AND is_active
                ORDER BY duplicate_of, price
            ),
            -- The highest price each listing was seen at, for those whose
            -- price has changed (see the negotiation filter)
            price_history AS (
                SELECT listing_id, max(price) AS highest_price
                FROM fact_listing_prices
                GROUP BY listing_id
                HAVING count(*) > 1
            )
            SELECT
                l.listing_id, l.city, l.neighborhood, l.location_type, l.unit_type,
                l.bedrooms, l.total_area_m2, l.price, l.condo_fee, l.price_per_area,
                l.green_density_grouped, l.n_nearby_bus_lanes_grouped, l.is_remodeled,
                l.latitude, l.longitude, l.link, l.url, l.photo_url, l.source,
                l.street_address, l.street_number, l.street_number_is_estimated, l.zip_code,
                m.neighborhood_median_price_per_area, tw.twin_url, tw.twin_source,
                tw.twin_price, l.listing_date, l.first_seen_at, l.n_ads, l.highest_ad_price,
                ph.highest_price, r.gap_pct AS registry_gap_pct, r.level AS registry_level
            FROM fact_listings l
            LEFT JOIN medians m
                ON m.neighborhood = l.neighborhood
                AND m.is_home = (l.unit_type = ANY(%(homes)s))
            LEFT JOIN twins tw ON tw.duplicate_of = l.listing_id
            LEFT JOIN price_history ph ON ph.listing_id = l.listing_id
            LEFT JOIN fact_listing_registry r ON r.listing_id = l.listing_id
            WHERE l.price_per_area_in_first_quartile = True
            AND l.is_active
            -- Ads without a price, or priced far from their neighbours,
            -- are not deals (see transform.flag_price_outliers)
            AND l.price > 0
            AND NOT l.is_price_outlier
            AND l.business_type = %(business_type)s
            AND l.city = %(city)s
            -- A listing also held from another portal shows as that one,
            -- while that one is online
            AND NOT EXISTS (
                SELECT 1 FROM fact_listings d
                WHERE d.listing_id = l.duplicate_of AND d.is_active
            )
            -- Listings a report showed to be fraud or wrong stay hidden
            AND NOT EXISTS (
                SELECT 1 FROM listing_reports r
                WHERE r.listing_id = l.listing_id AND r.status = 'confirmed'
            )
            AND l.unit_type not in ('BUILDING', 'BUSINESS', 'COMMERCIAL_BUILDING', 'COMMERCIAL_PROPERTY', 'FARM', 'RESIDENTIAL_ALLOTMENT_LAND', 'OFFICE', 'SHED_DEPOSIT_WAREHOUSE')
            """,
            con=conn,
            index_col="listing_id",
            params={
                "business_type": business_type,
                "city": city,
                "homes": list(UNIT_TYPE_FAMILIES["HOME"]),
            },
        )
    # How far below its neighbourhood's median R$/m² each listing is, in %
    listings["below_median_pct"] = (
        (1 - listings["price_per_area"] / listings["neighborhood_median_price_per_area"]) * 100
    ).round()

    # How much room each seems to leave for negotiation
    listings = listings.join(negotiation.assess(listings, business_type))

    logger.info(f"Found {len(listings)} listings for {city} and {business_type} business type")

    return listings



# The map's colours run from blue to red over this range of the city's price
# per m²; the few listings beyond it take the end colours, so they do not
# squeeze everyone else into the middle of the scale
COLOUR_PERCENTILES = (1, 99)


@st.cache_data(show_spinner=False, ttl="6h")
def get_registry_insights(listing_ids, business_type, city):
    """
    What São Paulo's registered sales say about these listings (see
    src/registry.py), for their cards. Empty elsewhere, or if the registry
    cannot be read: the cards then show without it.
    """
    if city != registry.CITY or not listing_ids:
        return {}
    listings = get_listings(business_type, city).loc[list(listing_ids)]
    try:
        with db_manager.get_connection() as conn:
            buildings, stretches, factors = registry.fetch(conn, registry.listing_keys(listings))
    except Exception:
        logger.exception("Could not read the registered sales")
        return {}
    return registry.insights(listings, buildings, stretches, factors, business_type == "SALE")


def colour_range(prices_per_area):
    """The price per m² at the blue and red ends of the map's colour scale"""
    values = np.asarray(prices_per_area, dtype=float)
    values = values[np.isfinite(values) & (values > 0)]
    if values.size == 0:
        return 0.0, 1.0
    low, high = np.percentile(values, COLOUR_PERCENTILES)
    return float(low), float(max(high, low + 1))


class App:
    """
    Visualizer class that takes care of the visualization of the app.
    """

    def __init__(self):
        self.city = None
        self.data = pd.DataFrame()
        self.filtered_data = pd.DataFrame()
        self.city_price_per_area_distribution = []
        self._engine = db_manager.get_engine()

    def create_login_modal(self):
        # A link that names the city and the business type skips the welcome
        if "business_type" not in st.session_state and "city" not in st.session_state:
            city = CITY_PARAMS.get(st.query_params.get("cidade"))
            business_type = BUSINESS_PARAMS.get(st.query_params.get("negocio"))
            if city and business_type:
                st.session_state.city = city
                st.session_state.business_type = business_type
        if "business_type" not in st.session_state and "city" not in st.session_state:

            @st.dialog("🎉 Bem-vindo(a) ao Buskasa!", width="small")
            def welcome():
                st.write(
                    """
                        Aqui, você encontra o lar ideal com os critérios que realmente importam! 🏡🌿

                        🔍 Destaques que vão facilitar sua busca:

                        - Custo-benefício otimizado: a gente já seleciona os melhores anúncios pra você.
                        - Silêncio no entorno: veja quão tranquilo é o ambiente ao redor.
                        - Mais verde: filtre por áreas com mais natureza e qualidade de vida.
                        - Sem fraudes: bloqueamos anúncios suspeitos pra você não perder tempo.

                        O que você procura? 🚀
                        """
                )
                col1, col2, col3, col4 = st.columns(
                    [0.25, 0.25, 0.25, 0.25], gap="small"
                )
                if "business_type" not in st.session_state:
                    st.session_state.business_type = None
                if "city" not in st.session_state:
                    st.session_state.city = None

                city = st.selectbox(
                    "Cidade",
                    options=["São Paulo", "Rio de Janeiro"],
                    key="city_modal",
                    index=0,
                )

                with col2:
                    if st.button("Comprar", type="primary"):
                        choose(city, "SALE")
                with col3:
                    if st.button("Alugar", type="primary"):
                        choose(city, "RENTAL")

            def choose(city, business_type):
                st.session_state.city = city
                st.session_state.business_type = business_type
                # Keep the choice in the address, so the page can be shared
                st.query_params["cidade"] = {v: k for k, v in CITY_PARAMS.items()}[city]
                st.query_params["negocio"] = {v: k for k, v in BUSINESS_PARAMS.items()}[business_type]
                st.rerun()

            welcome()

    def get_listings(self):
        """
        Read house listings from db table
        Returns:

        """
        self.data = get_listings(
            st.session_state.business_type, st.session_state.city
        )

    def create_price_per_area_distribution_histogram(self):
        fig = go.Figure()
        _, bins = np.histogram(self.city_price_per_area_distribution, bins="auto")

        fig.add_trace(
            go.Histogram(
                x=self.city_price_per_area_distribution,
                xbins={"size": bins[1] - bins[0]},
                marker={
                    "colorscale": "Jet",
                    "color": bins,
                    "cmin": bins.min(),
                    "cmax": bins.max(),
                },
                hoverinfo="skip",
            )
        )

        fig.update_yaxes(showgrid=False, visible=False, showticklabels=False)
        fig.update_layout(
            margin=dict(l=0, r=0, t=0, b=0),
            plot_bgcolor="rgba(0,0,0,0)",
            paper_bgcolor="rgba(0,0,0,0)",
            height=150,
            dragmode=False,
            hovermode=False,
            uirevision="constant",
        )
        with st.container(height=150, border=False):

            st.plotly_chart(
                fig,
                config={"displayModeBar": False, "responsive": False},
            )

        return

    def create_side_bar_with_filters(self):
        # Create sidebar logo
        st.logo(
            os.path.join("assets", "Buskasa.png"),
        )

        with st.sidebar:
            self.create_account_section()

            self.filtered_data = self.data.copy()

            # What the filters say, for the link (only those that filter)
            link = {}
            with st.form("listing_filters"):
                st.header("Filtros")
                with st.expander(
                    "Localização", expanded=False, icon=":material/location_on:"
                ):

                    self.city_price_per_area_distribution = [
                        *self.data["price_per_area"]
                    ]
                    st.divider()

                    # Create neighborhood filter
                    st.markdown("Bairro")
                    neighborhood_options = sorted(self.data["neighborhood"].unique())
                    neighborhood = st.multiselect(
                        "Bairro",
                        options=neighborhood_options,
                        default=link_choices("bairro", neighborhood_options),
                        placeholder="Selecione um bairro",
                        label_visibility="collapsed",
                    )
                    link["bairro"] = neighborhood

                    st.divider()
                    # Type of street location filter
                    st.markdown("Tipo de Localização")
                    location_type_options = list(self.data["location_type"].dropna().unique())
                    location_type = st.multiselect(
                        "Location Type",
                        options=location_type_options,
                        default=link_choices("local", location_type_options),
                        placeholder="Selecione um tipo de localização",
                        label_visibility="collapsed",
                    )
                    link["local"] = location_type
                with st.expander(
                    "Características do Imóvel", expanded=False, icon=":material/home:"
                ):
                    st.markdown("Tipo de Imóvel")
                    unit_type = st.multiselect(
                        label="Tipo de imóvel",
                        options=["Apartamentos", "Casas"],
                        default=link_choices(
                            "imovel", ["Apartamentos", "Casas"], UNIT_TYPE_PARAMS
                        ),
                        placeholder="Apartamentos e Casas",
                        label_visibility="collapsed",
                    )
                    link["imovel"] = words_for(unit_type, UNIT_TYPE_PARAMS)
                    # Determine the condition based on the selection
                    if unit_type == ["Apartamentos"]:
                        unit_type_filter = self.data["unit_type"].isin(
                            UNIT_TYPE_FAMILIES["APARTMENT"]
                        )
                    elif unit_type == ["Casas"]:
                        unit_type_filter = self.data["unit_type"].isin(
                            UNIT_TYPE_FAMILIES["HOME"]
                        )
                    else:
                        unit_type_filter = True  # Show all rows
                    st.divider()
                    st.markdown("Número de quartos")
                    bedroom_options = sorted(self.data["bedrooms"].dropna().unique())
                    bedrooms_wanted = link_number(
                        "quartos", bedroom_options[0], bedroom_options[-1], float(bedroom_options[0])
                    )
                    number_bedrooms = st.selectbox(
                        "Number of Bedrooms",
                        options=bedroom_options,
                        index=next(
                            (i for i, n in enumerate(bedroom_options) if n >= bedrooms_wanted), 0
                        ),
                        placeholder="Selecione um número de quartos",
                        label_visibility="collapsed",
                        format_func=lambda x: f"{int(x)}+" if x == x else None,
                        key="number_bedrooms",
                    )
                    if number_bedrooms != bedroom_options[0]:
                        link["quartos"] = int(number_bedrooms)
                    st.divider()
                    st.markdown("Área (m²)")
                    area_low = math.floor(self.data["total_area_m2"].min() / 50) * 50
                    area_high = math.ceil(self.data["total_area_m2"].max() / 50) * 50
                    area = st.slider(
                        "Area",
                        min_value=area_low,
                        max_value=area_high,
                        value=(
                            link_number("area_min", area_low, area_high, area_low),
                            link_number("area_max", area_low, area_high, area_high),
                        ),
                        step=50,
                        format="m² %d",
                        label_visibility="collapsed",
                        key="area",
                    )
                    if area[0] != area_low:
                        link["area_min"] = area[0]
                    if area[1] != area_high:
                        link["area_max"] = area[1]
                    st.divider()
                    st.markdown("Preço (R$)")

                    price_step = 100000 if st.session_state.business_type == "SALE" else 1000
                    price_low = math.floor(self.data["price"].min() / price_step) * price_step
                    # Rounded up, so the dearest listing is inside the range
                    # (rentals were rounded down, which hid it)
                    price_high = math.ceil(self.data["price"].max() / price_step) * price_step
                    price = st.slider(
                        "Price",
                        min_value=price_low,
                        max_value=price_high,
                        value=link_number("preco_max", price_low, price_high, price_high),
                        step=price_step,
                        format="R$ %d",
                        label_visibility="collapsed",
                        key="price",
                    )
                    if price != price_high:
                        link["preco_max"] = price
                with st.expander(
                    "Filtros inteligentes",
                    expanded=True,
                    icon=":material/emoji_objects:",
                ):
                    st.markdown("Custo-benefício")

                    self.create_price_per_area_distribution_histogram()

                    ppa_low = math.floor(self.data["price_per_area"].min() / 100) * 100
                    ppa_high = math.ceil(self.data["price_per_area"].max() / 100) * 100
                    price_per_area = st.slider(
                        "Price per Area (R$/m²)",
                        min_value=ppa_low,
                        max_value=ppa_high,
                        step=100 if st.session_state.business_type == "SALE" else 10,
                        value=link_number("m2_max", ppa_low, ppa_high, ppa_high),
                        format="R$/m² %d",
                        label_visibility="collapsed",
                        key="price_per_area",
                    )
                    if price_per_area != ppa_high:
                        link["m2_max"] = price_per_area

                    st.divider()
                    st.markdown("Arborização")
                    green_density_map = {
                        "Pouco Verde": "Urbano",
                        "Moderadamente Verde": "Balanceado",
                        "Bastante Verde": "Arborizado",
                    }
                    green_density = st.multiselect(
                        "Green Density",
                        options=(
                            "Pouco Verde",
                            "Moderadamente Verde",
                            "Bastante Verde",
                        ),
                        format_func=lambda x: green_density_map[x],
                        default=link_choices(
                            "verde", green_density_map, GREEN_DENSITY_PARAMS
                        ),
                        label_visibility="collapsed",
                        key="green_density",
                    )
                    link["verde"] = words_for(green_density, GREEN_DENSITY_PARAMS)

                    st.divider()
                    st.markdown("Movimentação")
                    movement_intensity = st.multiselect(
                        "Green Density",
                        options=["Muito Calmo", "Calmo", "Movimentado", "Agitado"],
                        default=link_choices(
                            "movimento", MOVEMENT_PARAMS.values(), MOVEMENT_PARAMS
                        ),
                        label_visibility="collapsed",
                        key="n_nearby_bus_lanes_grouped",
                    )
                    link["movimento"] = words_for(movement_intensity, MOVEMENT_PARAMS)
                    st.divider()
                    st.markdown("Reformado")
                    is_remodeled = st.checkbox(
                        "Reformado",
                        value=st.query_params.get("reformado") == "sim",
                        key="is_remodeled",
                    )
                    if is_remodeled:
                        link["reformado"] = "sim"
                    if is_remodeled:
                        is_remodeled_filter = self.data["is_remodeled"] == True
                    else:
                        is_remodeled_filter = True

                    st.divider()
                    st.markdown(
                        "Potencial de negociação",
                        help=(
                            "Sinais de que o vendedor pode aceitar menos: tempo anunciado, "
                            "preço que já baixou, o mesmo imóvel em vários anúncios com "
                            "preços diferentes e, em São Paulo, pedido acima das vendas "
                            "registradas no prédio ou no trecho da rua. Cada sinal soma "
                            "pontos; o histórico de preços começou em dezembro de 2026."
                        ),
                    )
                    negotiation_level = st.radio(
                        "Potencial de negociação",
                        options=list(NEGOTIATION_CHOICES),
                        format_func=NEGOTIATION_CHOICES.get,
                        index=list(NEGOTIATION_CHOICES).index(
                            NEGOTIATION_PARAMS.get(st.query_params.get("negociacao"))
                        ),
                        horizontal=True,
                        label_visibility="collapsed",
                        key="negotiation_level",
                    )
                    if negotiation_level:
                        link["negociacao"] = {v: k for k, v in NEGOTIATION_PARAMS.items()}[
                            negotiation_level]

                user = current_user()
                if user:
                    with st.expander(
                        "Meus anúncios", expanded=False, icon=":material/bookmark:"
                    ):
                        only_saved = st.checkbox("Só os salvos", key="only_saved")
                        hide_hidden = st.checkbox(
                            "Esconder os ocultados", value=True, key="hide_hidden"
                        )
                        hide_seen = st.checkbox("Esconder os já vistos", key="hide_seen")

                submit = st.form_submit_button("Filtrar anúncios", type="primary")

            # Filters apply on every run, so a link's filters show at once
            if submit:
                # Keep the filters in the address, so the view can be shared
                st.query_params.from_dict({
                    "cidade": st.query_params.get("cidade", ""),
                    "negocio": st.query_params.get("negocio", ""),
                    **{
                        name: [str(v) for v in value] if isinstance(value, list) else str(value)
                        for name, value in link.items()
                        if value not in ([], None, "")
                    },
                })
            # Only the filters that are set apply: an unset one keeps every
            # listing, those with a blank value included
            data = self.data
            keep = pd.Series(True, index=data.index)
            if neighborhood:
                keep &= data["neighborhood"].isin(neighborhood)
            if location_type:
                keep &= data["location_type"].isin(location_type)
            if number_bedrooms != bedroom_options[0]:
                keep &= data["bedrooms"] >= number_bedrooms
            if price_per_area != ppa_high:
                keep &= data["price_per_area"] <= price_per_area
            if price != price_high:
                keep &= data["price"] <= price
            if area != (area_low, area_high):
                keep &= data["total_area_m2"].between(area[0], area[1])
            if green_density:
                keep &= data["green_density_grouped"].isin(green_density)
            if movement_intensity:
                keep &= data["n_nearby_bus_lanes_grouped"].isin(movement_intensity)
            keep &= unit_type_filter
            keep &= is_remodeled_filter
            if negotiation_level:
                keep &= data["negotiation_points"] >= negotiation.LEVEL_POINTS[negotiation_level]
            # What the signed-in user keeps: personal, so not in the link
            if user:
                user_marks = st.session_state.user_marks
                if only_saved:
                    keep &= data.index.map(lambda i: user_marks.get(i) == users.SAVED)
                elif hide_hidden:
                    keep &= data.index.map(lambda i: user_marks.get(i) != users.HIDDEN)
                if hide_seen:
                    keep &= ~data.index.isin(st.session_state.user_seen)
            self.filtered_data = data.loc[keep]
            n_listings = len(self.filtered_data)
            st.caption(f"{n_listings:,} anúncio{'s' if n_listings != 1 else ''}".replace(",", "."))

    def create_listings_map(self):

        data = self.filtered_data
        if data.empty:
            st.info("Nenhum anúncio com esses filtros.")
            return

        custom_data = np.stack(
            (
                data["link"],
                data["price"],
                data["price_per_area"],
                data["condo_fee"],
                data["total_area_m2"],
                data.index,
            ),
            axis=1,
        )

        hover_template = (
            "<b>%{customdata[0]}</b> <br>"
            + "<b>Preço   </b>               R$%{customdata[1]:,.0f}<br>"
            + "<b>Preço por Área </b> R$/m<sup>2</sup> %{customdata[2]:,.2f} <br>"
            + "<b>Condomínio </b>       R$ %{customdata[3]:,.2f} <br>"
            + "<b>Área útil</b>      %{customdata[4]} m<sup>2</sup> <br>"
            + "<extra></extra>"
        )

        marker_size = 1 / data["price_per_area"]
        colour_low, colour_high = colour_range(self.city_price_per_area_distribution)

        # Initializing Figure
        fig = go.Figure()

        fig.add_trace(
            go.Scattermap(
                lat=data["latitude"],
                lon=data["longitude"],
                mode="markers",
                name="All listings",
                customdata=custom_data,
                hovertemplate=hover_template,
                showlegend=False,
                marker=go.scattermap.Marker(
                    allowoverlap=True,
                    size=marker_size,
                    sizemin=6,
                    symbol="circle",
                    colorscale="Jet",
                    color=(
                        (data["price_per_area"] // 100) * 100
                        # Read from the session: the App is rebuilt on every
                        # rerun, so an attribute would always be unset here
                        if st.session_state.business_type == "SALE"
                        else (data["price_per_area"] // 10) * 10
                    ),
                    cmin=colour_low,
                    cmax=colour_high,
                    opacity=1,
                ),
            )
        )

        fig.update_layout(
            hovermode="closest",
            hoverdistance=30,
            hoverlabel_align="left",
            hoverlabel=dict(font_size=12, font_family="Aptos", bordercolor="silver"),
            autosize=True,
            margin=dict(l=0, r=0, t=0, b=0),
            legend=dict(
                yanchor="top", y=0.99, xanchor="right", x=0.95, bgcolor="White"
            ),
            legend_title_text="Custo-benefício",
            showlegend=True,
            map=dict(
                style=MAP_STYLE,
                bearing=0,
                center=dict(
                    lat=data["latitude"].median(), lon=data["longitude"].median()
                ),
                pitch=0,
                zoom=12.5,
            ),
        )

        # Add a customized legend item with a filled circle
        fig.add_trace(
            go.Scatter(
                x=[None],  # No actual data
                y=[None],  # No actual data
                mode="markers",  # Marker mode to display as circle
                name="Excelente",  # Custom name in legend
                marker=dict(
                    size=10,  # Size of the circle
                    color="blue",  # Fill color of the circle
                    symbol="circle",  # Use 'circle' symbol for a filled circle
                ),
                showlegend=True,
            )
        )

        # Add a customized legend item with a filled circle
        fig.add_trace(
            go.Scatter(
                x=[None],  # No actual data
                y=[None],  # No actual data
                mode="markers",  # Marker mode to display as circle
                name="Ótimo",  # Custom name in legend
                marker=dict(
                    size=10,  # Size of the circle
                    color="green",  # Fill color of the circle
                    symbol="circle",  # Use 'circle' symbol for a filled circle
                ),
                showlegend=True,
            )
        )
        # Add a customized legend item with a filled circle
        fig.add_trace(
            go.Scatter(
                x=[None],  # No actual data
                y=[None],  # No actual data
                mode="markers",  # Marker mode to display as circle
                name="Bom",  # Custom name in legend
                marker=dict(
                    size=10,  # Size of the circle
                    color="red",  # Fill color of the circle
                    symbol="circle",  # Use 'circle' symbol for a filled circle
                ),
                showlegend=True,
            )
        )

        fig.update_yaxes(showgrid=False, visible=False, showticklabels=False)
        fig.update_xaxes(showgrid=False, visible=False, showticklabels=False)

        # Clicking a listing reruns the map's fragment with it selected
        event = st.plotly_chart(
            fig,
            config={"displayModeBar": False, "scrollZoom": True},
            width="stretch",
            on_select="rerun",
            selection_mode="points",
            key="listings_map",
        )
        points = [
            point for point in event.selection.points
            # Trace 0 holds the listings; the others only draw the legend
            if point.get("curve_number") == 0 and point.get("customdata")
        ]
        st.session_state.selected_listing = points[0]["customdata"][5] if points else None
        if st.session_state.selected_listing is not None:
            note_seen(st.session_state.selected_listing)

        return

    def create_listing_cards(self):
        """
        Cards for the best deals among the filtered listings: those furthest
        below their neighbourhood's median R$/m², with photo and link.
        """
        data = self.filtered_data
        if data.empty:
            return
        best = data.sort_values("below_median_pct", ascending=False).head(MAX_CARDS)
        # The listing clicked on the map, if it is still among the filtered
        selected_id = st.session_state.get("selected_listing")
        selected = data.loc[selected_id] if selected_id in data.index else None
        if selected is not None:
            best = best.drop(index=selected_id, errors="ignore")
        shown = list(best.index) + ([selected_id] if selected is not None else [])
        insights = get_registry_insights(
            tuple(sorted(shown)), st.session_state.business_type, st.session_state.city
        )
        st.markdown(f"**Melhores negócios** · {len(best)} de {len(data)}")
        # A new key when the map selection changes builds the box afresh, so
        # it starts at the top where the selected card is; otherwise it would
        # keep its scroll and the card could be out of view
        key = "listing_cards"
        if selected is not None:
            key += "_" + re.sub(r"[^A-Za-z0-9_-]", "-", str(selected_id))
        with st.container(height=CARDS_HEIGHT, border=False, key=key):
            if selected is not None:
                st.caption("Selecionado no mapa")
                self.create_listing_card(selected, insights.get(selected_id), highlighted=True)
                st.divider()
            for listing_id, listing in best.iterrows():
                self.create_listing_card(listing, insights.get(listing_id))

    def create_listing_card(self, listing, insight=None, highlighted=False):
        """
        One listing's card: photo, price, how good a deal, details, what the
        city's registered sales say (São Paulo), link.
        """
        is_sale = st.session_state.business_type == "SALE"
        with st.container(border=True, key="selected_card" if highlighted else None):
            if isinstance(listing["photo_url"], str):
                # ZAP refuses photos asked for from other sites, so the
                # browser must not say which page the picture is for
                st.markdown(
                    f'<img class="listing-photo" src="{html.escape(card_photo_url(listing["photo_url"]))}"'
                    ' referrerpolicy="no-referrer" loading="lazy" alt="">',
                    unsafe_allow_html=True,
                )
            price = format_brl(listing["price"])
            st.markdown(f"#### {price}{'' if is_sale else ' /mês'}")
            below = listing["below_median_pct"]
            if pd.notna(below) and below > 0:
                st.badge(
                    f"{below:.0f}% abaixo da mediana do bairro",
                    icon=":material/trending_down:",
                    color="green",
                )
            details = [
                listing["neighborhood"],
                f"{listing['total_area_m2']:.0f} m²",
                f"{listing['bedrooms']:.0f} quarto{'s' if listing['bedrooms'] != 1 else ''}",
                f"{format_brl(listing['price_per_area'])}/m²",
            ]
            st.caption(" · ".join(details))
            self.create_negotiation_badge(listing)
            self.create_user_actions(listing)
            if insight is not None:
                self.create_registry_insight(insight)
            if isinstance(listing["url"], str):
                portal = PORTAL_NAMES.get(listing["source"], "ZAP")
                st.link_button(f"Ver no {portal}", listing["url"], width="stretch")
            if isinstance(listing["twin_url"], str):
                twin_portal = PORTAL_NAMES.get(listing["twin_source"], "outro portal")
                st.link_button(
                    f"Também no {twin_portal}", listing["twin_url"], width="stretch"
                )
            with st.popover("Reportar problema", icon=":material/flag:", width="stretch"):
                self.create_report_form(listing)

    def create_account_section(self):
        """Sign in with Google, or the signed-in user's name and saved searches"""
        if not auth_configured():
            return
        user = current_user()
        if user is None:
            st.button(
                "Entrar com Google", icon=":material/login:", on_click=st.login,
                args=("google",), width="stretch",
                help="Salve e esconda anúncios, veja quais já abriu e guarde suas buscas.",
            )
            return
        first_name = (user["name"] or user["email"]).split()[0]
        left, right = st.columns([0.65, 0.35], vertical_alignment="center")
        left.caption(f"Olá, {first_name}")
        right.button("Sair", on_click=st.logout, key="logout", width="stretch")
        self.create_saved_searches()

    def create_saved_searches(self):
        """The user's saved searches as links, and saving the current one"""
        searches = st.session_state.user_searches
        # Open right after saving or deleting one, to show the change
        changed = st.session_state.pop("searches_changed", False)
        with st.expander(
            f"Minhas buscas ({len(searches)})", expanded=changed, icon=":material/manage_search:"
        ):
            for search in searches:
                left, right = st.columns([0.8, 0.2], vertical_alignment="center")
                left.markdown(f"[{search['name']}]({search_link(search['params'])})")
                right.button(
                    "", icon=":material/delete:", key=f"delete_search_{search['search_id']}",
                    help="Apagar esta busca", on_click=self.delete_search,
                    args=(search["search_id"],),
                )
            name = st.text_input(
                "Nome da busca", max_chars=users.MAX_NAME_LENGTH, key="search_name",
                placeholder="Ex.: 2 quartos em Pinheiros",
            )
            if st.button("Salvar a busca atual", icon=":material/bookmark_add:",
                         disabled=not name.strip(), key="save_search"):
                params = {key: st.query_params.get_all(key) for key in st.query_params}
                params = {key: values[0] if len(values) == 1 else values
                          for key, values in params.items() if key != "revisar"}
                with db_manager.get_transaction() as conn:
                    saved = users.save_search(conn, st.session_state.user_id, name, params)
                    st.session_state.user_searches = users.saved_searches(
                        conn, st.session_state.user_id)
                st.session_state.searches_changed = True
                if saved:
                    st.toast("Busca salva", icon=":material/bookmark_added:")
                else:
                    st.warning(f"Você já tem {users.MAX_SAVED_SEARCHES} buscas salvas; "
                               "apague uma para salvar outra.")
                st.rerun()
            st.caption("Salva os filtros aplicados (os do endereço da página).")

    @staticmethod
    def delete_search(search_id):
        st.session_state.searches_changed = True
        with db_manager.get_transaction() as conn:
            users.delete_search(conn, st.session_state.user_id, search_id)
            st.session_state.user_searches = users.saved_searches(conn, st.session_state.user_id)

    def create_user_actions(self, listing):
        """Save and hide buttons, and whether it was seen, for a signed-in user"""
        if not st.session_state.get("user_id"):
            return
        listing_id = listing.name
        mark = st.session_state.user_marks.get(listing_id)
        if listing_id in st.session_state.user_seen:
            st.badge("Já visto", icon=":material/visibility:", color="gray")
        save_col, hide_col = st.columns(2)
        saved = mark == users.SAVED
        save_col.button(
            "Salvo" if saved else "Salvar",
            icon=":material/bookmark_added:" if saved else ":material/bookmark_add:",
            key=f"save_{listing_id}", width="stretch",
            type="primary" if saved else "secondary",
            on_click=mark_listing, args=(listing_id, None if saved else users.SAVED),
        )
        hidden = mark == users.HIDDEN
        hide_col.button(
            "Mostrar" if hidden else "Ocultar",
            icon=":material/visibility:" if hidden else ":material/visibility_off:",
            key=f"hide_{listing_id}", width="stretch",
            on_click=mark_listing, args=(listing_id, None if hidden else users.HIDDEN),
            help=None if hidden else "Some dos resultados (veja em Meus anúncios)",
        )

    def create_negotiation_badge(self, listing):
        """The listing's negotiation potential, with its reasons"""
        level = listing.get("negotiation_level")
        if not isinstance(level, str):
            return
        st.badge(
            f"Potencial de negociação {level.lower()}",
            icon=":material/handshake:",
            color="violet" if level == negotiation.HIGH else "blue",
        )
        st.caption(" · ".join(listing["negotiation_reasons"]))

    def create_registry_insight(self, insight):
        """The listing's building or stretch of street in the city's registered sales"""
        source = (
            "Fonte: ITBI da Prefeitura de São Paulo, vendas de imóveis residenciais "
            "declaradas pelos compradores. A área do registro é a área construída do "
            "IPTU, que inclui as áreas comuns."
        )
        if insight.factor:
            source += (
                f" Para comparar com o anúncio, o preço por m² das vendas foi levado à área "
                f"anunciada: multiplicado por {insight.factor:.2f}, quanto a área construída "
                "costuma superar a área anunciada no bairro."
            )
        badge = registry.gap_badge(insight)
        if badge:
            text_, colour = badge
            st.badge(text_, icon=":material/account_balance:", color=colour)
        st.caption(registry.summary_line(insight), help=source)
        building = registry.building_line(insight)
        if building:
            st.caption(building)
        lines = registry.recent_sales_lines(insight)
        if lines:
            with st.expander("Últimas vendas registradas"):
                st.markdown("\n".join(f"- {line}" for line in lines))

    def create_report_form(self, listing):
        """Report a listing as fraud or wrong; the first report emails the owner."""
        listing_id = listing.name
        reported = st.session_state.setdefault("reported_listings", set())
        if listing_id in reported:
            st.success("Obrigado! Vamos verificar este anúncio.")
            return
        if len(reported) >= MAX_REPORTS_PER_SESSION:
            st.info("Você já reportou vários anúncios. Obrigado pela ajuda!")
            return
        slot = st.empty()
        with slot.form(f"report_{listing_id}", border=False):
            reason = st.radio(
                "O que há de errado?",
                list(reports.REASONS),
                format_func=reports.REASONS.get,
            )
            comment = st.text_area(
                "Detalhes (opcional)", max_chars=reports.MAX_COMMENT_LENGTH
            )
            if not st.form_submit_button("Enviar", width="stretch"):
                return
        slot.empty()
        with db_manager.get_transaction() as conn:
            token, first = reports.create_report(conn, listing_id, reason, comment)
        if first:
            details = dict(listing, listing_id=listing_id)
            if reports.send_email(*reports.report_email(details, reason, comment, token)):
                with db_manager.get_transaction() as conn:
                    reports.mark_emailed(conn, token)
        reported.add(listing_id)
        st.success("Obrigado! Vamos verificar este anúncio.")

    def create_review_page(self, token):
        """
        The page an emailed review link opens: the report, the listing, and
        buttons to confirm it (hiding the listing) or reject it.
        """
        st.title("Revisar anúncio reportado")
        with db_manager.get_connection() as conn:
            report = reports.get_report(conn, token)
        if report is None:
            st.error("Link de revisão inválido.")
            return
        st.markdown(f"**Motivo:** {reports.REASONS[report['reason']]}")
        if report["comment"]:
            st.markdown("**Comentário:**")
            st.text(report["comment"])
        st.caption(
            f"Anúncio {report['listing_id']} · {report['neighborhood'] or '?'} · "
            f"{report['n_reports']} report(s) no total"
        )
        if isinstance(report["url"], str):
            st.link_button("Ver anúncio", report["url"])
        if report["status"] != "pending":
            outcome = "confirmado" if report["status"] == "confirmed" else "rejeitado"
            st.info(f"Este report já foi {outcome}.")
            return
        confirm_column, reject_column = st.columns(2)
        decision = None
        if confirm_column.button("Confirmar e esconder", type="primary", width="stretch"):
            decision = True
        if reject_column.button("Rejeitar", width="stretch"):
            decision = False
        if decision is None:
            return
        with db_manager.get_transaction() as conn:
            reviewed = reports.review_report(conn, token, decision)
        if reviewed is None:
            st.info("Este report já foi revisado.")
            return
        if decision:
            # Every visitor's cached listings, so it disappears straight away
            get_listings.clear()
            st.success("Confirmado: o anúncio não aparece mais no Buskasa.")
        else:
            st.success("Rejeitado: o anúncio continua no Buskasa.")

    @st.fragment
    def load_listings_map(self):
        map_column, cards_column = st.columns([0.7, 0.3], gap="small")
        with map_column:
            self.create_listings_map()
        with cards_column:
            self.create_listing_cards()


def card_photo_url(url):
    """
    The photo cropped to the card's 3:2 frame. Older rows asked ZAP to fit
    the photo inside the frame instead, which leaves portrait photos tall.
    """
    return url.replace("action=fit-in", "action=crop")


def format_brl(value):
    """R$ 1.234.567, Brazilian style"""
    return "R$ " + f"{value:,.0f}".replace(",", ".")


class AppFormater:
    """
    AppFormater class that takes care of the formatting of the app.
    """

    def __init__(self):
        pass

    def format_page(self):
        st.set_page_config(
            layout="wide",
            page_icon="🏘️",
            page_title="Buskasa",
            initial_sidebar_state="expanded",
            menu_items={
                "Get help": "https://www.linkedin.com/in/pedro-figueiredo-77377872/",
            },
        )

    def format_app_layout(self):
        with open("assets/style.css") as f:
            st.markdown(f"<style>{f.read()}</style>", unsafe_allow_html=True)
