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
from sqlalchemy import text

from src import filters, negotiation, nl_filters, registry, reports, users
from src import listings as listings_module
from src.cross_source import PORTAL_NAMES
from src.database import db_manager
# The link's words for cities, business types and filters
from src.filters import (
    BUSINESS_PARAMS, CITY_PARAMS, GREEN_DENSITY_PARAMS, MOVEMENT_PARAMS, NEGOTIATION_PARAMS,
    UNIT_TYPE_PARAMS,
)
from src.unit_types import UNIT_TYPE_FAMILIES

load_dotenv()

logger = logging.getLogger(__name__)

# Free map tiles from Carto, drawn with MapLibre: no token needed
MAP_STYLE = "carto-positron"

# Bedrooms the filter offers, as "n or more"
BEDROOM_CHOICES = [1, 2, 3, 4]
GREEN_DENSITY_LABELS = {
    "Pouco Verde": "Urbano",
    "Moderadamente Verde": "Equilibrado",
    "Bastante Verde": "Arborizado",
}
# The negotiation filter's choices, by link word ("" for any)
NEGOTIATION_CHOICES = {"": "Qualquer", "medio": "Média ou alta", "alto": "Alta"}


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


# The sidebar's filters that keep their state by key. A new set of filters in
# the link (a sentence, another city) clears them, so they read the link again
def filter_key(name):
    """
    A filter widget's key. It carries a version that apply_link_filters bumps,
    so new link filters draw fresh widgets: a keyed widget otherwise keeps
    the value the browser holds, whatever its default says.
    """
    return f"{name}_{st.session_state.get('filter_version', 0)}"


def apply_link_filters(params):
    """
    Put a new set of filters in the link and make the sidebar show them.
    params holds link words; cidade and negocio default to the current ones.
    """
    st.session_state.filter_version = st.session_state.get("filter_version", 0) + 1
    city_word = params.get("cidade") or st.query_params.get("cidade", "")
    business_word = params.get("negocio") or st.query_params.get("negocio", "")
    if city_word in CITY_PARAMS:
        st.session_state.city = CITY_PARAMS[city_word]
    if business_word in BUSINESS_PARAMS:
        st.session_state.business_type = BUSINESS_PARAMS[business_word]
    st.query_params.from_dict({
        "cidade": city_word,
        "negocio": business_word,
        **{
            name: [str(v) for v in value] if isinstance(value, list) else str(value)
            for name, value in params.items()
            if name not in ("cidade", "negocio") and value not in ([], None, "")
        },
    })


def describe_filters(params, is_sale):
    """The filters a sentence became, in words, for the line under the box"""
    parts = []
    if params.get("negocio") or params.get("cidade"):
        verb = {"comprar": "Comprar", "alugar": "Alugar"}.get(params.get("negocio"))
        city = CITY_PARAMS.get(params.get("cidade"))
        parts.append(" em ".join(p for p in (verb, city) if p))
    if params.get("bairro"):
        parts.append(", ".join(params["bairro"]))
    if params.get("imovel"):
        parts.append(", ".join(UNIT_TYPE_PARAMS[w] for w in params["imovel"]))
    if params.get("local"):
        parts.append("na " + " ou ".join(v.lower() for v in params["local"]))
    if params.get("quartos"):
        parts.append(f"{params['quartos']}+ quartos")
    low, high = params.get("area_min"), params.get("area_max")
    if low and high:
        parts.append(f"{low}–{high} m²")
    elif low:
        parts.append(f"a partir de {low} m²")
    elif high:
        parts.append(f"até {high} m²")
    if params.get("preco_max"):
        parts.append(f"até {format_brl(params['preco_max'])}" + ("" if is_sale else " /mês"))
    if params.get("m2_max"):
        parts.append(f"até {format_brl(params['m2_max'])}/m²")
    if params.get("verde"):
        # Urbano/Equilibrado/Arborizado, said of a rua
        parts.append("rua " + " ou ".join(
            GREEN_DENSITY_LABELS[GREEN_DENSITY_PARAMS[w]].lower()[:-1] + "a"
            for w in params["verde"]))
    if params.get("movimento"):
        parts.append("movimento " + " ou ".join(
            MOVEMENT_PARAMS[w].lower() for w in params["movimento"]))
    if params.get("negociacao"):
        parts.append("margem para negociar " + NEGOTIATION_CHOICES[params["negociacao"]].lower())
    if params.get("reformado"):
        parts.append("reformado")
    return " · ".join(parts)


NL_ERRORS = {
    "limit": "Chegamos ao limite de buscas por texto por agora. Use os filtros abaixo, "
             "ou tente mais tarde.",
    "busy": "O serviço está ocupado. Tente de novo em um minuto.",
    "error": "Não consegui buscar agora. Tente de novo, ou use os filtros abaixo.",
    "unclear": "Não consegui entender. Tente escrever de outro jeito, ou use os filtros abaixo.",
}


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
    """The deals shown, cached for every visitor (see src/listings.py)"""
    with db_manager.get_connection() as conn:
        found = listings_module.deals(conn, business_type, city)
    logger.info(f"Found {len(found)} listings for {city} and {business_type} business type")
    return found



# The welcome dialog's pitch: what Buskasa does, in three lines
WELCOME_HTML = """
<div class="welcome">
  <p class="welcome-hook">Toda semana a gente lê milhares de anúncios e deixa
  só os que custam menos que o resto do bairro. Você começa pelos achados.</p>
  <div class="welcome-points">
    <div><span class="material-symbols-rounded">sell</span>
      <p><b>Só preço bom</b>Um em cada quatro anúncios passa: os mais baratos
      por m² de cada bairro.</p></div>
    <div><span class="material-symbols-rounded">park</span>
      <p><b>A rua do seu jeito</b>Mais árvores, menos ônibus na porta: filtre
      pelo entorno, não só pelo imóvel.</p></div>
    <div><span class="material-symbols-rounded">handshake</span>
      <p><b>Espaço para negociar</b>Preço que já caiu, tempo anunciado e vendas
      registradas na Prefeitura de SP.</p></div>
  </div>
</div>
"""


@st.cache_data(show_spinner=False, ttl="6h")
def count_deals(city):
    """{business type: listings shown} in a city, for the welcome dialog"""
    try:
        with db_manager.get_connection() as conn:
            rows = conn.execute(text("""
                SELECT business_type, count(*) FROM fact_listings
                WHERE city = :city AND is_active AND price_per_area_in_first_quartile
                AND price > 0 AND NOT is_price_outlier
                GROUP BY 1
            """), {"city": city}).all()
    except Exception:
        logger.exception("Could not count the deals")
        return None
    counts = dict(rows)
    return {"SALE": counts.get("SALE", 0), "RENTAL": counts.get("RENTAL", 0)}


def format_count(n):
    """12.345, Brazilian style"""
    return f"{n:,}".replace(",", ".")


# Buskasa teal, for marks that need the brand colour outside the theme
TEAL = "#127a64"
MUTED_BAR = "#d5dfdc"
# Map tiers by how far below the neighbourhood's median R$/m² a listing is:
# (lowest %, name, colour), best last so it draws on top. One hue, light to
# dark, checked for contrast against the map and for colour-blind readers.
DEAL_TIERS = [
    (None, "Bom", "#5ab49c"),
    (30, "Ótimo", "#1b8a73"),
    (40, "Excelente", "#0a4d42"),
]
DEAL_TIER_LEGEND = {"Bom": "Bom · até 30%", "Ótimo": "Ótimo · 30 a 40%",
                    "Excelente": "Excelente · 40% ou mais"}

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


def deal_tier(below_median_pct):
    """The map tier of a listing so far below its neighbourhood's median"""
    name = DEAL_TIERS[0][1]
    for low, tier, _ in DEAL_TIERS:
        if low is not None and pd.notna(below_median_pct) and below_median_pct >= low:
            name = tier
    return name


def bedrooms_text(n):
    """1 quarto, 3 quartos"""
    if pd.isna(n):
        return "quartos ?"
    return f"{n:.0f} quarto{'' if n == 1 else 's'}"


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

            # streamlit_app.py waits for both before showing listings
            st.session_state.business_type = None
            st.session_state.city = None

            @st.dialog("Bem-vindo ao Buskasa", width="medium", dismissible=False)
            def welcome():
                st.markdown(WELCOME_HTML, unsafe_allow_html=True)
                city = st.segmented_control(
                    "Onde você procura?",
                    options=list(CITY_PARAMS.values()),
                    default="São Paulo",
                    required=True,
                    key="city_modal",
                    width="stretch",
                )
                city = city or "São Paulo"
                deals = count_deals(city)
                if deals:
                    st.caption(
                        f"{format_count(deals['SALE'])} imóveis à venda e "
                        f"{format_count(deals['RENTAL'])} para alugar abaixo do preço "
                        f"do bairro em {city} agora."
                    )
                buy, rent = st.columns(2)
                if buy.button("Quero comprar", type="primary", icon=":material/key:",
                              width="stretch"):
                    choose(city, "SALE")
                if rent.button("Quero alugar", icon=":material/calendar_month:",
                               width="stretch"):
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

    def create_price_per_area_distribution_histogram(self, chosen_max):
        """The city's R$/m², with the part the filter keeps in Buskasa teal"""
        values = np.asarray(self.city_price_per_area_distribution, dtype=float)
        counts, edges = np.histogram(values, bins=24)
        centres = (edges[:-1] + edges[1:]) / 2
        kept = edges[:-1] <= chosen_max
        fig = go.Figure(
            go.Bar(
                x=centres,
                y=counts,
                width=(edges[1] - edges[0]) * 0.8,
                marker=dict(color=np.where(kept, TEAL, MUTED_BAR), line_width=0,
                            cornerradius=3),
                hoverinfo="skip",
            )
        )
        fig.update_yaxes(visible=False)
        fig.update_xaxes(
            showgrid=False, ticks="", tickfont=dict(size=10, color="#6b7a77"),
            tickformat="~s", nticks=4, fixedrange=True,
        )
        fig.update_layout(
            margin=dict(l=0, r=0, t=0, b=0),
            plot_bgcolor="rgba(0,0,0,0)",
            paper_bgcolor="rgba(0,0,0,0)",
            height=90,
            dragmode=False,
            hovermode=False,
            bargap=0,
            uirevision="constant",
        )
        st.plotly_chart(
            fig, config={"displayModeBar": False, "staticPlot": True}, height=90,
            key="price_per_area_histogram",
        )

    def create_side_bar_with_filters(self):
        st.logo(os.path.join("assets", "Buskasa.png"))
        is_sale = st.session_state.business_type == "SALE"

        with st.sidebar:
            self.create_context_switch()
            if nl_filters.enabled():
                self.create_sentence_search(is_sale)
            self.create_account_section()

            self.filtered_data = self.data.copy()
            self.city_price_per_area_distribution = [*self.data["price_per_area"]]

            # What the filters say, for the link (only those that filter)
            link = {}
            with st.form("listing_filters", border=False):
                with st.expander("Onde", expanded=True, icon=":material/location_on:"):
                    neighborhood_options = sorted(self.data["neighborhood"].unique())
                    neighborhood = st.multiselect(
                        "Bairros",
                        options=neighborhood_options,
                        default=link_choices("bairro", neighborhood_options),
                        placeholder="Todos os bairros",
                    )
                    link["bairro"] = neighborhood
                    location_type_options = sorted(self.data["location_type"].dropna().unique())
                    location_type = st.pills(
                        "Tipo de via",
                        options=location_type_options,
                        selection_mode="multi",
                        default=link_choices("local", location_type_options),
                    )
                    link["local"] = location_type
                    # Only where the city's deals come from more than one
                    portal_options = [
                        name for word, name in filters.PORTAL_PARAMS.items()
                        if self.data["portals"].map(lambda on, w=word: w in on).any()
                    ]
                    if len(portal_options) > 1:
                        portals = st.pills(
                            "Anunciado no",
                            options=portal_options,
                            selection_mode="multi",
                            default=link_choices(
                                "portal", portal_options, filters.PORTAL_PARAMS
                            ),
                            help="Um imóvel anunciado em vários portais aparece uma vez "
                                 "só, e conta para cada um deles.",
                        )
                        link["portal"] = words_for(portals, filters.PORTAL_PARAMS)

                with st.expander("O imóvel", expanded=True, icon=":material/home:"):
                    unit_type = st.pills(
                        "Tipo",
                        options=["Apartamentos", "Casas"],
                        selection_mode="multi",
                        default=link_choices(
                            "imovel", ["Apartamentos", "Casas"], UNIT_TYPE_PARAMS
                        ),
                    )
                    link["imovel"] = words_for(unit_type, UNIT_TYPE_PARAMS)
                    bedrooms_wanted = link_number("quartos", 1, BEDROOM_CHOICES[-1], 0)
                    number_bedrooms = st.segmented_control(
                        "Quartos",
                        options=BEDROOM_CHOICES,
                        default=bedrooms_wanted if bedrooms_wanted in BEDROOM_CHOICES else None,
                        format_func=lambda n: f"{n}+",
                        width="stretch",
                        key=filter_key("number_bedrooms"),
                    )
                    if number_bedrooms:
                        link["quartos"] = int(number_bedrooms)

                    price_step = 100000 if is_sale else 1000
                    price_low = math.floor(self.data["price"].min() / price_step) * price_step
                    # Rounded up, so the dearest listing is inside the range
                    # (rentals were rounded down, which hid it)
                    price_high = math.ceil(self.data["price"].max() / price_step) * price_step
                    price = st.slider(
                        "Preço até (R$)" if is_sale else "Aluguel até (R$)",
                        min_value=price_low,
                        max_value=price_high,
                        value=link_number("preco_max", price_low, price_high, price_high),
                        step=price_step,
                        format="localized",
                        key=filter_key("price"),
                    )
                    if price != price_high:
                        link["preco_max"] = price

                    area_low = math.floor(self.data["total_area_m2"].min() / 50) * 50
                    area_high = math.ceil(self.data["total_area_m2"].max() / 50) * 50
                    area = st.slider(
                        "Área (m²)",
                        min_value=area_low,
                        max_value=area_high,
                        value=(
                            link_number("area_min", area_low, area_high, area_low),
                            link_number("area_max", area_low, area_high, area_high),
                        ),
                        step=10,
                        format="%d m²",
                        key=filter_key("area"),
                    )
                    if area[0] != area_low:
                        link["area_min"] = area[0]
                    if area[1] != area_high:
                        link["area_max"] = area[1]

                with st.expander(
                    "Diferenciais Buskasa", expanded=True, icon=":material/auto_awesome:"
                ):
                    ppa_low = math.floor(self.data["price_per_area"].min() / 100) * 100
                    ppa_high = math.ceil(self.data["price_per_area"].max() / 100) * 100
                    ppa_chosen = link_number("m2_max", ppa_low, ppa_high, ppa_high)
                    st.markdown('<p class="bk-label">Preço por m² até</p>',
                                unsafe_allow_html=True)
                    self.create_price_per_area_distribution_histogram(ppa_chosen)
                    price_per_area = st.slider(
                        "Preço por m² até",
                        min_value=ppa_low,
                        max_value=ppa_high,
                        step=100 if is_sale else 10,
                        value=ppa_chosen,
                        format="R$ %d/m²",
                        label_visibility="collapsed",
                        key=filter_key("price_per_area"),
                    )
                    if price_per_area != ppa_high:
                        link["m2_max"] = price_per_area
                    st.caption(
                        "Todos já estão entre os 25% mais baratos por m² do bairro; "
                        "este filtro aperta mais."
                    )

                    green_density = st.pills(
                        "Arborização da rua",
                        options=list(GREEN_DENSITY_LABELS),
                        selection_mode="multi",
                        format_func=GREEN_DENSITY_LABELS.get,
                        default=link_choices(
                            "verde", GREEN_DENSITY_LABELS, GREEN_DENSITY_PARAMS
                        ),
                        key=filter_key("green_density"),
                    )
                    link["verde"] = words_for(green_density, GREEN_DENSITY_PARAMS)

                    movement_intensity = st.pills(
                        "Movimento de ônibus",
                        options=list(MOVEMENT_PARAMS.values()),
                        selection_mode="multi",
                        default=link_choices(
                            "movimento", MOVEMENT_PARAMS.values(), MOVEMENT_PARAMS
                        ),
                        key=filter_key("n_nearby_bus_lanes_grouped"),
                    )
                    link["movimento"] = words_for(movement_intensity, MOVEMENT_PARAMS)

                    negotiation_level = st.pills(
                        "Margem para negociar",
                        options=list(NEGOTIATION_CHOICES),
                        format_func=NEGOTIATION_CHOICES.get,
                        default=(
                            st.query_params.get("negociacao")
                            if st.query_params.get("negociacao") in NEGOTIATION_PARAMS else ""
                        ),
                        required=True,
                        help=(
                            "Sinais de que o vendedor pode aceitar menos: tempo anunciado, "
                            "preço que já baixou, o mesmo imóvel em vários anúncios com "
                            "preços diferentes e, em São Paulo, pedido acima das vendas "
                            "registradas no prédio ou no trecho da rua. Cada sinal soma "
                            "pontos; o histórico de preços começou em dezembro de 2026."
                        ),
                        key=filter_key("negotiation_level"),
                    )
                    if negotiation_level:
                        link["negociacao"] = negotiation_level

                    is_remodeled = st.toggle(
                        "Só reformados",
                        value=st.query_params.get("reformado") == "sim",
                        key=filter_key("is_remodeled"),
                    )
                    if is_remodeled:
                        link["reformado"] = "sim"

                user = current_user()
                if user:
                    with st.expander(
                        "Meus anúncios", expanded=False, icon=":material/bookmark:"
                    ):
                        only_saved = st.toggle("Só os salvos", key="only_saved")
                        hide_hidden = st.toggle(
                            "Esconder os ocultados", value=True, key="hide_hidden"
                        )
                        hide_seen = st.toggle("Esconder os já vistos", key="hide_seen")

                submit = st.form_submit_button(
                    "Aplicar filtros", type="primary", icon=":material/tune:",
                    width="stretch",
                )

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
            # The same words the link carries pick the listings, so a saved
            # search's alerts find what its link shows (see src/filters.py)
            data = self.data
            keep = filters.matches(data, link)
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

    def create_sentence_search(self, is_sale):
        """A sentence that fills in the filters below (src/nl_filters.py)"""
        with st.form("sentence_search", border=False):
            query = st.text_area(
                "Descreva o que você procura",
                placeholder="Ex.: 2 quartos perto de parque, rua tranquila, até 900 mil "
                            "em Pinheiros",
                max_chars=nl_filters.MAX_QUERY_LENGTH,
                height=90,
                key="sentence_query",
            )
            asked = st.form_submit_button(
                "Buscar", icon=":material/auto_awesome:", width="stretch",
            )
        if asked and query.strip():
            data = self.data
            try:
                with st.spinner("Entendendo o pedido..."):
                    params, unmet, called = nl_filters.interpret(
                        db_manager, query, st.session_state.city,
                        st.session_state.business_type,
                        sorted(data["neighborhood"].dropna().unique()),
                        sorted(data["location_type"].dropna().unique()),
                        user_id=st.session_state.get("user_id"),
                        session_calls=st.session_state.get("sentence_calls", 0),
                    )
            except nl_filters.InterpretError as error:
                st.session_state.sentence_result = {"error": error.reason}
            except Exception:
                logger.exception("Sentence search failed")
                st.session_state.sentence_result = {"error": "error"}
            else:
                if called:
                    st.session_state.sentence_calls = (
                        st.session_state.get("sentence_calls", 0) + 1)
                st.session_state.sentence_result = {"params": params, "unmet": unmet}
                apply_link_filters(params)
            st.rerun()

        result = st.session_state.get("sentence_result")
        if not result:
            return
        if result.get("error"):
            st.caption(NL_ERRORS[result["error"]])
            return
        understood = describe_filters(result["params"], is_sale)
        st.caption(f"**Entendi:** {html.escape(understood)}" if understood
                   else "Não encontrei filtros no pedido; mostrando todos os imóveis.")
        if result["unmet"]:
            st.caption("**Sem filtro para:** " + html.escape(", ".join(result["unmet"])))

    def create_context_switch(self):
        """The city and buy/rent in use, and a way to change them"""
        city, business_type = st.session_state.city, st.session_state.business_type
        verb = "Comprar" if business_type == "SALE" else "Alugar"
        with st.popover(f"{verb} em {city}", icon=":material/swap_horiz:", width="stretch"):
            new_city = st.segmented_control(
                "Cidade", options=list(CITY_PARAMS.values()), default=city,
                required=True, width="stretch", key="switch_city",
            )
            new_business = st.segmented_control(
                "Quero", options=["SALE", "RENTAL"], default=business_type, required=True,
                format_func={"SALE": "Comprar", "RENTAL": "Alugar"}.get, width="stretch",
                key="switch_business",
            )
            if st.button("Trocar", type="primary", width="stretch",
                         disabled=(new_city, new_business) == (city, business_type)):
                # A new city or business starts with no filters
                apply_link_filters({
                    "cidade": {v: k for k, v in CITY_PARAMS.items()}[new_city],
                    "negocio": {v: k for k, v in BUSINESS_PARAMS.items()}[new_business],
                })
                st.rerun()

    def create_listings_map(self):
        data = self.filtered_data
        if data.empty:
            st.info("Nenhum imóvel com esses filtros. Tente afrouxar algum deles.",
                    icon=":material/search_off:")
            return

        is_sale = st.session_state.business_type == "SALE"
        tiers = data["below_median_pct"].map(deal_tier)
        hover = (
            "<b>" + data["price"].map(format_brl) + ("" if is_sale else " /mês") + "</b><br>"
            + data["neighborhood"].astype(str) + " · "
            + data["total_area_m2"].map(lambda a: f"{a:.0f} m²") + " · "
            + data["bedrooms"].map(bedrooms_text) + "<br>"
            + data["below_median_pct"].map(
                lambda p: f"{p:.0f}% abaixo da mediana do bairro" if pd.notna(p) and p > 0 else ""
            )
        )

        fig = go.Figure()
        # One trace per tier, best last so its dots sit on top; the legend
        # then names exactly the colours on the map
        for _, name, colour in DEAL_TIERS:
            tier = data[tiers == name]
            fig.add_trace(
                go.Scattermap(
                    lat=tier["latitude"],
                    lon=tier["longitude"],
                    mode="markers",
                    name=DEAL_TIER_LEGEND[name],
                    customdata=np.stack((hover[tier.index], tier.index), axis=1)
                    if len(tier) else None,
                    hovertemplate="%{customdata[0]}<extra></extra>",
                    marker=go.scattermap.Marker(size=11, color=colour, opacity=0.9),
                    unselected=dict(marker=dict(opacity=0.25)),
                    selected=dict(marker=dict(size=18, opacity=1)),
                )
            )

        fig.update_layout(
            hovermode="closest",
            hoverdistance=30,
            hoverlabel=dict(
                bgcolor="white", bordercolor="#dfe7e4", align="left",
                font=dict(size=13, family="Inter, sans-serif", color="#1d2b2a"),
            ),
            autosize=True,
            margin=dict(l=0, r=0, t=0, b=0),
            legend=dict(
                title=dict(text="Desconto vs. bairro", font=dict(size=11, color="#55625f")),
                # Top right: a folded sidebar's button sits top left
                yanchor="top", y=0.98, xanchor="right", x=0.98,
                bgcolor="rgba(255,255,255,0.92)", bordercolor="#dfe7e4", borderwidth=1,
                font=dict(size=12, family="Inter, sans-serif", color="#1d2b2a"),
                itemclick="toggleothers", traceorder="reversed",
            ),
            showlegend=True,
            map=dict(
                style=MAP_STYLE,
                center=dict(lat=data["latitude"].median(), lon=data["longitude"].median()),
                zoom=12.5,
            ),
        )
        # Clicking a listing reruns the map's fragment with it selected
        event = st.plotly_chart(
            fig,
            config={"displayModeBar": False, "scrollZoom": True},
            width="stretch",
            on_select="rerun",
            selection_mode="points",
            key="listings_map",
        )
        points = [point for point in event.selection.points if point.get("customdata")]
        st.session_state.selected_listing = points[0]["customdata"][1] if points else None
        if st.session_state.selected_listing is not None:
            note_seen(st.session_state.selected_listing)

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
        st.markdown(
            f'<div class="cards-header"><h3>Melhores negócios</h3>'
            f"<p>{format_count(len(data))} imóve{'l' if len(data) == 1 else 'is'} · "
            + (f"os {len(best)} maiores descontos" if len(best) < len(data)
               else "do maior desconto ao menor")
            + "</p></div>",
            unsafe_allow_html=True,
        )
        # A new key when the map selection changes builds the box afresh, so
        # it starts at the top where the selected card is; otherwise it would
        # keep its scroll and the card could be out of view
        key = "listing_cards"
        if selected is not None:
            key += "_" + re.sub(r"[^A-Za-z0-9_-]", "-", str(selected_id))
        with st.container(height=CARDS_HEIGHT, border=False, key=key):
            if selected is not None:
                self.create_listing_card(selected, insights.get(selected_id), highlighted=True)
            for listing_id, listing in best.iterrows():
                self.create_listing_card(listing, insights.get(listing_id))

    def create_listing_card(self, listing, insight=None, highlighted=False):
        """
        One listing's card: photo with its discount, price, where and what it
        is, its signs (negotiation, registered sales), why it is a good deal,
        and what to do with it.
        """
        is_sale = st.session_state.business_type == "SALE"
        with st.container(border=True, key="selected_card" if highlighted else None):
            st.markdown(
                card_header_html(
                    listing, insight, is_sale,
                    seen=listing.name in st.session_state.get("user_seen", ()),
                    highlighted=highlighted,
                ),
                unsafe_allow_html=True,
            )
            self.create_deal_details(listing, insight)
            self.create_card_actions(listing)

    def create_deal_details(self, listing, insight):
        """Why the listing is a good deal: the numbers behind its labels"""
        with st.expander("Por que é um bom negócio?", icon=":material/insights:"):
            lines = []
            median = listing.get("neighborhood_median_price_per_area")
            if pd.notna(median):
                lines.append(
                    f"**{format_brl(listing['price_per_area'])}/m²**, contra "
                    f"{format_brl(median)}/m² na mediana de {listing['neighborhood']}."
                )
            reasons = listing.get("negotiation_reasons")
            if isinstance(reasons, (list, tuple)) and len(reasons):
                lines.append("**Sinais de negociação**\n" + "\n".join(f"- {r}" for r in reasons))
            st.markdown("\n\n".join(lines))
            if insight is not None:
                self.create_registry_insight(insight)

    def create_card_actions(self, listing):
        """See the ad; save and hide (signed in); more: other portal, report"""
        listing_id = listing.name
        with st.container(horizontal=True, gap="small", vertical_alignment="center",
                          wrap=False):
            if isinstance(listing["url"], str):
                portal = PORTAL_NAMES.get(listing["source"], "ZAP")
                st.link_button(
                    "Ver anúncio", listing["url"], type="primary", width="stretch",
                    help=f"Abre o anúncio no {portal}",
                )
            if st.session_state.get("user_id"):
                mark = st.session_state.user_marks.get(listing_id)
                saved, hidden = mark == users.SAVED, mark == users.HIDDEN
                st.button(
                    "", icon=":material/bookmark_added:" if saved else ":material/bookmark_add:",
                    key=f"save_{listing_id}", type="primary" if saved else "secondary",
                    help="Tirar dos salvos" if saved else "Salvar",
                    on_click=mark_listing, args=(listing_id, None if saved else users.SAVED),
                )
                st.button(
                    "", icon=":material/visibility:" if hidden else ":material/visibility_off:",
                    key=f"hide_{listing_id}",
                    help="Mostrar de novo" if hidden else "Ocultar dos resultados",
                    on_click=mark_listing, args=(listing_id, None if hidden else users.HIDDEN),
                )
            with st.popover("", icon=":material/more_horiz:", help="Mais"):
                if isinstance(listing["twin_url"], str):
                    twin_portal = PORTAL_NAMES.get(listing["twin_source"], "outro portal")
                    twin_price = listing.get("twin_price")
                    label = f"Também no {twin_portal}"
                    if pd.notna(twin_price):
                        label += f" por {format_brl(twin_price)}"
                    st.link_button(label, listing["twin_url"], icon=":material/open_in_new:",
                                   width="stretch")
                st.markdown("**Reportar um problema**")
                self.create_report_form(listing)

    def create_account_section(self):
        """Sign in with Google, or the signed-in user's name and saved searches"""
        if not auth_configured():
            return
        user = current_user()
        if user is None:
            st.button(
                "Entrar com Google", icon=":material/account_circle:", on_click=st.login,
                args=("google",), width="stretch",
                help="Salve e esconda anúncios, veja quais já abriu e guarde suas buscas.",
            )
            return
        first_name = (user["name"] or user["email"]).split()[0]
        with st.container(horizontal=True, vertical_alignment="center"):
            st.markdown(f'<p class="account-name">Olá, {html.escape(first_name)}</p>',
                        unsafe_allow_html=True, width="stretch")
            st.button("Sair", icon=":material/logout:", on_click=st.logout, key="logout",
                      type="tertiary")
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
                search_id, notify = search["search_id"], search.get("notify", False)
                with st.container(horizontal=True, vertical_alignment="center", gap="small"):
                    st.markdown(f"[{search['name']}]({search_link(search['params'])})",
                                width="stretch")
                    st.button(
                        "", key=f"notify_search_{search_id}",
                        icon=":material/notifications_active:" if notify
                        else ":material/notifications_off:",
                        help="Alertas por e-mail ligados: clique para desligar" if notify
                        else "Alertas por e-mail desligados: clique para ligar",
                        type="tertiary", on_click=self.set_search_notify,
                        args=(search_id, not notify),
                    )
                    st.button(
                        "", icon=":material/delete:", key=f"delete_search_{search_id}",
                        help="Apagar esta busca", on_click=self.delete_search,
                        args=(search_id,), type="tertiary",
                    )
            name = st.text_input(
                "Nome da busca", max_chars=users.MAX_NAME_LENGTH, key="search_name",
                placeholder="Ex.: 2 quartos em Pinheiros",
            )
            notify = st.checkbox(
                "Avisar por e-mail", value=True, key="search_notify",
                help="Toda semana, um e-mail com os imóveis novos desta busca",
            )
            if st.button("Salvar a busca atual", icon=":material/bookmark_add:",
                         disabled=not name.strip(), key="save_search"):
                params = {key: st.query_params.get_all(key) for key in st.query_params}
                params = {key: values[0] if len(values) == 1 else values
                          for key, values in params.items() if key != "revisar"}
                with db_manager.get_transaction() as conn:
                    saved = users.save_search(conn, st.session_state.user_id, name, params,
                                              notify=notify)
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
    def set_search_notify(search_id, notify):
        st.session_state.searches_changed = True
        with db_manager.get_transaction() as conn:
            users.set_notify(conn, st.session_state.user_id, search_id, notify)
            st.session_state.user_searches = users.saved_searches(conn, st.session_state.user_id)
        st.toast("Alertas ligados" if notify else "Alertas desligados",
                 icon=":material/notifications:")

    @staticmethod
    def delete_search(search_id):
        st.session_state.searches_changed = True
        with db_manager.get_transaction() as conn:
            users.delete_search(conn, st.session_state.user_id, search_id)
            st.session_state.user_searches = users.saved_searches(conn, st.session_state.user_id)

    def create_registry_insight(self, insight):
        """The building's or street stretch's registered sales, inside a card's details"""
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
        st.markdown("**Vendas registradas na Prefeitura**")
        lines = [registry.summary_line(insight)]
        building = registry.building_line(insight)
        if building:
            lines.append(building)
        lines.extend(f"Venda em {line}" for line in registry.recent_sales_lines(insight))
        st.markdown("\n".join(f"- {line}" for line in lines))
        st.caption(source)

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

    @staticmethod
    def create_stop_alerts_page(token):
        """
        The page an alert email's stop link opens: every alert of that user
        is turned off. Streamlit runs only in a browser, so mail scanners
        that fetch the link do not turn anything off.
        """
        with db_manager.get_transaction() as conn:
            stopped = users.stop_alerts(conn, token)
        with st.columns([1, 2, 1])[1]:
            st.title("Alertas por e-mail")
            if stopped is None:
                st.error("Link inválido. Entre no Buskasa e desligue os alertas em Minhas buscas.")
            else:
                st.success("Pronto: você não vai mais receber alertas do Buskasa por e-mail.")
                st.caption("Para voltar a receber, entre e ligue o sino das buscas em "
                           "Minhas buscas.")
            st.link_button("Abrir o Buskasa", "/", type="primary")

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


def icon(name):
    """A Material icon inside the cards' own HTML"""
    return f'<span class="bk-icon">{name}</span>'


def card_header_html(listing, insight, is_sale, seen=False, highlighted=False):
    """
    A card's top: photo with the discount on it, price, where and what it
    is, and labels for its signs. HTML, so labels wrap instead of being cut.
    """
    esc = html.escape
    below = listing.get("below_median_pct")
    deal = (
        f'<span class="bk-deal">{icon("trending_down")}{below:.0f}% abaixo do bairro</span>'
        if pd.notna(below) and below > 0 else ""
    )
    flags = []
    if highlighted:
        flags.append(f'<span class="bk-flag bk-flag-selected">{icon("location_on")}Selecionado no mapa</span>')
    if seen:
        flags.append(f'<span class="bk-flag">{icon("visibility")}Já visto</span>')
    flags_html = f'<div class="bk-flags">{"".join(flags)}</div>' if flags else ""
    if isinstance(listing.get("photo_url"), str):
        # ZAP refuses photos asked for from other sites, so the browser must
        # not say which page the picture is for
        photo = (
            f'<img src="{esc(card_photo_url(listing["photo_url"]))}" '
            'referrerpolicy="no-referrer" loading="lazy" alt="">'
        )
    else:
        photo = f'<div class="bk-no-photo">{icon("home")}</div>'

    kind = "Casa" if listing.get("unit_type") in UNIT_TYPE_FAMILIES["HOME"] else "Apartamento"
    street = listing.get("street_address")
    where = esc(str(listing["neighborhood"]))
    if isinstance(street, str) and street:
        where += f' · <span class="bk-street">{esc(street)}</span>'
    # Each fact stays on one line; only the dots between them may break
    facts = " · ".join(fact.replace(" ", "\u00a0") for fact in [
        kind,
        f"{listing['total_area_m2']:.0f} m²",
        bedrooms_text(listing["bedrooms"]),
        f"{format_brl(listing['price_per_area'])}/m²",
    ])

    chips = []
    level = listing.get("negotiation_level")
    if isinstance(level, str):
        tone = "violet" if level == negotiation.HIGH else "blue"
        word = "alta" if level == negotiation.HIGH else "média"
        chips.append(f'<span class="bk-chip bk-{tone}">{icon("handshake")}Margem para negociar {word}</span>')
    if insight is not None:
        badge = registry.gap_badge(insight)
        if badge:
            text_, tone = badge
            chips.append(f'<span class="bk-chip bk-{tone}">{icon("account_balance")}{esc(text_)}</span>')
    if listing.get("is_remodeled") is True:
        chips.append(f'<span class="bk-chip bk-gray">{icon("format_paint")}Reformado</span>')
    chips_html = f'<div class="bk-chips">{"".join(chips)}</div>' if chips else ""

    return (
        f'<div class="bk-card">'
        f'<div class="bk-photo">{photo}{deal}{flags_html}</div>'
        f'<div class="bk-price">{format_brl(listing["price"])}'
        f'{"" if is_sale else "<small> /mês</small>"}</div>'
        f'<div class="bk-where">{where}</div>'
        f'<div class="bk-facts">{facts}</div>'
        f"{chips_html}</div>"
    )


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
            # Open on a computer, folded on a phone so the map shows first
            initial_sidebar_state="auto",
            menu_items={
                "Get help": "https://www.linkedin.com/in/pedro-figueiredo-77377872/",
            },
        )

    def format_app_layout(self):
        with open("assets/style.css") as f:
            st.markdown(f"<style>{f.read()}</style>", unsafe_allow_html=True)
