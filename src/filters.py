"""
The listing filters, as the words of a search's link (?bairro=...&quartos=2).
The app writes its filters to the link and applies them through matches();
saved searches keep the same words, so a search's email alert finds exactly
the listings its link shows.

Only the filters a link names apply: an absent one keeps every listing,
those with a blank value included.
"""
import pandas as pd

from src import negotiation
from src.cross_source import PORTAL_NAMES
from src.unit_types import UNIT_TYPE_FAMILIES

# What a link may say in its query string, as ?cidade=...&negocio=...
CITY_PARAMS = {"sao-paulo": "São Paulo", "rio-de-janeiro": "Rio de Janeiro"}
BUSINESS_PARAMS = {"comprar": "SALE", "alugar": "RENTAL"}

# Filters a link may carry, as words people can read in the address
UNIT_TYPE_PARAMS = {"apartamentos": "Apartamentos", "casas": "Casas"}
UNIT_TYPE_GROUPS = {"Apartamentos": "APARTMENT", "Casas": "HOME"}
GREEN_DENSITY_PARAMS = {
    "urbano": "Pouco Verde",
    "balanceado": "Moderadamente Verde",
    "arborizado": "Bastante Verde",
}
MOVEMENT_PARAMS = {
    "muito-calmo": "Muito Calmo",
    "calmo": "Calmo",
    "movimentado": "Movimentado",
    "agitado": "Agitado",
}
# Link word -> portal name; the words are the sources' own keys
PORTAL_PARAMS = PORTAL_NAMES
# Link word -> the lowest negotiation level shown
NEGOTIATION_PARAMS = {"medio": negotiation.MEDIUM, "alto": negotiation.HIGH}


def values(params, name):
    """A link parameter as a list of strings: one value or several"""
    value = params.get(name)
    if value in (None, "", []):
        return []
    if isinstance(value, (list, tuple)):
        return [str(v) for v in value if v not in (None, "")]
    return [str(value)]


def number(params, name):
    """A link parameter as a number, or None when absent or not a number"""
    found = values(params, name)
    try:
        return float(found[0]) if found else None
    except ValueError:
        return None


def matches(listings, params):
    """Which listings a link's filters keep, as a boolean Series"""
    keep = pd.Series(True, index=listings.index)

    neighborhoods = values(params, "bairro")
    if neighborhoods:
        keep &= listings["neighborhood"].isin(neighborhoods)
    location_types = values(params, "local")
    if location_types:
        keep &= listings["location_type"].isin(location_types)

    # Apartments or houses; both, or neither, keep every listing
    groups = {UNIT_TYPE_GROUPS[UNIT_TYPE_PARAMS[w]] for w in values(params, "imovel")
              if w in UNIT_TYPE_PARAMS}
    if len(groups) == 1:
        keep &= listings["unit_type"].isin(UNIT_TYPE_FAMILIES[groups.pop()])

    bedrooms = number(params, "quartos")
    if bedrooms is not None:
        keep &= listings["bedrooms"] >= bedrooms
    for name, column, compare in (
        ("area_min", "total_area_m2", "ge"),
        ("area_max", "total_area_m2", "le"),
        ("preco_max", "price", "le"),
        ("m2_max", "price_per_area", "le"),
    ):
        limit = number(params, name)
        if limit is not None:
            keep &= getattr(listings[column], compare)(limit)

    green = [GREEN_DENSITY_PARAMS[w] for w in values(params, "verde") if w in GREEN_DENSITY_PARAMS]
    if green:
        keep &= listings["green_density_grouped"].isin(green)
    movement = [MOVEMENT_PARAMS[w] for w in values(params, "movimento") if w in MOVEMENT_PARAMS]
    if movement:
        keep &= listings["n_nearby_bus_lanes_grouped"].isin(movement)
    if "sim" in values(params, "reformado"):
        keep &= listings["is_remodeled"] == True  # noqa: E712 (NULL counts as no)
    # A home on several portals is shown once, as one of its ads; it is
    # kept when any of its portals is chosen
    portals = {w for w in values(params, "portal") if w in PORTAL_PARAMS}
    if portals:
        keep &= listings["portals"].map(lambda on: bool(portals.intersection(on)))
    level = NEGOTIATION_PARAMS.get(next(iter(values(params, "negociacao")), None))
    if level:
        keep &= listings["negotiation_points"] >= negotiation.LEVEL_POINTS[level]
    return keep
