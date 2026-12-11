"""
Read the area of a property from its free-text description.

Some listings advertise a larger area than the one their description gives,
which makes their price per m² look cheaper than it is. These functions find
the areas the text mentions, leaving out those that belong to a part of the
property or of the building (a balcony, the plot, the common areas...).
Kept free of ETL dependencies so they are easy to test.
"""
import html
import re
import unicodedata

# Smallest area taken as that of a whole home rather than of a room
MIN_HOME_AREA_M2 = 20

# 120m², 120 m2, 120,5 m², 1.200 m², 120 mts², 120 metros quadrados...
# Plain "metros" is left out: "a 300 metros do metrô" is a distance.
_AREA = re.compile(
    r"(?<![\d.,])(\d{1,3}(?:\.\d{3})+|\d+)(?:,(\d{1,2}))?"
    r"\s*(?:m²|m2|mts?\s*²|mts?2|metros?\s*quadrados|metros?\s*²)(?![a-z0-9])",
    re.IGNORECASE,
)

# Words naming a part of the home, or of the building, whose own area
# a description often gives. Compared without accents, in lower case.
_PARTS = (
    "varanda", "sacada", "terraco", "quintal", "jardim", "terreno", "lote",
    "lazer", "area comum", "areas comuns", "condominio", "garagem", "vaga",
    "deposito", "sala", "living", "quarto", "suite", "dormitorio", "cozinha",
    "banheiro", "lavabo", "closet", "piscina", "rooftop", "salao", "academia",
    "churrasqueira", "gourmet", "escritorio", "loja", "edicula",
)
_PART_BEFORE = re.compile(r"\b(?:" + "|".join(_PARTS) + r")s?\b")
# "15m² de varanda", "300 m² de terreno", "80m² de área de lazer"
_PART_AFTER = re.compile(
    r"^\s*(?:de|do|da|dos|das|no|na)?\s*(?:area\s+(?:de\s+|do\s+|da\s+)?)?(?:"
    + "|".join(_PARTS) + r")s?\b"
)
# The part of the text before a mention that still belongs to its clause
_CLAUSE_BREAK = re.compile(r"[.;:!?,\n|•\-–—()]")


def _normalise(text):
    """Lower case, without accents, so "Terraço" matches "terraco"."""
    text = unicodedata.normalize("NFKD", text)
    return "".join(c for c in text if not unicodedata.combining(c)).lower()


def clean_description(text):
    """Description as plain text: HTML entities decoded and tags removed."""
    if not text:
        return ""
    text = html.unescape(str(text))
    return re.sub(r"<[^>]+>", "\n", text)


def _names_a_part(clause):
    """
    Whether the words before an area name the part it measures, as in
    "varanda gourmet de 15m²" or "suíte com 20 m²". A counted part, as in
    "3 quartos e 120m²", describes the home instead.
    """
    for match in _PART_BEFORE.finditer(clause):
        if not re.search(r"\d\s*$", clause[:match.start()]):
            return True
    return False


def _number(integer_part, decimal_part):
    value = float(integer_part.replace(".", ""))
    if decimal_part:
        value += float(f"0.{decimal_part}")
    return value


def areas_in_text(text):
    """
    Areas in m² that a description gives for the whole home, in the order
    they appear. Areas of rooms, balconies, plots or common areas are left
    out.
    """
    text = clean_description(text)
    # The m² sign must survive the accent removal, so it is matched on the
    # original text; NFKD would turn "²" into "2", which the pattern accepts
    areas = []
    for match in _AREA.finditer(text):
        before = _normalise(text[max(0, match.start() - 40):match.start()])
        clause = _CLAUSE_BREAK.split(before)[-1]
        after = _normalise(text[match.end():match.end() + 40])
        if _names_a_part(clause) or _PART_AFTER.search(after):
            continue
        areas.append(_number(match.group(1), match.group(2)))
    return areas


def real_area_from_text(text, advertised_area):
    """
    The area a description gives when it is smaller than the advertised one:
    the smallest of the home's areas it mentions that is at least
    MIN_HOME_AREA_M2. None when the description confirms the advertised area
    or gives none.
    """
    smaller = [
        area for area in areas_in_text(text)
        if MIN_HOME_AREA_M2 <= area < advertised_area
    ]
    return min(smaller) if smaller else None
