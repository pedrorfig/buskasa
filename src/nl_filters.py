"""
Filters from a sentence: "2 quartos perto de parque até 900 mil em
Pinheiros" becomes the same link words the sidebar writes (bairro, quartos,
preco_max, verde...), so the app applies them as if they had been clicked.

One Claude call per new sentence, with the answer held to a JSON schema whose
choices are the city's real neighbourhoods and the filters' own values. Claude
never writes SQL, and what it returns is checked again here before use.

Answers are cached by the sentence (as a hash, the text is not stored), and
calls are capped per visitor, per signed-in user and for the whole app per
day, so the cost has a ceiling. Without an Anthropic API key the feature is
off.
"""
import hashlib
import json
import logging
import os
import unicodedata
from datetime import datetime, timezone

from sqlalchemy import text

from src import filters

logger = logging.getLogger(__name__)

# Model and limits can be changed in the app's secrets or environment
DEFAULT_MODEL = "claude-haiku-5-5"
# Models the API can rerun on a substitute when they decline (Haiku can't)
FALLBACK_MODEL_PREFIXES = ("claude-opus-5", "claude-sonnet-5-5", "claude-sonnet-5-6",
                           "claude-fable-5", "claude-mythos-5")
# Calls to Claude (cache hits don't count): one browser session, one
# signed-in user per day, and the whole app per day
MAX_PER_SESSION = 10
MAX_PER_USER_PER_DAY = 30
MAX_PER_DAY = 200
MAX_QUERY_LENGTH = 300
# Bumped when the prompt or the schema changes, so old cached answers are
# not reused
PROMPT_VERSION = 1
# How long a cached answer is reused
CACHE_DAYS = 30

CITY_WORDS = {city: word for word, city in filters.CITY_PARAMS.items()}
BUSINESS_WORDS = {business: word for word, business in filters.BUSINESS_PARAMS.items()}

SYSTEM_PROMPT = """\
You turn a home hunter's request, written in Brazilian Portuguese, into the \
search filters of Buskasa, a site that shows homes for sale or rent priced \
below their neighbourhood's median, in São Paulo and Rio de Janeiro.

Fill only the filters the request asks for, and leave every other filter \
empty (null, an empty list or false). Never add a filter the person did not \
ask for, even one that seems sensible.

The filters:
- bairros: neighbourhoods by name, only from the allowed list. A nearby \
landmark or region that clearly means listed neighbourhoods may be mapped to \
them (for example "perto da Paulista" to the listed neighbourhoods along it); \
when in doubt, leave it out and list the wish under nao_atendido.
- tipo_via: the kind of street, only from the allowed list ("rua" for a quiet \
street rather than an avenue, for example).
- imovel: "apartamentos" or "casas", only when the request names one.
- quartos_min: the least number of bedrooms ("2 quartos" means 2 or more).
- area_min_m2, area_max_m2: area in square metres.
- preco_max: the highest price in reais, as a whole number. "900 mil" is \
900000, "1,2 milhão" is 1200000. For rentals it is the monthly rent \
("até 4 mil" is 4000).
- preco_m2_max: the highest price per square metre in reais.
- verde: how green the street is, from satellite images of trees. \
"arborizado" for a leafy street or one near a park or green area, "urbano" \
for a built-up one, "balanceado" for in between.
- movimento: how many bus lines pass nearby, a sign of traffic and noise. \
"muito-calmo" and "calmo" for a quiet place, "movimentado" and "agitado" for \
a busy one or good bus access.
- negociacao: how much room the price seems to leave for negotiation, from \
time on the market, price cuts and registered sales. "medio" means medium or \
high, "alto" means high only.
- reformado: true only when the person wants a renovated home.
- cidade, negocio: only when the request names a city or says whether to buy \
("comprar") or rent ("alugar"); otherwise null.
- nao_atendido: short phrases, in Portuguese, for each part of the request no \
filter can express (for example "perto do metrô", "com varanda", "aceita \
pets"). Empty when everything was covered.
"""


def enabled():
    """Whether an Anthropic API key is set, so the feature can run"""
    return bool(api_key())


def api_key():
    try:
        import streamlit as st
        key = st.secrets.get("ANTHROPIC_API_KEY")
        if key:
            return key
    except Exception:  # no secrets file, or not in Streamlit
        pass
    return os.getenv("ANTHROPIC_API_KEY")


def setting(name, default):
    """A setting from the app's secrets or the environment, else the default"""
    value = None
    try:
        import streamlit as st
        value = st.secrets.get(name)
    except Exception:
        pass
    value = value or os.getenv(name)
    if value is None:
        return default
    return type(default)(value)


def normalize(query):
    """The sentence as compared for the cache: lower case, no accents, single spaces"""
    query = unicodedata.normalize("NFKD", query.lower())
    query = "".join(c for c in query if not unicodedata.combining(c))
    return " ".join(query.split())


def cache_key(query, city, business_type, model):
    raw = json.dumps([normalize(query), city, business_type, model, PROMPT_VERSION])
    return hashlib.sha256(raw.encode()).hexdigest()


def nullable(schema):
    return {"anyOf": [schema, {"type": "null"}]}


def schema(neighborhoods, location_types):
    """The answer's JSON schema, with the city's own choices"""
    def choices(values):
        return {"type": "array", "items": {"type": "string", "enum": sorted(values)}}

    properties = {
        "bairros": choices(neighborhoods) if neighborhoods else {
            "type": "array", "items": {"type": "string"}},
        "tipo_via": choices(location_types) if location_types else {
            "type": "array", "items": {"type": "string"}},
        "imovel": nullable({"type": "string", "enum": list(filters.UNIT_TYPE_PARAMS)}),
        "quartos_min": nullable({"type": "integer"}),
        "area_min_m2": nullable({"type": "number"}),
        "area_max_m2": nullable({"type": "number"}),
        "preco_max": nullable({"type": "number"}),
        "preco_m2_max": nullable({"type": "number"}),
        "verde": choices(filters.GREEN_DENSITY_PARAMS),
        "movimento": choices(filters.MOVEMENT_PARAMS),
        "negociacao": nullable({"type": "string", "enum": list(filters.NEGOTIATION_PARAMS)}),
        "reformado": {"type": "boolean"},
        "cidade": nullable({"type": "string", "enum": list(filters.CITY_PARAMS)}),
        "negocio": nullable({"type": "string", "enum": list(filters.BUSINESS_PARAMS)}),
        "nao_atendido": {"type": "array", "items": {"type": "string"}},
    }
    return {
        "type": "object",
        "properties": properties,
        "required": list(properties),
        "additionalProperties": False,
    }


def to_params(answer, neighborhoods, location_types):
    """
    Claude's answer as link words, checked again: unknown names, impossible
    numbers and other values are dropped. Returns (params, unmet wishes).
    """
    params = {}

    def clean(values, allowed):
        if not isinstance(values, list):
            return []
        return [v for v in values if isinstance(v, str) and v in allowed]

    def number(value, low=1):
        try:
            value = float(value)
        except (TypeError, ValueError):
            return None
        return int(round(value)) if value >= low else None

    for name, values, allowed in (
        ("bairro", answer.get("bairros"), set(neighborhoods)),
        ("local", answer.get("tipo_via"), set(location_types)),
        ("verde", answer.get("verde"), set(filters.GREEN_DENSITY_PARAMS)),
        ("movimento", answer.get("movimento"), set(filters.MOVEMENT_PARAMS)),
    ):
        kept = clean(values, allowed)
        if kept:
            params[name] = kept
    if answer.get("imovel") in filters.UNIT_TYPE_PARAMS:
        params["imovel"] = [answer["imovel"]]
    for name, key in (("quartos", "quartos_min"), ("area_min", "area_min_m2"),
                      ("area_max", "area_max_m2"), ("preco_max", "preco_max"),
                      ("m2_max", "preco_m2_max")):
        value = number(answer.get(key))
        if value is not None:
            params[name] = value
    if params.get("area_min") and params.get("area_max") and \
            params["area_min"] > params["area_max"]:
        params.pop("area_max")
    if answer.get("negociacao") in filters.NEGOTIATION_PARAMS:
        params["negociacao"] = answer["negociacao"]
    if answer.get("reformado") is True:
        params["reformado"] = "sim"
    for key in ("cidade", "negocio"):
        allowed = filters.CITY_PARAMS if key == "cidade" else filters.BUSINESS_PARAMS
        if answer.get(key) in allowed:
            params[key] = answer[key]

    unmet = [str(w).strip()[:60] for w in answer.get("nao_atendido") or []
             if isinstance(w, str) and w.strip()][:5]
    return params, unmet


def fallback_options(model):
    """
    If the model declines, the API runs the request on Anthropic's recommended
    substitute instead of returning the refusal, where the model allows it
    """
    if not model.startswith(FALLBACK_MODEL_PREFIXES):
        return {}
    return {"betas": ["server-side-fallback-2026-07-01"], "fallbacks": "default"}


def ask_claude(query, city, business_type, neighborhoods, location_types, model, client=None):
    """One call to Claude. Returns the answer as a dict, or raises InterpretError."""
    import anthropic

    client = client or anthropic.Anthropic(api_key=api_key(), max_retries=2, timeout=30.0)
    business = "comprar" if business_type == "SALE" else "alugar"
    try:
        response = client.beta.messages.create(
            model=model,
            max_tokens=4000,
            system=SYSTEM_PROMPT,
            messages=[{
                "role": "user",
                "content": (
                    f"A pessoa está buscando para {business} em {city}.\n\n"
                    f"Pedido: {query}"
                ),
            }],
            output_config={
                "effort": "low",
                "format": {"type": "json_schema",
                           "schema": schema(neighborhoods, location_types)},
            },
            **fallback_options(model),
        )
    except anthropic.RateLimitError as error:
        raise InterpretError("busy") from error
    except anthropic.APIStatusError as error:
        logger.warning(f"Claude refused the filter request: HTTP {error.status_code}")
        raise InterpretError("error") from error
    except anthropic.APIConnectionError as error:
        raise InterpretError("error") from error

    if response.stop_reason != "end_turn":  # refusal, max_tokens, schema_enforcement_failed
        logger.warning(f"No usable filter answer: {response.stop_reason}")
        raise InterpretError("unclear")
    texts = [b.text for b in response.content if b.type == "text"]
    try:
        answer = json.loads(texts[-1])
    except (IndexError, ValueError) as error:
        raise InterpretError("unclear") from error
    if not isinstance(answer, dict):
        raise InterpretError("unclear")
    return answer


class InterpretError(Exception):
    """Why a sentence could not be turned into filters: busy, error, unclear, limit"""

    def __init__(self, reason):
        super().__init__(reason)
        self.reason = reason


def cached(conn, key):
    row = conn.execute(text("""
        SELECT params, unmet FROM nl_filter_queries
        WHERE query_key = :key AND created_at > now() - make_interval(days => :days)
        ORDER BY created_at DESC LIMIT 1
    """), {"key": key, "days": CACHE_DAYS}).mappings().first()
    if row is None:
        return None
    load = (lambda v: v if not isinstance(v, str) else json.loads(v))
    return load(row["params"]), load(row["unmet"])


def calls_today(conn, user_id=None):
    """Calls to Claude since midnight UTC: the whole app's, or one user's"""
    since = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
    return conn.execute(text("""
        SELECT count(*) FROM nl_filter_queries
        WHERE created_at >= :since AND (CAST(:user_id AS text) IS NULL OR user_id = :user_id)
    """), {"since": since, "user_id": user_id}).scalar()


def interpret(db, query, city, business_type, neighborhoods, location_types,
              user_id=None, session_calls=0, client=None):
    """
    Turn a sentence into link params. Returns (params, unmet wishes, whether
    Claude was called). Raises InterpretError when it can't, or when a limit
    is reached ("limit"). params never include filters outside src/filters.py.
    """
    query = " ".join(query.split())[:MAX_QUERY_LENGTH]
    if not query:
        raise InterpretError("unclear")
    model = setting("NL_FILTER_MODEL", DEFAULT_MODEL)
    key = cache_key(query, city, business_type, model)

    with db.get_connection() as conn:
        hit = cached(conn, key)
        if hit is not None:
            return hit[0], hit[1], False
        if session_calls >= setting("NL_FILTER_MAX_PER_SESSION", MAX_PER_SESSION):
            raise InterpretError("limit")
        if user_id and calls_today(conn, user_id) >= setting(
                "NL_FILTER_MAX_PER_USER_PER_DAY", MAX_PER_USER_PER_DAY):
            raise InterpretError("limit")
        if calls_today(conn) >= setting("NL_FILTER_MAX_PER_DAY", MAX_PER_DAY):
            raise InterpretError("limit")

    answer = ask_claude(query, city, business_type, neighborhoods, location_types, model,
                        client)
    params, unmet = to_params(answer, neighborhoods, location_types)
    # The neighbourhood choices were the current city's: when the sentence
    # names the other city, they don't apply there
    if params.get("cidade") and filters.CITY_PARAMS[params["cidade"]] != city:
        dropped = [params.pop(name, None) for name in ("bairro", "local")]
        if any(dropped):
            unmet.append("bairros: escolha de novo na nova cidade")
    with db.get_transaction() as conn:
        conn.execute(text("""
            INSERT INTO nl_filter_queries (query_key, params, unmet, user_id)
            VALUES (:key, CAST(:params AS jsonb), CAST(:unmet AS jsonb), :user_id)
        """), {"key": key, "params": json.dumps(params, ensure_ascii=False),
               "unmet": json.dumps(unmet, ensure_ascii=False), "user_id": user_id})
    return params, unmet, True
