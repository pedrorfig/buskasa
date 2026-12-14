"""
Street names compared across sources: the city's ITBI records abbreviate
("AV VER JOSE DINIZ"), the ads spell out ("Avenida Vereador José Diniz").
Both reduce to the same key. Used by the ITBI loader and by the app, which
does not install the loader's dependencies.
"""
import re
import unicodedata

# Registered sales are also summed up per stretch of this many street numbers
# (São Paulo numbers buildings by metres from the street's start)
STRETCH_NUMBERS = 200

# Street types, titles and joining words, left out of a street's key so that
# "AV VER JOSE DINIZ" and "Avenida Vereador José Diniz" match
IGNORED_WORDS = {
    # Types
    "R", "RUA", "AV", "AVENIDA", "AL", "ALAMEDA", "PC", "PCA", "PRACA", "TV", "TRAV", "TRAVESSA",
    "EST", "ESTRADA", "LGO", "LG", "LARGO", "VD", "VIADUTO", "PQ", "PARQUE", "VL", "VILA",
    "ROD", "RODOVIA", "PSG", "PASSAGEM", "VIELA", "ESC", "ESCADARIA", "PTE", "PONTE",
    "PRQ", "JD", "JARDIM", "BC", "BECO", "LAD", "LADEIRA", "PAT", "PATIO", "CJ", "CONJUNTO",
    # Titles
    "DR", "DRA", "DOUTOR", "DOUTORA", "PROF", "PROFA", "PROFESSOR", "PROFESSORA",
    "GEN", "GENERAL", "CEL", "CORONEL", "DES", "DESEMBARGADOR", "ENG", "ENGENHEIRO",
    "MAL", "MARECHAL", "PRES", "PRESIDENTE", "SEN", "SENADOR", "DEP", "DEPUTADO",
    "VER", "VEREADOR", "BRIG", "BRIGADEIRO", "CAP", "CAPITAO", "MIN", "MINISTRO",
    "MAJ", "MAJOR", "TEN", "TENENTE", "SGT", "SARGENTO", "ALM", "ALMIRANTE", "CMTE",
    "COMANDANTE", "CONS", "CONSELHEIRO", "COM", "COMENDADOR", "PE", "PADRE", "FR", "FREI",
    "MONS", "MONSENHOR", "ARQ", "ARQUITETO", "JORN", "JORNALISTA", "EMB", "EMBAIXADOR",
    "BAR", "BARAO", "BARONESA", "VISC", "VISCONDE", "VISCONDESSA", "CDE", "CONDE",
    "CDSSA", "CONDESSA", "MQ", "MARQUES", "MARQUESA", "GOV", "GOVERNADOR", "PREF",
    "PREFEITO", "MTO", "MAESTRO", "IRMA", "IRMAO", "D", "DOM", "DONA", "SR", "SRA",
    "STA", "SANTA", "STO", "SANTO", "S", "SAO", "N", "NS", "NOSSA", "SENHORA",
    # Joining words
    "DE", "DA", "DO", "DAS", "DOS", "E", "A", "O",
}


def words(name):
    """Upper case words without accents or punctuation"""
    name = unicodedata.normalize("NFKD", str(name or "").upper())
    name = "".join(c for c in name if not unicodedata.combining(c))
    return re.sub(r"[^A-Z0-9]+", " ", name).split()


def street_key(name):
    """
    A street's name reduced to the words that tell it apart, the same for
    the city's abbreviations and the ads' full names:
    "AV VER JOSE DINIZ" -> "JOSE DINIZ" <- "Avenida Vereador José Diniz"
    """
    kept = [w for w in words(name) if w not in IGNORED_WORDS]
    # A street named only by ignored words ("Rua Dona Ana" is fine, "Praça
    # da Sé" keeps "SE") keeps them all rather than collapse to nothing
    return " ".join(kept) or " ".join(words(name))
