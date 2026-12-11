"""
Unit types each search brings back, as ZAP labels them on each listing.

A search for APARTMENT also returns flats, penthouses and lofts, and one for
HOME returns two-storey, condominium and village houses. The ETL compares and
deactivates listings within these families, and the app filters on them.
Kept free of ETL dependencies so the app can import it.
"""

UNIT_TYPE_FAMILIES = {
    "APARTMENT": ("APARTMENT", "FLAT", "PENTHOUSE", "LOFT"),
    "HOME": ("HOME", "TWO_STORY_HOUSE", "CONDOMINIUM", "VILLAGE_HOUSE"),
}
