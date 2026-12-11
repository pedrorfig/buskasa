"""Areas read from listing descriptions."""
import pytest

from src.area_from_text import areas_in_text, real_area_from_text


@pytest.mark.parametrize(
    "text, areas",
    [
        ("Apartamento com 120m² de área útil", [120]),
        ("Apto de 120,5 m2, reformado", [120.5]),
        ("Cobertura de 1.200 m²", [1200]),
        ("120 metros quadrados", [120]),
        ("Ótimo apartamento, 87 mts²", [87]),
        ("<p>Apto de 85&nbsp;m&sup2;</p>", [85]),
        # Parts of the home or of the building
        ("varanda gourmet de 10 m²", []),
        ("suíte com 20 m² e closet", []),
        ("sala ampla de 30m2", []),
        ("terreno de 300m², casa com 150m2", [150]),
        ("condomínio com 2.000 m² de lazer. Apto 75m²", [75]),
        ("Apartamento com 120m², varanda de 12m² e 2 vagas", [120]),
        # Counted rooms describe the home, not a part of it
        ("Apartamento de 3 quartos com 120m²", [120]),
        ("2 suítes, 3 vagas e 98 m²", [98]),
        # Distances and heights are not areas
        ("a 300 metros do metrô", []),
        ("pé direito de 3m", []),
        ("", []),
        (None, []),
    ],
)
def test_areas_in_text(text, areas):
    assert areas_in_text(text) == areas


def test_smaller_area_in_text_is_the_real_one():
    text = "Área total 180m², área privativa 140 m²"
    assert real_area_from_text(text, 198) == 140


def test_text_confirming_the_area_changes_nothing():
    assert real_area_from_text("Apartamento de 198 m²", 198) is None
    assert real_area_from_text("Apartamento amplo", 198) is None


def test_larger_or_tiny_areas_are_ignored():
    # Larger: not a smaller real area. Tiny: a room, not the home.
    assert real_area_from_text("Prédio de 5.000 m², apto 15m²", 198) is None
