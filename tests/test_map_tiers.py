from src.app_classes import bedrooms_text, deal_tier


def test_deal_tier_by_discount_to_the_neighbourhood():
    assert deal_tier(12) == "Bom"
    assert deal_tier(float("nan")) == "Bom"
    assert deal_tier(30) == "Ótimo"
    assert deal_tier(39.9) == "Ótimo"
    assert deal_tier(40) == "Excelente"


def test_bedrooms_text():
    assert bedrooms_text(1) == "1 quarto"
    assert bedrooms_text(3.0) == "3 quartos"
