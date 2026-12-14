"""Temporary: does ViaCEP give ZIP codes' street-number ranges? (public ZIPs, ranges only)"""
import time
import requests

# Public ZIP codes on long avenues, which are split by number range
ZIPS = ["01310100", "01310200", "01311000", "04538133", "05422010", "22021001", "01452000"]
for zip_code in ZIPS:
    try:
        response = requests.get(f"https://viacep.com.br/ws/{zip_code}/json/",
                                headers={"User-Agent": "Buskasa/1.0"}, timeout=15)
        body = response.json() if response.ok else {}
        print(f"viacep {zip_code}: HTTP {response.status_code}, complemento={body.get('complemento')!r}, "
              f"keys={sorted(body)}")
    except Exception as error:
        print(f"viacep {zip_code}: {type(error).__name__}: {error}")
    time.sleep(0.5)
