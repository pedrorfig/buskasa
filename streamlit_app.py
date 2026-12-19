import streamlit as st
from src.app_classes import AppFormater, App
from dotenv import load_dotenv

load_dotenv()

app_formater = AppFormater()
app_formater.format_page()
# The look applies to every page, the welcome dialog included
app_formater.format_app_layout()
# Initialize app visualization
app = App()

# An emailed review link of a reported listing opens its own page
review_token = st.query_params.get("revisar")
if review_token:
    app.create_review_page(review_token)
    st.stop()

# An alert email's stop link turns that user's alerts off
stop_token = st.query_params.get("parar_alertas")
if stop_token:
    app.create_stop_alerts_page(stop_token)
    st.stop()

app.create_login_modal()

if (st.session_state.business_type is not None) and (st.session_state.city is not None):
    with st.spinner("Carregando anúncios..."):
        app.get_listings()
        app.create_side_bar_with_filters()
        app.load_listings_map()
