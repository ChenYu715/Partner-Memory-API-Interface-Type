import requests
import streamlit as st

BACKEND_URL = "http://127.0.0.1:8000/api/chat"

st.set_page_config(page_title="赛博潜意识：尘雨")
st.title("赛博潜意识：尘雨")

if "messages" not in st.session_state:
    st.session_state.messages = []

for msg in st.session_state.messages:
    with st.chat_message(msg["role"]):
        st.markdown(msg["content"])

user_input = st.chat_input("和尘雨说点什么……")

if user_input:
    st.session_state.messages.append({"role": "user", "content": user_input})
    with st.chat_message("user"):
        st.markdown(user_input)
    try:
        resp = requests.post(BACKEND_URL, json={"message": user_input}, timeout=120)
        resp.raise_for_status()
        reply = resp.json().get("reply", "（后端没有返回回复）")
    except Exception as e:
        reply = f"⚠️ 连不上后端（{BACKEND_URL}）：{e}"
    st.session_state.messages.append({"role": "assistant", "content": reply})
    with st.chat_message("assistant"):
        st.markdown(reply)
