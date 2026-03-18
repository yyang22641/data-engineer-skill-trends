from __future__ import annotations

import pandas as pd
import streamlit as st
from dotenv import load_dotenv

from src.load.snowflake_connection import connect_from_env, get_missing_required_env_vars, infer_auth_mode_from_env


def get_missing_env_vars() -> list[str]:
    return get_missing_required_env_vars(infer_auth_mode_from_env())


def get_conn():
    return connect_from_env(schema_override="ANALYTICS")


def load_data():
    with get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                select skill, latest_month, latest_posting_count, prev_month_posting_count, mom_growth_pct
                from analytics.skill_trends_summary
                order by latest_posting_count desc
                limit 50
                """
            )
            trend_rows = cur.fetchall()
            trend_cols = [c[0] for c in cur.description]

            cur.execute(
                """
                select month_start, skill, posting_count
                from analytics.skill_frequency_by_month
                where skill in ('python', 'sql', 'snowflake', 'spark', 'airflow')
                order by month_start, skill
                """
            )
            freq_rows = cur.fetchall()
            freq_cols = [c[0] for c in cur.description]

            cur.execute(
                """
                select
                  round(100.0 * avg(case when array_size(skills_array) > 0 then 1 else 0 end), 2) as required_skill_coverage_pct,
                  round(100.0 * avg(case when array_size(optional_skills_array) > 0 then 1 else 0 end), 2) as optional_skill_presence_pct,
                  round(100.0 * avg(case when array_size(negated_skills_array) > 0 then 1 else 0 end), 2) as negated_skill_presence_pct
                from clean.job_postings
                """
            )
            signal_summary_row = cur.fetchone()
            signal_summary_cols = [c[0] for c in cur.description]

    trends = pd.DataFrame(trend_rows, columns=trend_cols)
    freq = pd.DataFrame(freq_rows, columns=freq_cols)
    signal_summary = pd.DataFrame([signal_summary_row], columns=signal_summary_cols)
    return trends, freq, signal_summary


def main() -> None:
    load_dotenv()

    st.set_page_config(page_title="DE Skill Trends", layout="wide")
    st.title("Data Engineer Skill Trends")

    missing = get_missing_env_vars()
    if missing:
        st.error(
            "Missing Snowflake environment variables: "
            + ", ".join(missing)
            + ". Configure .env before launching the dashboard."
        )
        st.stop()

    trends, freq, signal_summary = load_data()

    st.subheader("Top Skills (Latest Month)")
    st.dataframe(trends, use_container_width=True)

    st.subheader("Skill Signal Coverage")
    st.dataframe(signal_summary, use_container_width=True)

    st.subheader("Selected Skill Trends")
    if not freq.empty:
        pivot = freq.pivot(index="MONTH_START", columns="SKILL", values="POSTING_COUNT").fillna(0)
        st.line_chart(pivot)
    else:
        st.info("No data available in analytics.skill_frequency_by_month")


if __name__ == "__main__":
    main()
