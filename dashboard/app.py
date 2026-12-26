from html import escape
import json
from pathlib import Path

import altair as alt
import pandas as pd
import streamlit as st

from research import (
    AMOUNTS, METRICS, RATIOS, STATEMENTS, amount, common_index, company_labels,
    filing_url, listings, period_label, read_research,
)

from snapshot_feed import REFRESH_SECONDS, SnapshotFeed


HERE = Path(__file__).resolve().parent
SNAPSHOT = HERE.parent / "data" / "dashboard" / "research_snapshot.zip"
VIEWS = ["Company Intelligence", "Comparative Research", "Data Intelligence"]
INK = "#303b35"
QUIET = "#5f6258"
GRID = "#ded9ce"
SERIES = ["#315e50", "#a74f35", "#585681", "#84630f", "#35617c"]
STATUSES = {
    "pass": "Pass",
    "review": "Review",
    "concept_mismatch": "Concept mismatch",
    "missing_values": "Missing values",
    "incomplete_quarters": "Incomplete quarters",
    "period_mismatch": "Period mismatch",
}


@st.cache_data(show_spinner=False)
def load_snapshot(path, modified_ns):
    return read_research(path)


@st.cache_resource
def public_feed():
    return SnapshotFeed(read_research)


def heading(title, detail="", symbol=""):
    ticker = f' <span class="desk-symbol">{escape(symbol)}</span>' if symbol else ""
    st.html(f'<div class="desk-heading"><h1>{escape(title)}{ticker}</h1><p>{escape(detail)}</p></div>')


def section(title, detail=""):
    detail_html = f"<p>{escape(detail)}</p>" if detail else ""
    st.html(f'<div class="section-heading"><h2>{escape(title)}</h2>{detail_html}</div>')


def tape(items):
    metrics = []
    for label, value, detail, tone in items:
        metrics.append(
            f'<div><small>{escape(label)}</small><strong>{escape(value)}</strong>'
            f'<span class="{tone}">{escape(detail)}</span></div>'
        )
    st.html(f'<div class="tape">{"".join(metrics)}</div>')


def range_filter(frame, years, latest_year=None):
    if years == "All" or frame.empty:
        return frame
    latest_year = frame["fiscal_year"].max() if latest_year is None else latest_year
    return frame[frame["fiscal_year"].ge(latest_year - int(years.split()[0]) + 1)]


def fiscal_series(frame):
    series = frame.sort_values(["cik", "period_end"]).copy()
    series["period_label"] = series.apply(period_label, axis=1)
    series["period_key"] = series["fiscal_year"]
    if series["fiscal_quarter"].notna().any():
        series["period_key"] = series["fiscal_year"] * 4 + series["fiscal_quarter"]
    return series


def trend(frame, column, measure, labels=None, compare=False):
    chart = frame.copy()
    percent = measure in RATIOS and column != "indexed"
    units = "Index · base 100" if column == "indexed" else ("Percent" if percent else "USD")
    chart["display_value"] = (
        chart[column].map("{:.1f}".format) if column == "indexed"
        else chart[column].map(lambda value: amount(value, percent))
    )
    chart["method"] = chart["metric_sources"].map(
        lambda src: json.loads(src or "{}").get(measure, {}).get("value_method", "").capitalize()
    )
    if measure in RATIOS:
        chart["method"] = "Gold calculation"

    starts_segment = (
        chart[column].isna()
        | chart.groupby("cik")[column].shift().isna()
        | chart.groupby("cik")["period_key"].diff().gt(1)
    )
    is_revenue = measure in {"revenue", "revenue_growth_yoy"}
    chart["proxy"] = chart["revenue_is_contract_proxy"].fillna(False) if is_revenue else False
    if is_revenue:
        previous = chart.groupby("cik")["revenue_concept"].shift()
        starts_segment |= chart["revenue_concept"].ne(previous).fillna(True)
    chart["segment"] = starts_segment.groupby(chart["cik"]).cumsum()
    chart = chart.dropna(subset=[column])
    if chart.empty:
        st.info(f"No values for {METRICS[measure].lower()} in this selection.")
        return

    tooltips = [
        alt.Tooltip("period_label:N", title="Fiscal period"),
        alt.Tooltip("period_end:T", title="Period ended", format="%b %d, %Y"),
        alt.Tooltip("display_value:N", title=METRICS[measure]),
        alt.Tooltip("method:N", title="Method"),
    ]
    if is_revenue:
        tooltips.append(alt.Tooltip("revenue_concept:N", title="Revenue concept"))

    if compare:
        chart["issuer"] = chart["cik"].map(labels)
        options = list(labels.values())
        tooltips.insert(0, alt.Tooltip("issuer:N", title="Company"))
        x = alt.X(
            "period_label:O", title=None,
            sort=alt.SortField(field="period_key", order="ascending"),
            axis=alt.Axis(labelAngle=0, labelOverlap="greedy", labelLimit=82, tickSize=0),
        )
        color = alt.Color(
            "issuer:N", title=None,
            scale=alt.Scale(domain=options, range=SERIES[:len(options)]),
            legend=alt.Legend(orient="top", direction="horizontal", columns=2, labelLimit=220),
        )
    else:
        x = alt.X("period_end:T", title=None, axis=alt.Axis(format="%Y", tickCount="year", labelOverlap="greedy"))
        color = alt.value(SERIES[0])

    base = alt.Chart(chart).encode(
        x=x,
        y=alt.Y(
            f"{column}:Q", title=units,
            axis=alt.Axis(
                format=".0%" if percent else ("~s" if column != "indexed" else "d"),
                labelExpr='replace(datum.label, "G", "B")' if not percent and column != "indexed" else alt.Undefined,
                tickCount=6,
            ),
            scale=alt.Scale(zero=False),
        ),
        color=color,
        tooltip=tooltips,
    )
    line = base.mark_line(strokeWidth=2.7).encode(detail="segment:N")
    dots = base.mark_point(filled=True, size=46, stroke="#f9f7f2", strokeWidth=1).transform_filter("!datum.proxy")
    proxy = base.mark_point(filled=False, size=72, strokeWidth=2, opacity=1).transform_filter("datum.proxy")
    figure = (
        (line + dots + proxy).properties(height=255)
        .configure_view(stroke=None)
        .configure_axis(
            domain=False, labelColor=QUIET, labelFontSize=11, titleColor=QUIET,
            titleFontSize=11, gridColor=GRID, gridOpacity=.8, tickColor=GRID,
        )
        .configure_legend(labelColor=INK, labelFontSize=11, orient="top")
    )
    st.altair_chart(figure, width="stretch", theme=None)
    if chart["proxy"].any():
        st.caption("Hollow marks identify contract-revenue proxies. The line breaks where the revenue concept changes.")


def financial_statements(frame):
    periods = list(frame.sort_values("period_end", ascending=False).head(5).itertuples(index=False))
    corp_sources = [json.loads(row.metric_sources or "{}") for row in periods]
    headers = "".join(
        f'<th scope="col" title="{row.period_end:%b %d, %Y}">{period_label(row)}</th>' for row in periods
    )
    body = []
    for group, items in STATEMENTS.items():
        body.append(f'<tr class="statement-group"><th scope="colgroup" colspan="{1 + len(periods)}">{group}</th></tr>')
        for metric in items:
            values = []
            for row, source in zip(periods, corp_sources):
                value = getattr(row, metric)
                flag = ""
                if pd.notna(value):
                    if source.get(metric, {}).get("value_method") == "derived":
                        flag += '<sup title="Derived from cumulative filings">D</sup>'
                    if metric == "revenue" and row.revenue_is_contract_proxy is not pd.NA and row.revenue_is_contract_proxy:
                        flag += '<sup title="Contract-revenue proxy">P</sup>'
                number = "—" if pd.isna(value) else f"{value / 1_000_000:,.1f}"
                values.append(f"<td>{number}{flag}</td>")
            body.append(f'<tr><th scope="row">{AMOUNTS[metric]}</th>{"".join(values)}</tr>')
    st.html(
        '<div class="statement-scroll" tabindex="0" role="region" aria-label="Financial statements">'
        f'<table class="statement"><thead><tr><th scope="col">USD millions</th>{headers}</tr></thead>'
        f'<tbody>{"".join(body)}</tbody></table></div>'
    )
    st.caption("D = derived from cumulative filings. P = contract-revenue proxy. A dash indicates missing data.")


def trace_row(row):
    sources = json.loads(row["metric_sources"] or "{}")
    records = []
    for metric, label in AMOUNTS.items():
        source = sources.get(metric)
        if source is None:
            continue
        accession = source.get("source_accession")
        prior = source.get("prior_accession")
        records.append({
            "Statement line": label,
            "Value": amount(row[metric]),
            "SEC concept": source.get("concept"),
            "Method": source.get("value_method", "").capitalize(),
            "Filed": source.get("source_filed"),
            "SEC filing": filing_url(row["cik"], accession),
            "Prior filing": filing_url(row["cik"], prior),
        })
    if not records:
        st.info("No filing provenance was published for this period.")
        return
    st.dataframe(
        pd.DataFrame(records),
        hide_index=True, width="stretch",
        column_config={
            "SEC filing": st.column_config.LinkColumn("SEC filing", display_text="Open SEC filing"),
            "Prior filing": st.column_config.LinkColumn("Prior filing", display_text="Open prior filing"),
        },
    )
    # Filing links are also exposed as native HTML for keyboard and screen-reader access.
    links = {}
    for record in records:
        for kind in ("SEC filing", "Prior filing"):
            url = record[kind]
            if url:
                accession = url.rsplit("/", 1)[1].removesuffix("-index.htm")
                links[url] = accession
    if links:
        anchors = " · ".join(
            f'<a href="{escape(url)}" target="_blank" rel="noopener noreferrer">{escape(accession)}</a>'
            for url, accession in links.items()
        )
        st.html(f'<p class="filing-detail">EDGAR filing indexes · {anchors}</p>')


def period_picker(frame, key):
    periods = frame.sort_values("period_end", ascending=False)
    options = {
        idx: f"{period_label(row)} · {row.period_end:%b %d, %Y}"
        for idx, row in zip(periods.index, periods.itertuples(index=False))
    }
    choice = st.selectbox("Filing period", list(options), format_func=options.get, key=key)
    trace_row(periods.loc[choice])


def company_page(gold, coverage, labels):
    issuers = set(gold["cik"])
    available = {cik: label for cik, label in labels.items() if cik in issuers}
    choices = list(available)
    with st.container(key="company-controls"):
        filters = st.columns([2.6, 1.1, 1])
        issuer = filters[0].selectbox(
            "Company", choices, index=choices.index("0000320193") if "0000320193" in choices else 0,
            format_func=available.get, key="company",
        )
        company = gold[gold["cik"].eq(issuer)]
        frequencies = [freq for freq in ("Annual", "Quarterly") if freq in company["frequency"].unique()]
        frequency = filters[1].selectbox("Period", frequencies, key="company_period")
        years = filters[2].selectbox("History", ["6 years", "10 years", "All"], key="company_history")

    rows = company[company["frequency"].eq(frequency)].sort_values("period_end")
    latest = rows.iloc[-1]
    company_info = coverage.loc[coverage["cik"].eq(issuer)].iloc[0]
    exchange_list = listings(company_info["listings"])
    symbols = sorted({item["ticker"] for item in exchange_list if item.get("ticker")})
    exchanges = ", ".join(sorted({item["exchange"] for item in exchange_list if item.get("exchange")}))
    label = f"CIK {issuer} · {exchanges + ' · ' if exchanges else ''}US GAAP · USD"
    label += f" · {period_label(latest)} ended {latest['period_end']:%b %d, %Y}"
    heading(company_info["company_name"], label, "/".join(symbols))

    sources = json.loads(latest["metric_sources"] or "{}")
    growth = latest["revenue_growth_yoy"]
    proxy = pd.notna(latest["revenue_is_contract_proxy"]) and latest["revenue_is_contract_proxy"]
    revenue_detail = "Contract-revenue proxy" if proxy else "Year-over-year growth unavailable"
    tone = ""
    if pd.notna(growth) and not proxy:
        revenue_detail = f"{growth:+.1%} YoY"
        tone = "positive" if growth >= 0 else "negative"

    def method(metric):
        return sources.get(metric, {}).get("value_method", "").capitalize()

    tape([
        ("Revenue", amount(latest["revenue"]), revenue_detail, tone),
        ("Net income", amount(latest["net_income"]), method("net_income"), ""),
        ("Operating margin", amount(latest["operating_margin"], percent=True),
         "Total revenue required" if pd.isna(latest["operating_margin"]) else "", ""),
        ("Operating cash flow", amount(latest["operating_cash_flow"]), method("operating_cash_flow"), ""),
    ])
    title, control = st.columns([2.6, 1])
    with title:
        section("Financial history", "Hover over a period for the value, reporting method, and revenue concept.")
    with control:
        metric = st.selectbox("Chart metric", list(METRICS), format_func=METRICS.get, key="company_metric")
    trend(fiscal_series(range_filter(rows, years)), metric, metric)

    section("Financial statements", "Selected statement lines from the latest five available periods.")
    financial_statements(rows)
    section("Filing trace", "Gold stores the filing accession for each selected value and the prior filing for derived values.")
    period_picker(rows, "company_trace")


def peer_screen(gold, labels):
    section("Company screen", "Compare issuers in one fiscal year using available Gold annual values.")
    annual = gold[gold["frequency"].eq("Annual")].copy()
    annual = annual[~annual.duplicated(["cik", "fiscal_year"], keep=False)]
    counts = annual.groupby("fiscal_year")["cik"].nunique()
    years = sorted(counts.index.astype(int), reverse=True)
    broad_years = counts[counts.ge(counts.max() * .7)]
    default_year = int(broad_years.index.max())
    controls = st.columns([1, 1, 1.5])
    year = controls[0].selectbox("Screen fiscal year", years, index=years.index(default_year))
    floor = controls[1].number_input("Minimum revenue (USD billions)", min_value=0.0, step=5.0, help="Zero applies no floor.")
    screen_mode = controls[2].selectbox("Screen filter", ["All issuers", "Positive net income", "Exclude revenue proxies"])
    screened = annual[annual["fiscal_year"].eq(year)]
    if floor > 0:
        screened = screened[screened["revenue"].ge(floor * 1_000_000_000)]
    if screen_mode == "Positive net income":
        screened = screened[screened["net_income"].gt(0)]
    if screen_mode == "Exclude revenue proxies":
        screened = screened[screened["revenue_is_contract_proxy"].eq(False)]
    st.caption(f"{len(screened):,} of {counts.loc[year]:,} issuers with FY {year} coverage")
    screen = screened.sort_values("revenue", ascending=False, na_position="last")
    display = pd.DataFrame({
        "Issuer": screen["cik"].map(labels),
        "Fiscal period end": screen["period_end"].dt.date,
        "Revenue (USD B)": screen["revenue"] / 1e9,
        "Revenue growth (%)": screen["revenue_growth_yoy"] * 100,
        "Operating margin (%)": screen["operating_margin"] * 100,
        "Net income (USD B)": screen["net_income"] / 1e9,
        "Revenue proxy": screen["revenue_is_contract_proxy"],
    })
    st.dataframe(
        display, hide_index=True, width="stretch", height=320,
        column_config={
            column: st.column_config.NumberColumn(format="%.2f")
            for column in display if column.endswith((" (%)", " (USD B)"))
        },
    )


def compare_page(gold, labels):
    heading("Comparative Research", "Compare scale, growth, and margins across issuers, then screen the annual universe.")
    available = set(gold["cik"])
    choices = [cik for cik in labels if cik in available]
    defaults = [cik for cik in ("0000320193", "0000789019", "0001045810") if cik in choices]
    main, right = st.columns([2.7, 1])
    companies = main.multiselect("Compare companies", choices, defaults, format_func=labels.get, max_selections=5)
    frequency = right.selectbox("Comparison period", ["Annual", "Quarterly"])
    filters = st.columns([1.4, 1, 1])
    metrics = list(METRICS)
    metric = filters[0].selectbox("Comparison metric", metrics, index=metrics.index("net_income"), format_func=METRICS.get)
    years = filters[1].selectbox("Comparison history", ["6 years", "10 years", "All"])
    mode = filters[2].selectbox("Display scale", ["Actual values", "Index to 100"], disabled=metric in RATIOS,
                              help="Indexing is available for statement amounts.")
    exclude = False
    if metric in {"revenue", "revenue_growth_yoy"}:
        exclude = st.checkbox("Exclude contract-revenue proxies from comparison", value=True)

    if companies:
        chosen = gold[gold["frequency"].eq(frequency) & gold["cik"].isin(companies)]
        fiscal = fiscal_series(range_filter(chosen, years))
        duplicate = fiscal.duplicated(["cik", "period_key"], keep=False)
        if duplicate.any():
            st.caption(f"{int(duplicate.sum())} rows with ambiguous fiscal labels are omitted from peer alignment.")
            fiscal = fiscal[~duplicate].copy()
        if exclude:
            fiscal.loc[fiscal["revenue_is_contract_proxy"].fillna(False), metric] = float("nan")
        section(METRICS[metric], "Aligned by each company's fiscal year and quarter. Period end dates can differ.")
        indexed = mode == "Index to 100" and metric in AMOUNTS
        display_col = metric
        if indexed:
            fiscal, base = common_index(fiscal, companies, metric)
            display_col = "indexed"
            if base is not None:
                base_label = fiscal.loc[fiscal["period_key"].eq(base), "period_label"].iloc[0]
                st.caption(f"{base_label} = 100 for every issuer. The base is the first shared period with positive values.")
                if metric == "revenue":
                    st.caption("Indexed revenue uses the same concept as each company's base period.")
            else:
                st.info("No shared fiscal period has positive values for every selected issuer.")
        if not fiscal.empty:
            short_labels = {
                cik: labels[cik].split(" · ", 1)[0] if labels[cik].split(" · ", 1)[0].isupper() else labels[cik]
                for cik in companies
            }
            if len(set(short_labels.values())) < len(companies):
                short_labels = {cik: labels[cik] for cik in companies}
            trend(fiscal, display_col, metric, short_labels, compare=True)
            missing_issuers = set(companies) - set(fiscal.loc[fiscal[display_col].notna(), "cik"])
            if missing_issuers:
                st.caption("No matching values for " + ", ".join(labels[cik] for cik in companies if cik in missing_issuers) + ".")
        elif not indexed:
            st.info("No Gold periods match these companies and filters.")
    else:
        st.info("Choose up to five issuers to plot a comparison.")
    peer_screen(gold, labels)


def reconciliation_chart(checks):
    colors = dict(zip(STATUSES.values(), ("#416b59", "#a64b31", "#777196", "#c5ae80", "#8a9a96", "#7c674f")))
    bars = checks.groupby(["metric_name", "reconciliation_status"]).size().rename("rows").reset_index()
    bars["metric"] = bars["metric_name"].map(AMOUNTS)
    bars["status"] = bars["reconciliation_status"].map(STATUSES).fillna(bars["reconciliation_status"])
    status_order = [value for value in STATUSES.values() if value in set(bars["status"])]
    bars["order"] = bars["status"].map({status: index for index, status in enumerate(status_order)})
    chart = alt.Chart(bars).mark_bar(size=17).encode(
        x=alt.X("rows:Q", title="Metric and fiscal-year checks", axis=alt.Axis(tickCount=5)),
        y=alt.Y(
            "metric:N", title=None, sort=["Revenue", "Operating income", "Net income", "Operating cash flow"],
            axis=alt.Axis(labelPadding=7, tickSize=0),
        ),
        color=alt.Color(
            "status:N", title=None, scale=alt.Scale(domain=status_order, range=[colors[label] for label in status_order]),
            legend=alt.Legend(orient="bottom", columns=2, labelLimit=140, offset=11),
        ),
        order="order:Q",
        tooltip=[alt.Tooltip("metric:N", title="Statement line"), alt.Tooltip("status:N", title="Result"),
                 alt.Tooltip("rows:Q", title="Checks", format=",")],
    ).properties(height=alt.Step(26)).configure_view(stroke=None).configure_axis(
        domain=False, labelColor=QUIET, titleColor=QUIET, gridColor=GRID, tickColor=GRID, labelLimit=160,
    )
    st.altair_chart(chart, width="stretch", theme=None)


def reconcile_details(checks, labels):
    comparable = checks["reconciliation_status"].isin(["pass", "review"])
    passed = checks["reconciliation_status"].eq("pass").sum()
    section(
        "Annual vs. quarterly reconciliation",
        f"{passed:,} of {comparable.sum():,} comparable checks passed. "
        f"{(~comparable).sum():,} checks lacked comparable periods, concepts, or values.",
    )
    reconciliation_chart(checks)
    filters = st.columns([1, 1, 1.6])
    status_options = ["All", *[status for status in STATUSES if status in set(checks["reconciliation_status"])]]
    status = filters[0].selectbox(
        "Reconciliation result", status_options, index=status_options.index("review") if "review" in status_options else 0,
        format_func=lambda value: STATUSES.get(value, value),
    )
    metrics = ["All", *sorted(checks["metric_name"].unique())]
    metric = filters[1].selectbox("Statement line", metrics, format_func=lambda value: AMOUNTS.get(value, value))
    available = set(checks["cik"])
    issuers = ["All", *[cik for cik in labels if cik in available]]
    issuer = filters[2].selectbox("Reconciliation company", issuers, format_func=lambda value: labels.get(value, value))

    filtered = checks
    for field, value in (("reconciliation_status", status), ("metric_name", metric), ("cik", issuer)):
        if value != "All":
            filtered = filtered[filtered[field].eq(value)]
    filtered = filtered.sort_values("period_end", ascending=False)
    display = pd.DataFrame({
        "Issuer": filtered["cik"].map(labels),
        "Fiscal year": filtered["fiscal_year"],
        "Statement line": filtered["metric_name"].map(AMOUNTS),
        "Result": filtered["reconciliation_status"].map(STATUSES).fillna(filtered["reconciliation_status"]),
        "Annual": filtered["annual_value"].map(amount),
        "Quarter total": filtered["quarterly_total"].map(amount),
        "Difference": filtered["difference"].map(amount),
        "Tolerance": filtered["tolerance"].map(amount),
        "Derived quarters": filtered["derived_quarters"].astype("Int64"),
    })
    st.caption(f"{len(display):,} checks match the filters. Figures are in USD.")
    st.dataframe(display, hide_index=True, width="stretch", height=298)
    st.caption(
        "A pass uses the Gold tolerance of $1M or 0.1% of the annual value, whichever is larger. "
        "Reconciliation with derived quarters does not independently verify the underlying figures."
    )


def data_page(gold, coverage, checks, metadata, labels):
    heading("Data Intelligence", "Inspect the published batch, see where coverage drops, and trace figures to SEC filings.")
    published = pd.Timestamp(metadata["published_at"])
    exported = pd.Timestamp(metadata["exported_at"])
    st.html(
        f'<div class="batch-detail"><span>Batch {escape(metadata["batch_id"])}</span>'
        f'<span>Published {published:%b %d, %Y %H:%M} UTC</span>'
        f'<span>Exported {exported:%b %d, %Y %H:%M} UTC</span></div>'
    )
    annual = gold[gold["frequency"].eq("Annual")]
    quarterly = gold[gold["frequency"].eq("Quarterly")]
    tape([
        ("Tracked issuers", f'{metadata["tracked_companies"]:,}', "Published company hashes", ""),
        ("Bronze observations", f'{coverage["observations"].sum():,}', f'{coverage["observations"].gt(0).sum():,} issuers', ""),
        ("Silver latest facts", f'{coverage["latest_facts"].sum():,}', f'{coverage["conflicts"].sum():,} quarantined keys', ""),
        ("Gold periods", f"{len(gold):,}", f"{annual['cik'].nunique()} annual / {quarterly['cik'].nunique()} quarterly issuers", ""),
    ])

    reconciliation, company_coverage, filings = st.tabs(["Reconciliation", "Company coverage", "Filing trace"])
    with reconciliation:
        reconcile_details(checks, labels)
    with company_coverage:
        section("Coverage by issuer", "Start with the companies missing Gold periods or with conflicting latest Silver facts.")
        ranked = coverage.copy()
        ranked["annual"] = ranked["cik"].map(annual.groupby("cik").size()).fillna(0).astype(int)
        ranked["quarterly"] = ranked["cik"].map(quarterly.groupby("cik").size()).fillna(0).astype(int)
        selection = st.selectbox("Coverage filter", ["All issuers", "Missing Gold coverage", "Quarantined keys"])
        if selection == "Missing Gold coverage":
            ranked = ranked[ranked["annual"].eq(0) | ranked["quarterly"].eq(0)]
        if selection == "Quarantined keys":
            ranked = ranked[ranked["conflicts"].gt(0)]
        table = ranked.assign(Issuer=ranked["cik"].map(labels)).sort_values("Issuer")
        st.caption(f"{len(table):,} issuers match the filter.")
        st.dataframe(
            table[["Issuer", "cik", "observations", "latest_facts", "conflicts", "annual", "quarterly"]].rename(
                columns={"cik": "CIK", "observations": "Bronze observations", "latest_facts": "Latest Silver facts",
                         "conflicts": "Quarantined keys", "annual": "Annual rows", "quarterly": "Quarterly rows"}
            ),
            hide_index=True, width="stretch", height=370,
        )
    with filings:
        section("Trace a Gold period", "Follow the source and prior filing accessions recorded with the published values.")
        controls = st.columns([2, 1])
        available = set(gold["cik"])
        choices = [cik for cik in labels if cik in available]
        issuer = controls[0].selectbox(
            "Filing company", choices, index=choices.index("0000320193") if "0000320193" in choices else 0,
            format_func=labels.get,
        )
        issuer_gold = gold[gold["cik"].eq(issuer)]
        frequencies = [freq for freq in ("Annual", "Quarterly") if freq in set(issuer_gold["frequency"])]
        frequency = controls[1].selectbox("Filing frequency", frequencies)
        period_picker(issuer_gold[issuer_gold["frequency"].eq(frequency)], "data_trace")


st.set_page_config(page_title="CapitalLake | Financial Research", layout="wide")
st.html(f"<style>{(HERE / 'styles.css').read_text()}</style>")


@st.fragment(run_every=REFRESH_SECONDS if not SNAPSHOT.exists() else None)
def render():
    stale = False
    if SNAPSHOT.exists():
        snapshot = load_snapshot(SNAPSHOT, SNAPSHOT.stat().st_mtime_ns)
    else:
        snapshot, stale = public_feed().get()
    metadata = snapshot[0] if snapshot else None
    publication = (
        f'Published <time datetime="{escape(metadata["published_at"])}">{pd.Timestamp(metadata["published_at"]):%b %d, %Y}</time>'
        if metadata else "Snapshot required"
    )
    st.html(
        '<div class="masthead"><div><span class="wordmark">CapitalLake</span>'
        '<span class="brand-context">SEC filing research</span></div>'
        f'<div class="publication">{publication}</div></div>'
    )
    if metadata is None:
        st.info("The public snapshot is temporarily unavailable. This page retries automatically.")
        return
    if stale:
        st.caption("Showing the most recent verified snapshot while the feed is unavailable.")
    _, gold, coverage, checks = snapshot

    labels = company_labels(coverage)
    with st.container(key="workspace"):
        view = st.segmented_control(
            "Research view", VIEWS, default=VIEWS[0], required=True, label_visibility="collapsed",
            width="stretch", wrap=False
        )
    if view == VIEWS[1]:
        compare_page(gold, labels)
    elif view == VIEWS[2]:
        data_page(gold, coverage, checks, metadata, labels)
    else:
        company_page(gold, coverage, labels)


render()
