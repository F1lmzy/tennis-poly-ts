import marimo

__generated_with = "0.26.1"
app = marimo.App(width="medium")


@app.cell
def _():
    from pathlib import Path
    import marimo as mo
    import pandas as pd

    return Path, mo, pd


@app.cell
def _(Path, mo, pd):
    data_dir = Path(__file__).resolve().parent.parent / "data" / "processed"
    df = pd.read_parquet(data_dir / "tennis_events_normalized.parquet")
    mo.md(
        f"""
        # Polymarket Tennis Dataset Explorer

        Loaded **{len(df):,}** head-to-head matches (`{df.event_date.min()}` → `{df.event_date.max()}`)
        covering **{len(set(df.player_a) | set(df.player_b)):,}** players and **{df.tournament_key.nunique():,}** tournaments.
        """
    )
    return (df,)


@app.cell
def _(df, mo):
    tours = sorted(t for t in df["tour"].dropna().unique() if t)
    tour_select = mo.ui.multiselect(options=tours, label="Filter by tour")
    status_select = mo.ui.dropdown(
        options=["all", "resolved", "void"],
        value="resolved",
        label="Match status",
    )
    player_search = mo.ui.text(placeholder="e.g. Jannik Sinner", label="Player search")
    mo.hstack([tour_select, status_select, player_search], justify="start")
    return player_search, status_select, tour_select


@app.cell
def _(df, mo, player_search, status_select, tour_select):
    filtered = df
    if tour_select.value:
        filtered = filtered[filtered["tour"].isin(tour_select.value)]
    if status_select.value != "all":
        filtered = filtered[filtered["status"] == status_select.value]
    query = player_search.value.strip().lower()
    if query:
        filtered = filtered[
            filtered["player_a"].str.lower().str.contains(query, na=False)
            | filtered["player_b"].str.lower().str.contains(query, na=False)
        ]

    summary = (
        filtered.groupby("tour", dropna=False)
        .agg(
            matches=("event_id", "count"),
            total_volume=("volume", "sum"),
            latest_date=("event_date", "max"),
        )
        .sort_values("matches", ascending=False)
        .reset_index()
    )
    mo.vstack(
        [
            mo.md(f"### Filtered view: **{len(filtered):,}** matches"),
            mo.ui.table(summary, selection=None),
        ]
    )
    return (filtered,)


@app.cell
def _(filtered, mo):
    cols = [
        "event_date",
        "tour",
        "tournament",
        "player_a",
        "player_b",
        "winner",
        "status",
        "volume",
        "condition_id",
        "moneyline_prices"
    ]
    recent = filtered.sort_values("event_date", ascending=False)[cols].head(1000)
    mo.vstack(
        [
            mo.md("### Most recent matches (top 50)"),
            mo.ui.table(recent, selection=None),
        ]
    )


@app.cell(hide_code=True)
def _(Path, mo, pd):
    _data_dir = Path(__file__).resolve().parent.parent / "data" / "processed"
    trade_coverage = pd.read_parquet(_data_dir / "tennis_trade_coverage.parquet")
    event_series = pd.read_parquet(_data_dir / "tennis_event_series.parquet")
    players_df = pd.read_parquet(_data_dir / "tennis_players.parquet")
    match_enrichment = pd.read_parquet(_data_dir / "tennis_match_enrichment.parquet")
    mo.md(
        f"""
        ## Time-Series Odds & External Tennis Enrichment

        - **Odds time series:** **{len(event_series):,}** bars (`5m` & `1h`) across **{(trade_coverage.n_trades > 0).sum():,}** traded matches (**{int(trade_coverage.n_trades.sum()):,}** fills)
        - **Player bios & ratings:** **{len(players_df):,}** singles players (`{(players_df.bio_source.isin(['sackmann_exact','sackmann_first_last','sackmann_token_order','tml_exact','wta_api_exact'])).sum():,}` bio-matched · `{int(players_df.elo_matched.sum()):,}` with surface Elo)
        - **Match enrichment:** **{(match_enrichment.enrichment_sources != 'none').sum():,}** matches (`{int(match_enrichment.td_matched.sum()):,}` w/ `tennis-data.co.uk` surface/odds · `{int(match_enrichment.sackmann_matched.sum()):,}` w/ Sackmann serve stats)
        """
    )
    return event_series, match_enrichment, players_df, trade_coverage


@app.cell(hide_code=True)
def _(filtered, match_enrichment, mo, trade_coverage):
    _cov_map = trade_coverage.set_index("event_id")["n_trades"]
    _enr_cols = match_enrichment[[
        "event_id", "surface", "round", "score", "rank_a", "rank_b", "betfair_prob_a", "pinnacle_prob_a","odds_max_a", "odds_max_b","odds_avg_a","odds_avg_b"
    ]]
    _candidates = (
        filtered.assign(n_trades=filtered["event_id"].map(_cov_map).fillna(0).astype(int))
        .merge(_enr_cols, on="event_id", how="left")
        .query("n_trades > 0")
        .sort_values(["event_date", "volume"], ascending=[False, False])
        [[
            "event_date", "tour", "tournament", "surface", "round",
            "player_a", "player_b", "rank_a", "rank_b", "score", "winner",
            "betfair_prob_a", "volume", "n_trades", "event_id","odds_max_a", "odds_max_b","odds_avg_a","odds_avg_b"
        ]]
        .reset_index(drop=True)
    )
    match_table = mo.ui.table(
        _candidates,
        selection="single",
        initial_selection=[0] if len(_candidates) else [],
        page_size=10,
        show_column_summaries=False,
        label=(
            f"Click any match to inspect odds + player/match stats ({len(_candidates):,} traded matches, "
            f"{_candidates['event_date'].min()} -> {_candidates['event_date'].max()})"
            if len(_candidates) else "No traded matches"
        ),
    )
    gran_picker = mo.ui.radio(options=["5m", "1h"], value="5m", inline=True, label="Granularity")
    mo.vstack([gran_picker, match_table])
    return gran_picker, match_table


@app.cell(hide_code=True)
def _(
    df,
    event_series,
    gran_picker,
    match_enrichment,
    match_table,
    mo,
    pd,
    players_df,
):
    def _odds_svg(ts_df, label_a, label_b, ref_prob_a=None, ref_label=""):
        w, h, pad_l, pad_r, pad_t, pad_b = 760, 260, 46, 16, 18, 30
        pw, ph = w - pad_l - pad_r, h - pad_t - pad_b
        n = len(ts_df)
        if n == 0:
            return ""
        xs = [pad_l + (i / max(n - 1, 1)) * pw for i in range(n)]
        def _poly(vals, color):
            pts = [
                f"{xs[i]:.1f},{pad_t + (1.0 - float(v)) * ph:.1f}"
                for i, v in enumerate(vals)
                if pd.notna(v)
            ]
            if not pts:
                return ""
            return f'<polyline fill="none" stroke="{color}" stroke-width="2" points="{" ".join(pts)}" />'
        grid = "".join(
            f'<line x1="{pad_l}" y1="{pad_t + (1-y)*ph:.1f}" x2="{w-pad_r}" y2="{pad_t + (1-y)*ph:.1f}" stroke="#e5e7eb" />'
            f'<text x="{pad_l-6}" y="{pad_t + (1-y)*ph + 4:.1f}" text-anchor="end" font-size="11" fill="#6b7280">{int(y*100)}%</text>'
            for y in (0.0, 0.25, 0.5, 0.75, 1.0)
        )
        ref_svg = ""
        if ref_prob_a is not None and pd.notna(ref_prob_a):
            ry = pad_t + (1.0 - float(ref_prob_a)) * ph
            ref_svg = (
                f'<line x1="{pad_l}" y1="{ry:.1f}" x2="{w-pad_r}" y2="{ry:.1f}" stroke="#16a34a" stroke-dasharray="5,4" stroke-width="1.5" />'
                f'<text x="{w-pad_r-4}" y="{ry-4:.1f}" text-anchor="end" font-size="11" fill="#16a34a">{ref_label}: {float(ref_prob_a)*100:.1f}%</text>'
            )
        t0 = str(ts_df["bar_start_utc"].iloc[0])[:16]
        t1 = str(ts_df["bar_start_utc"].iloc[-1])[:16]
        return (
            f'<svg viewBox="0 0 {w} {h}" style="width:100%;max-width:{w}px;background:#fff;border:1px solid #e5e7eb;border-radius:8px">'
            f'{grid}{ref_svg}'
            f'{_poly(ts_df["price_a"], "#2563eb")}'
            f'{_poly(ts_df["price_b"], "#dc2626")}'
            f'<text x="{pad_l}" y="{h-8}" font-size="11" fill="#6b7280">{t0} UTC</text>'
            f'<text x="{w-pad_r}" y="{h-8}" text-anchor="end" font-size="11" fill="#6b7280">{t1} UTC</text>'
            f'<text x="{pad_l+8}" y="{pad_t+12}" font-size="12" font-weight="600" fill="#2563eb">■ {label_a}</text>'
            f'<text x="{pad_l+220}" y="{pad_t+12}" font-size="12" font-weight="600" fill="#dc2626">■ {label_b}</text>'
            f'</svg>'
        )

    _sel_id = match_table.value["event_id"].iloc[0] if len(match_table.value) else None
    if _sel_id:
        _m = df[df["event_id"] == _sel_id].iloc[0]
        _e = match_enrichment[match_enrichment["event_id"] == _sel_id].iloc[0]
        _p_idx = players_df.set_index("player_name")
        _pa_bio = _p_idx.loc[_m["player_a"]] if _m["player_a"] in _p_idx.index else None
        _pb_bio = _p_idx.loc[_m["player_b"]] if _m["player_b"] in _p_idx.index else None

        selected_odds = event_series[
            (event_series["event_id"] == _sel_id)
            & (event_series["granularity"] == gran_picker.value)
        ].sort_values("bar_ts")

        _ref_prob, _ref_lbl = (None, "")
        if pd.notna(_e["pinnacle_prob_a"]):
            _ref_prob, _ref_lbl = _e["pinnacle_prob_a"], f"Pinnacle {_m['player_a']}"
        elif pd.notna(_e["betfair_prob_a"]):
            _ref_prob, _ref_lbl = _e["betfair_prob_a"], f"Betfair {_m['player_a']}"

        _ctx_bits = [f"`{_m['event_date']}`", str(_m["tournament"] or _m["tour"])]
        if _e["surface"]:
            _ctx_bits.append(f"{_e['surface']}" + (f" ({_e['court']})" if _e["court"] else ""))
        if _e["round"]:
            _ctx_bits.append(str(_e["round"]))
        if _e["score"]:
            _ctx_bits.append(f"Score: `{_e['score']}`")
        if pd.notna(_e["minutes"]):
            _ctx_bits.append(f"{int(_e['minutes'])} min")

        def _bio_row(side_lbl, name, bio, rk, aces, dfs, bps, bpf):
            return {
                "side": side_lbl,
                "player": name,
                "ioc": str(bio["ioc"]) if bio is not None else "",
                "hand": str(bio["hand"]) if bio is not None else "",
                "height_cm": int(bio["height_cm"]) if bio is not None and pd.notna(bio["height_cm"]) else None,
                "dob": str(bio["dob"]) if bio is not None else "",
                "match_rank": int(rk) if pd.notna(rk) else (int(bio["latest_rank"]) if bio is not None and pd.notna(bio["latest_rank"]) else None),
                "elo": round(float(bio["elo_overall"]), 1) if bio is not None and pd.notna(bio["elo_overall"]) else None,
                "h_elo": round(float(bio["elo_hard"]), 1) if bio is not None and pd.notna(bio["elo_hard"]) else None,
                "c_elo": round(float(bio["elo_clay"]), 1) if bio is not None and pd.notna(bio["elo_clay"]) else None,
                "g_elo": round(float(bio["elo_grass"]), 1) if bio is not None and pd.notna(bio["elo_grass"]) else None,
                "aces": int(aces) if pd.notna(aces) else None,
                "dfs": int(dfs) if pd.notna(dfs) else None,
                "bp_saved": f"{int(bps)}/{int(bpf)}" if pd.notna(bps) and pd.notna(bpf) else "",
            }

        _bio_tbl = pd.DataFrame([
            _bio_row("A", _m["player_a"], _pa_bio, _e["rank_a"], _e["stat_ace_a"], _e["stat_df_a"], _e["stat_bp_saved_a"], _e["stat_bp_faced_a"]),
            _bio_row("B", _m["player_b"], _pb_bio, _e["rank_b"], _e["stat_ace_b"], _e["stat_df_b"], _e["stat_bp_saved_b"], _e["stat_bp_faced_b"]),
        ])

        _view = mo.vstack([
            mo.md(
                f"### {_m['player_a']} vs {_m['player_b']} — {' · '.join(_ctx_bits)}\n"
                f"Winner: **{_m['winner'] or _m['status']}** · Volume: **${_m['volume']:,.0f}** · "
                f"Bars ({gran_picker.value}): **{len(selected_odds):,}**"
            ),
            mo.ui.table(_bio_tbl, selection=None, show_column_summaries=False),
            mo.Html(_odds_svg(selected_odds, _m["player_a"], _m["player_b"], _ref_prob, _ref_lbl)),
            mo.ui.table(
                selected_odds[[
                    "bar_start_utc", "price_a", "price_b", "implied_b",
                    "volume_a", "volume_b", "trade_count", "has_trade_a", "has_trade_b",
                ]],
                selection=None,
            ),
        ])
    else:
        selected_odds = event_series.iloc[0:0]
        _view = mo.md("_Click a match in the table above to inspect its odds time series._")

    _view


if __name__ == "__main__":
    app.run()
